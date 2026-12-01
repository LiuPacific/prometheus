// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo/writepb"
)

// Count historical index lookups while forwarding them to the real disk backend.
type writeHistoryProbes struct {
	logBackend
	ranges, ids int
}

func (p *writeHistoryProbes) sealedRange(ctx context.Context, series string, mint, maxt int64, end uint64) ([]uint64, error) {
	p.ranges++
	return p.logBackend.sealedRange(ctx, series, mint, maxt, end)
}

func (p *writeHistoryProbes) sealedSeriesID(series string, end uint64) (uint64, error) {
	p.ids++
	return p.logBackend.sealedSeriesID(series, end)
}

func postStoreObservations(t *testing.T, h *Receiver, series *writepb.Series, status int) {
	t.Helper()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, receiverPost(t, &writepb.Request{Series: []*writepb.Series{series}}))
	require.Equal(t, status, w.Code, w.Body.String())
	if status == http.StatusNoContent {
		require.Equal(t, strconv.Itoa(len(series.Observations)), w.Header().Get(AcknowledgedHeader))
	} else {
		require.Empty(t, w.Header().Get(AcknowledgedHeader))
		require.Contains(t, w.Body.String(), ErrConflict.Error())
	}
}

func vehicleSeries(ts int64, x float64) *writepb.Series {
	return &writepb.Series{
		Labels: map[string]string{"__name__": "vehicle_position", "vehicle": "A"},
		Observations: []*writepb.Observation{{
			TimestampMs: proto.Int64(ts),
			Geometry:    &writepb.Observation_Point{Point: &writepb.Point{X: proto.Float64(x), Y: proto.Float64(0)}},
		}},
	}
}

const vehicleLabels = `{"__name__":"vehicle_position","vehicle":"A"}`

func TestOrderedWriteSkipsHistory(t *testing.T) {
	for _, blocks := range []int{2, 4} {
		t.Run(fmt.Sprintf("%d_blocks", blocks), func(t *testing.T) {
			cfg, _ := receiverFixture()
			seed := vehicleSeries(-10, 7)
			row, err := observationRecord(vehicleLabels, cfg.Metrics["vehicle_position"], seed.Observations[0])
			require.NoError(t, err)
			opts := DefaultStoreOptions()
			opts.HeadBytes, opts.GroupBytes = 2*row.size(), 64 // Seal each negative-timestamp seed independently.
			s, err := Open(t.TempDir(), opts)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, s.Close()) })
			d := s.log.(*disk)
			probes := &writeHistoryProbes{logBackend: d}
			s.log = probes
			h, err := NewReceiver(s, cfg)
			require.NoError(t, err)
			for i := range blocks {
				postStoreObservations(t, h, vehicleSeries(int64(i-10), 7), http.StatusNoContent)
				require.Eventually(t, func() bool {
					s.indexMu.RLock()
					defer s.indexMu.RUnlock()
					return s.sealed == uint64(i+1) && len(s.series) == 0
				}, 5*time.Second, time.Millisecond)
			}
			d.mu.RLock()
			cuts := len(d.cuts)
			d.mu.RUnlock()
			require.Equal(t, blocks, cuts)
			probes.ranges, probes.ids = 0, 0
			for ts := range int64(2) {
				postStoreObservations(t, h, vehicleSeries(ts, 7), http.StatusNoContent)
			}
			require.Zero(t, probes.ranges)
			require.Zero(t, probes.ids)
			postStoreObservations(t, h, seed, http.StatusNoContent)
			require.Positive(t, probes.ranges)
			t.Logf("%d sealed blocks: 2 ordered points used 0 range and 0 ID probes; sealed retry used %d range probe(s)", cuts, probes.ranges)

			rows, err := s.Snapshot().Range(t.Context(), vehicleLabels, math.MinInt64, math.MaxInt64)
			require.NoError(t, err)
			require.Len(t, rows, blocks+2)
			require.Equal(t, int64(1), rows[len(rows)-1].Time)
			for _, r := range rows {
				require.Equal(t, uint64(1), r.SeriesID)
				var obs writepb.Observation
				require.NoError(t, proto.Unmarshal(r.Body, &obs))
				require.True(t, proto.Equal(vehicleSeries(r.Time, 7).Observations[0], &obs))
			}
		})
	}
}

func TestLateScanWrites(t *testing.T) {
	for _, sealed := range []bool{false, true} {
		t.Run(fmt.Sprintf("sealed=%t", sealed), func(t *testing.T) {
			dir := t.TempDir()
			opts := DefaultStoreOptions()
			s, err := Open(dir, opts)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, s.Close()) })
			cfg, payload := receiverFixture()
			series := payload.Series[0]
			full, empty := series.Observations[0], series.Observations[1]
			points := full.GetMultipoint().Points
			points[1] = proto.CloneOf(points[1])
			points[1].X = proto.Float64(7)
			h, err := NewReceiver(s, cfg)
			require.NoError(t, err)
			postStoreObservations(t, h, series, http.StatusNoContent)
			if sealed {
				require.NoError(t, s.Close())
				reopened, err := Open(dir, opts)
				require.NoError(t, err)
				s = reopened
				require.Equal(t, uint64(2), s.sealed)
				h, err = NewReceiver(s, cfg)
				require.NoError(t, err)
			}
			old := s.Snapshot()
			key := namesIn(t, old)[0]
			schema := cfg.Metrics["fire_hotspots"]
			schema.DefaultCRS = "changed"
			cfg.Metrics["fire_hotspots"] = schema
			require.NoError(t, h.ApplyOptions(cfg))
			postStoreObservations(t, h, series, http.StatusNoContent) // Includes the empty scan at the maximum time.
			for _, change := range []func(*writepb.Observation){
				func(o *writepb.Observation) {
					p := o.GetMultipoint().Points
					p[0], p[1] = p[1], p[0]
				},
				func(o *writepb.Observation) { delete(o.GetMultipoint().Points[0].Attrs, "cluster_id") },
				func(o *writepb.Observation) { delete(o.Attrs, "state") },
				func(o *writepb.Observation) { o.TimestampMs = empty.TimestampMs },
			} {
				conflict := proto.CloneOf(full)
				change(conflict)
				series.Observations = []*writepb.Observation{conflict}
				postStoreObservations(t, h, series, http.StatusBadRequest)
			}

			series.Observations = nil
			for _, ts := range []int64{3, 2, -2, 2} {
				obs := proto.CloneOf(full)
				obs.TimestampMs = proto.Int64(ts)
				series.Observations = append(series.Observations, obs)
			}
			postStoreObservations(t, h, series, http.StatusNoContent)
			other := proto.CloneOf(series)
			other.Labels["region"] = "forest_18"
			postStoreObservations(t, h, other, http.StatusNoContent)
			view := s.Snapshot()
			keys := namesIn(t, view)
			require.Len(t, keys, 2)
			original, err := old.Range(t.Context(), key, math.MinInt64, math.MaxInt64)
			require.NoError(t, err)
			require.Len(t, original, 2)
			rows, err := view.Range(t.Context(), key, math.MinInt64, math.MaxInt64)
			require.NoError(t, err)
			require.Len(t, rows, 5)
			require.Equal(t, original, rows[1:3])
			for i, ts := range []int64{-2, 0, 1, 2, 3} {
				r := rows[i]
				require.Equal(t, ts, r.Time)
				require.Equal(t, uint64(1), r.SeriesID)
				want := proto.CloneOf(full)
				want.TimestampMs = proto.Int64(ts)
				if ts == 1 {
					want = empty
				}
				var obs writepb.Observation
				require.NoError(t, proto.Unmarshal(r.Body, &obs))
				require.True(t, proto.Equal(want, &obs))
				if ts == 0 || ts == 1 {
					require.Equal(t, "OGC:CRS84", r.CRS)
				} else {
					require.Equal(t, "changed", r.CRS)
				}
			}
			others, err := view.Range(t.Context(), keys[1], math.MinInt64, math.MaxInt64)
			require.NoError(t, err)
			require.Len(t, others, 3)
			for _, r := range others {
				require.Equal(t, uint64(6), r.SeriesID)
			}
		})
	}
}

func TestConcurrentPointWritesChooseOneValue(t *testing.T) {
	s, err := Open(t.TempDir(), DefaultStoreOptions())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	cfg, _ := receiverFixture()
	h, err := NewReceiver(s, cfg)
	require.NoError(t, err)
	const clients = 4
	start := make(chan struct{})
	type result struct {
		x float64
		w *httptest.ResponseRecorder
	}
	done := make(chan result, clients)
	for i := range clients {
		x := float64(i % 2)
		req := receiverPost(t, &writepb.Request{Series: []*writepb.Series{vehicleSeries(0, x)}})
		go func() {
			<-start
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)
			done <- result{x, w}
		}()
	}
	close(start)
	var replies []result
	for range clients {
		replies = append(replies, <-done)
	}
	rows, err := s.Snapshot().Range(t.Context(), vehicleLabels, 0, 0)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	var stored writepb.Observation
	require.NoError(t, proto.Unmarshal(rows[0].Body, &stored))
	for _, r := range replies {
		if r.x == stored.GetPoint().GetX() {
			require.Equal(t, http.StatusNoContent, r.w.Code)
			require.Equal(t, "1", r.w.Header().Get(AcknowledgedHeader))
		} else {
			require.Equal(t, http.StatusBadRequest, r.w.Code)
			require.Contains(t, r.w.Body.String(), ErrConflict.Error())
			require.Empty(t, r.w.Header().Get(AcknowledgedHeader))
		}
	}
}
