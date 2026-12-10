// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo/writepb"
)

func TestHeadColdSeriesPressureAndRetry(t *testing.T) {
	opts := DefaultStoreOptions()
	opts.GroupBytes, opts.HeadBytes, opts.GroupWait = 512, 16<<10, 0
	opts.Registerer = prometheus.NewRegistry()
	dir := t.TempDir()
	s, err := Open(dir, opts)
	require.NoError(t, err)
	entered, release := make(chan struct{}), make(chan struct{})
	resume := sync.OnceFunc(func() { close(release) })
	enter := sync.OnceFunc(func() { close(entered) })
	s.storage.afterSealStep = func(step string) {
		if step == "block-synced" {
			enter()
			<-release
		}
	}
	t.Cleanup(func() { resume(); require.NoError(t, s.Close()) })
	cfg, _ := receiverFixture()
	h, err := NewReceiver(s, cfg)
	require.NoError(t, err)
	const series = 150
	observations := make([]*writepb.Series, series)
	rows := make([]Record, series)
	for i := range observations {
		point := vehicleSeries(1, float64(i))
		point.Labels["vehicle"] = fmt.Sprintf("%03d", i)
		labelBytes, err := json.Marshal(point.Labels)
		require.NoError(t, err)
		rows[i], err = observationRecord(string(labelBytes), cfg.Metrics["vehicle_position"], point.Observations[0])
		require.NoError(t, err)
		observations[i] = point
	}
	post := func(point *writepb.Series) int {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, receiverPost(t, &writepb.Request{Series: []*writepb.Series{point}}))
		if w.Code == http.StatusNoContent {
			require.Equal(t, "1", w.Header().Get(AcknowledgedHeader))
		} else {
			require.Empty(t, w.Header().Get(AcknowledgedHeader))
		}
		return w.Code
	}
	firstRetry := -1
	for i, point := range observations {
		code := post(point)
		if code == http.StatusTooManyRequests {
			firstRetry = i
			break
		}
		require.Equal(t, http.StatusNoContent, code)
	}
	require.Positive(t, firstRetry)
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("cold singleton did not start flushing")
	}
	// Every committed row is a singleton far below either normal full threshold.
	require.Positive(t, testutil.ToFloat64(s.metrics.frozen))
	require.Positive(t, testutil.ToFloat64(s.metrics.pending))
	require.LessOrEqual(t, testutil.ToFloat64(s.metrics.highWater), float64(opts.HeadBytes))
	require.Equal(t, http.StatusNoContent, post(observations[0]))
	conflict := proto.CloneOf(observations[0])
	conflict.Observations[0].GetPoint().X = proto.Float64(-1)
	require.Equal(t, http.StatusBadRequest, post(conflict))
	resume()
	for _, point := range observations[firstRetry:] {
		require.Eventually(t, func() bool {
			code := post(point)
			if code == http.StatusTooManyRequests {
				return false
			}
			require.Equal(t, http.StatusNoContent, code)
			return true
		}, 10*time.Second, time.Millisecond)
	}
	t.Logf("Head budget %d B, high water %.0f B; first 429 after %d single-series writes, %d series acknowledged after retry",
		opts.HeadBytes, testutil.ToFloat64(s.metrics.highWater), firstRetry, len(rows))
	require.LessOrEqual(t, testutil.ToFloat64(s.metrics.highWater), float64(opts.HeadBytes))
	require.NoError(t, s.Close())
	reopened, err := Open(dir, opts)
	require.NoError(t, err)
	defer func() { require.NoError(t, reopened.Close()) }()
	view := reopened.Snapshot()
	for i, row := range rows {
		got, err := view.Range(t.Context(), row.Series, 1, 1)
		require.NoError(t, err)
		row.SeriesID = uint64(i + 1)
		require.Equal(t, []Record{row}, got)
	}
}

func TestHeadLargeScanRemainsOneKey(t *testing.T) {
	cfg, input := receiverFixture()
	series := input.Series[0]
	scan := series.Observations[0]
	p := scan.GetMultipoint().Points[0]
	for proto.Size(scan) < headChunkPayload {
		scan.GetMultipoint().Points = append(scan.GetMultipoint().Points, p)
	}
	series.Observations = series.Observations[:1]
	opts := DefaultStoreOptions()
	opts.FlushInterval = 100 * time.Millisecond
	opts.Registerer = prometheus.NewRegistry()
	opts.GroupBytes, opts.HeadBytes = 512, 128<<10
	s, err := Open(t.TempDir(), opts)
	require.NoError(t, err)
	defer func() { require.NoError(t, s.Close()) }()
	h, err := NewReceiver(s, cfg)
	require.NoError(t, err)
	postStoreObservations(t, h, series, 204)
	require.Eventually(t, func() bool { return testutil.ToFloat64(s.metrics.flushed) == 1 }, 5*time.Second, time.Millisecond)
	postStoreObservations(t, h, series, 204)
	v := s.Snapshot()
	require.Equal(t, uint64(1), v.lsn)
	names := namesIn(t, v)
	require.Len(t, names, 1)
	got, err := v.Range(t.Context(), names[0], math.MinInt64, math.MaxInt64)
	require.NoError(t, err)
	require.Len(t, got, 1)
	stored := proto.CloneOf(scan)
	require.NoError(t, proto.Unmarshal(got[0].Body, stored))
	require.True(t, proto.Equal(scan, stored))
	// The Head now owns the complete geometry and charges its coordinates,
	// members and attributes while the immutable page is being published.
	require.GreaterOrEqual(t, testutil.ToFloat64(s.metrics.highWater)-float64(s.workBytes), float64(proto.Size(scan)))
	require.LessOrEqual(t, testutil.ToFloat64(s.metrics.highWater), float64(opts.HeadBytes))
}
