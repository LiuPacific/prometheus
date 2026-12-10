// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"math"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo/writepb"
)

func TestWindowBackfillAcrossSnapshot(t *testing.T) {
	const boundary = int64(2 * time.Hour / time.Millisecond)
	dir := t.TempDir()
	reg := prometheus.NewPedanticRegistry()
	opts := DefaultStoreOptions()
	opts.Registerer = reg
	s, err := Open(dir, opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	cfg, _ := receiverFixture()
	h, err := NewReceiver(s, cfg)
	require.NoError(t, err)
	post := func(id string, ts int64, x float64, status int) {
		p := vehicleSeries(ts, x)
		p.Labels["vehicle"] = id
		postStoreObservations(t, h, p, status)
	}
	post("A", -1, 1, http.StatusNoContent)
	post("A", boundary-2, 2, http.StatusNoContent)
	post("B", boundary-1, 3, http.StatusNoContent)
	post("A", boundary, 4, http.StatusNoContent)
	post("A", boundary+1, 5, http.StatusNoContent)
	old := s.Snapshot()

	merges := func() float64 {
		return geoMetric(t, reg, "window_compactions_total").GetCounter().GetValue()
	}
	require.Eventually(t, func() bool { return merges() >= 2 }, 10*time.Second, 5*time.Millisecond)
	before := merges()
	post("A", boundary-1, 6, http.StatusNoContent)
	post("A", boundary-1, 6, http.StatusNoContent)
	post("A", boundary-1, 7, http.StatusBadRequest)
	post("C", boundary-1, 8, http.StatusNoContent)
	check := func(view View, count int, expectedTime int64, x float64) {
		names, err := view.Series(t.Context())
		require.NoError(t, err)
		require.Len(t, names, count)
		rows, err := view.Range(t.Context(), vehicleLabels, math.MinInt64, math.MaxInt64)
		require.NoError(t, err)
		expected := []int64{-1, boundary - 2, boundary, boundary + 1}
		if expectedTime == boundary-1 {
			expected = []int64{-1, boundary - 2, boundary - 1, boundary, boundary + 1}
		}
		require.Len(t, rows, len(expected))
		for i, row := range rows {
			require.Equal(t, expected[i], row.Time)
			require.Equal(t, uint64(1), row.SeriesID)
			if row.Time == expectedTime {
				var obs writepb.Observation
				require.NoError(t, proto.Unmarshal(row.Body, &obs))
				require.Equal(t, x, obs.GetPoint().GetX())
			}
		}
		q := NewQuery(view, cfg.Metrics, DefaultQueryLimits())
		values, err := q.ReadFiltered(t.Context(), metricMatchers("vehicle_position"), boundary-1, proto.Int64(boundary), nil)
		require.NoError(t, err)
		defer values.Release()
		require.Len(t, values.Observations, count)
		for _, o := range values.Observations {
			if o.Labels.Get("vehicle") == "A" {
				require.Equal(t, expectedTime, o.Time)
				require.Equal(t, x, o.Points[0].X)
			}
		}
	}
	check(old, 2, boundary-2, 2)
	check(s.Snapshot(), 3, boundary-1, 6)
	require.Eventually(t, func() bool { return merges() > before }, 10*time.Second, 5*time.Millisecond)
	check(old, 2, boundary-2, 2)
	check(s.Snapshot(), 3, boundary-1, 6)
	require.NoError(t, s.Close())
	s, err = Open(dir, opts)
	require.NoError(t, err)
	check(s.Snapshot(), 3, boundary-1, 6)
}

func TestWindowPublicationWhileReading(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultStoreOptions()
	opts.FlushInterval = 100 * time.Millisecond
	s, err := Open(dir, opts)
	require.NoError(t, err)
	entered := make(chan struct{})
	release := make(chan struct{})
	// Stop the first disk publication after output validation but before the
	// manifest switch. Subsequent work can proceed after the channel closes.
	blockOnce := sync.OnceFunc(func() {
		close(entered)
		<-release
	})
	resume := sync.OnceFunc(func() { close(release) })
	t.Cleanup(func() { resume(); require.NoError(t, s.Close()) })
	s.storage.afterSealStep = func(step string) {
		if step == "block-renamed" {
			blockOnce()
		}
	}
	cfg, _ := receiverFixture()
	h, err := NewReceiver(s, cfg)
	require.NoError(t, err)
	postStoreObservations(t, h, vehicleSeries(10, 10), http.StatusNoContent)
	old := s.Snapshot()
	postStoreObservations(t, h, vehicleSeries(geoWindowWidth, 20), http.StatusNoContent)
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("window did not begin publication")
	}
	postStoreObservations(t, h, vehicleSeries(11, 11), http.StatusNoContent)
	postStoreObservations(t, h, vehicleSeries(10, 10), http.StatusNoContent)
	postStoreObservations(t, h, vehicleSeries(10, 99), http.StatusBadRequest)
	next := s.Snapshot()
	check := func() {
		rows, err := old.Range(t.Context(), vehicleLabels, 0, geoWindowWidth)
		require.NoError(t, err)
		require.Len(t, rows, 1)
		require.Equal(t, int64(10), rows[0].Time)
		keys, err := next.Range(t.Context(), vehicleLabels, 0, geoWindowWidth)
		require.NoError(t, err)
		require.Len(t, keys, 3)
		require.Equal(t, []int64{10, 11, geoWindowWidth}, []int64{keys[0].Time, keys[1].Time, keys[2].Time})
	}
	check()
	resume()
	for range 16 {
		check()
	}
}
