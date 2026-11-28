// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"

	"github.com/prometheus/prometheus/geo/plan"
	"github.com/prometheus/prometheus/model/labels"
)

func geoMetric(t *testing.T, reg *prometheus.Registry, name string, labelPairs ...string) *dto.Metric {
	t.Helper()
	families, err := reg.Gather()
	require.NoError(t, err)
	want := labels.FromStrings(labelPairs...)
	for _, family := range families {
		if family.GetName() != "prometheus_geo_"+name {
			continue
		}
		for _, metric := range family.Metric {
			if len(metric.Label) != want.Len() {
				continue
			}
			match := true
			for _, label := range metric.Label {
				if want.Get(label.GetName()) != label.GetValue() {
					match = false
					break
				}
			}
			if match {
				return metric
			}
		}
	}
	t.Fatalf("missing metric family %s with labels %s", name, want)
	return nil
}

func TestGeoMetricsMixedCommitAndRecovery(t *testing.T) {
	reg := prometheus.NewPedanticRegistry()
	dir := t.TempDir()
	opts := DefaultStoreOptions()
	opts.Registerer = reg
	s, err := Open(dir, opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	rows := storageRecords(t) // A Point, a 24-member MultiPoint and an empty MultiPoint.
	require.NoError(t, s.Write(t.Context(), append(rows, rows[1])))
	counter := func(geometry, result string) float64 {
		return geoMetric(t, reg, "write_observations_total", "geometry", geometry, "result", result).GetCounter().GetValue()
	}
	require.Equal(t, 1., counter("point", "new"))
	require.Equal(t, 2., counter("multipoint", "new"))
	require.Equal(t, 1., counter("multipoint", "duplicate"))
	for _, result := range []string{"new", "duplicate"} {
		require.Equal(t, 24., geoMetric(t, reg, "write_scan_members_total", "result", result).GetCounter().GetValue())
	}
	require.Equal(t, uint64(1), geoMetric(t, reg, "wal_sync_duration_seconds").GetHistogram().GetSampleCount())
	group := geoMetric(t, reg, "wal_group_observations").GetHistogram()
	require.Equal(t, uint64(1), group.GetSampleCount())
	require.Equal(t, 3., group.GetSampleSum())
	actual, err := os.Stat(filepath.Join(dir, "wal", walName(1)))
	require.NoError(t, err)
	require.Equal(t, float64(actual.Size()), geoMetric(t, reg, "wal_group_bytes").GetHistogram().GetSampleSum())
	require.Equal(t, float64(actual.Size()), geoMetric(t, reg, "wal_uncheckpointed_bytes").GetGauge().GetValue())
	require.Equal(t, float64(rows[0].size()+rows[1].size()+rows[2].size()), geoMetric(t, reg, "head_bytes", "state", "active").GetGauge().GetValue())
	require.Zero(t, geoMetric(t, reg, "write_queue_bytes", "geometry", "multipoint").GetGauge().GetValue())
	require.Equal(t, uint64(3), geoMetric(t, reg, "write_visibility_duration_seconds", "geometry", "multipoint").GetHistogram().GetSampleCount())

	// A client can see an error even though another item in the same group became visible.
	conflict, fresh := rows[0], rows[0]
	conflict.Body = rows[1].Body
	fresh.Series = `{"__name__":"another"}`
	require.ErrorIs(t, s.Write(t.Context(), []Record{conflict, fresh}), ErrConflict)
	require.Equal(t, 2., counter("point", "new"))
	require.Equal(t, 1., counter("multipoint", "duplicate"))
	require.NoError(t, s.Close())
	families, err := reg.Gather()
	require.NoError(t, err)
	require.Empty(t, families)
	s, err = Open(dir, opts)
	require.NoError(t, err)
	require.Zero(t, counter("point", "new"))
	require.Zero(t, counter("multipoint", "new"))
	require.Zero(t, geoMetric(t, reg, "wal_uncheckpointed_bytes").GetGauge().GetValue())
	require.Positive(t, geoMetric(t, reg, "recovery_duration_seconds").GetGauge().GetValue())
	require.Equal(t, uint64(1), geoMetric(t, reg, "checkpoint_duration_seconds").GetHistogram().GetSampleCount())
	require.NoError(t, s.Write(t.Context(), rows))
	require.Equal(t, 1., counter("point", "duplicate"))
	require.Equal(t, 2., counter("multipoint", "duplicate"))
	require.Equal(t, 24., geoMetric(t, reg, "write_scan_members_total", "result", "duplicate").GetCounter().GetValue())
}

func TestGeoMetricsRejectionsAndQueries(t *testing.T) {
	reg := prometheus.NewPedanticRegistry()
	opts := DefaultStoreOptions()
	opts.Registerer = reg
	s, err := Open(t.TempDir(), opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	limits, req := receiverFixture()
	receiver, err := NewReceiver(s, limits)
	require.NoError(t, err)
	post := func(expect int) {
		w := httptest.NewRecorder()
		receiver.ServeHTTP(w, receiverPost(t, req))
		require.Equal(t, expect, w.Code, w.Body.String())
	}
	post(http.StatusNoContent)
	q := NewQuery(s.Snapshot(), limits.Metrics, DefaultQueryLimits())
	p := &plan.Expr{Matchers: fixedMatchers("fire_hotspots", "", ""), Window: 10}
	_, err = q.Geometry(t.Context(), p, 0)
	require.NoError(t, err)
	_, err = q.Count(t.Context(), p, 0)
	require.NoError(t, err)
	raw := *p
	raw.History = true
	_, err = q.Geometry(t.Context(), &raw, 1)
	require.NoError(t, err)
	_, err = q.Count(t.Context(), &raw, 1)
	require.NoError(t, err)
	_, err = q.Join(t.Context(), p, []string{"region"}, 0, 0, func(func(labels.Labels, float64) error) error { return nil })
	require.NoError(t, err)
	_, err = q.Join(t.Context(), p, nil, 0, 0, nil)
	require.ErrorIs(t, err, ErrQuery)
	for _, kind := range []string{"latest", "count", "raw", "count_over_time", "join"} {
		require.Equal(t, uint64(1), geoMetric(t, reg, "query_duration_seconds", "kind", kind, "result", "success").GetHistogram().GetSampleCount())
	}
	require.Equal(t, 1., geoMetric(t, reg, "join_native_queries_total").GetCounter().GetValue())
	require.Equal(t, uint64(1), geoMetric(t, reg, "query_duration_seconds", "kind", "join", "result", "error").GetHistogram().GetSampleCount())
	require.Equal(t, 2., geoMetric(t, reg, "query_members_total", "kind", "latest").GetCounter().GetValue())
	require.Equal(t, 2., geoMetric(t, reg, "query_observations_total", "kind", "raw").GetCounter().GetValue())

	req.Series[0].Observations[0].GetMultipoint().Points = nil
	post(http.StatusBadRequest)
	require.Equal(t, 1., testutil.ToFloat64(s.metrics.rejected.WithLabelValues("conflict")))
	limits.MaxDecodedBytes = 1
	require.NoError(t, receiver.ApplyOptions(limits))
	post(http.StatusRequestEntityTooLarge)
	require.Equal(t, 1., testutil.ToFloat64(s.metrics.rejected.WithLabelValues("too_large")))
}

func TestGeoMetricsPendingSyncFailure(t *testing.T) {
	rows := storageRecords(t)
	opts := DefaultStoreOptions()
	reg := prometheus.NewPedanticRegistry()
	opts.Registerer = reg
	opts.QueueBytes = rows[1].size()
	opts.GroupBytes = 1
	s, err := Open(t.TempDir(), opts)
	require.NoError(t, err)
	entered, release := make(chan struct{}), make(chan struct{})
	failure := errors.New("injected append failure")
	s.log = interceptAppend{s.log, func(uint64, []Record) error { close(entered); <-release; return failure }}
	done := make(chan error, 1)
	go func() { done <- s.Write(t.Context(), rows[1:2]) }()
	<-entered
	queueBytes := testutil.ToFloat64(s.metrics.scan.queueBytes)
	waitCount := geoMetric(t, reg, "write_queue_wait_seconds", "geometry", "multipoint").GetHistogram().GetSampleCount()
	err = s.Write(t.Context(), rows[1:2])
	close(release)
	require.ErrorIs(t, <-done, failure)
	require.ErrorIs(t, err, ErrBusy)
	require.Equal(t, float64(rows[1].size()), queueBytes)
	require.Equal(t, uint64(1), waitCount)
	require.Zero(t, testutil.ToFloat64(s.metrics.scan.queueBytes))
	require.Zero(t, testutil.ToFloat64(s.metrics.scan.newObservations))
	require.Zero(t, testutil.ToFloat64(s.metrics.newMembers))
	require.ErrorIs(t, s.Close(), failure)
}

func TestGeoMetricsDuringCheckpoint(t *testing.T) {
	rows := storageRecords(t)
	opts := DefaultStoreOptions()
	opts.Registerer = prometheus.NewPedanticRegistry()
	opts.HeadBytes = 2 * rows[1].size()
	opts.GroupBytes = 64
	s, err := Open(t.TempDir(), opts)
	require.NoError(t, err)
	entered, release := make(chan struct{}), make(chan struct{})
	resume := sync.OnceFunc(func() { close(release) })
	t.Cleanup(func() { resume(); require.NoError(t, s.Close()) })
	s.log.(*disk).afterSealStep = func(step string) {
		if step == "block-synced" {
			close(entered)
			<-release
		}
	}
	require.NoError(t, s.Write(t.Context(), rows[1:2]))
	<-entered
	require.Equal(t, float64(rows[1].size()), testutil.ToFloat64(s.metrics.frozen))
	require.Zero(t, testutil.ToFloat64(s.metrics.active))
	pending := testutil.ToFloat64(s.metrics.walBytes)
	require.Positive(t, pending)
	require.NoError(t, s.Write(t.Context(), rows[:1]))
	require.Equal(t, float64(rows[0].size()), testutil.ToFloat64(s.metrics.active))
	all := testutil.ToFloat64(s.metrics.walBytes)
	require.Greater(t, all, pending)
	resume()
	require.Eventually(t, func() bool { return testutil.ToFloat64(s.metrics.frozen) == 0 }, 5*time.Second, time.Millisecond)
	require.Equal(t, all-pending, testutil.ToFloat64(s.metrics.walBytes))
}
