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
	actual, err := os.Stat(filepath.Join(dir, "wal", walName(1), laneName(0)))
	require.NoError(t, err)
	require.Equal(t, float64(actual.Size()), geoMetric(t, reg, "wal_group_bytes").GetHistogram().GetSampleSum())
	require.Equal(t, float64(actual.Size()), geoMetric(t, reg, "wal_retained_bytes").GetGauge().GetValue())
	residentBytes := s.budget.snapshot()[activeStage].held
	require.Equal(t, float64(residentBytes), geoMetric(t, reg, "head_bytes", "state", "active").GetGauge().GetValue())
	require.Zero(t, geoMetric(t, reg, "write_queue_bytes", "geometry", "multipoint").GetGauge().GetValue())
	require.Equal(t, uint64(3), geoMetric(t, reg, "write_visibility_duration_seconds", "geometry", "multipoint").GetHistogram().GetSampleCount())

	// A client can see an error even though another item in the same group became visible.
	conflict, fresh := rows[0], rows[0]
	conflict.native = rows[1].native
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
	require.Zero(t, geoMetric(t, reg, "wal_retained_bytes").GetGauge().GetValue())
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
	age := int64(10)
	values, err := q.ReadFiltered(t.Context(), metricMatchers("fire_hotspots"), 0, &age, nil)
	require.NoError(t, err)
	values.Release()
	require.Equal(t, uint64(1), geoMetric(t, reg, "query_duration_seconds", "kind", "latest", "result", "success").GetHistogram().GetSampleCount())
	require.Equal(t, 2., geoMetric(t, reg, "query_members_total", "kind", "latest").GetCounter().GetValue())
	require.Equal(t, 2., geoMetric(t, reg, "query_observations_total", "kind", "latest").GetCounter().GetValue())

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
	opts.WALInflightGroups = 1
	opts.WALBufferBytes = 1
	s, err := Open(t.TempDir(), opts)
	require.NoError(t, err)
	entered, release := make(chan struct{}), make(chan struct{})
	failure := errors.New("injected append failure")
	s.pipeline.beforeSync = func(uint64) error { close(entered); <-release; return failure }
	done := make(chan error, 1)
	go func() { done <- s.Write(t.Context(), rows[1:2]) }()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("no sync")
	}
	require.Positive(t, s.budget.snapshot()[inflightStage].held)
	queueBytes := testutil.ToFloat64(s.metrics.scan.queueBytes)
	waitCount := geoMetric(t, reg, "write_queue_wait_seconds", "geometry", "multipoint").GetHistogram().GetSampleCount()
	second := make(chan error, 1)
	go func() { second <- s.Write(t.Context(), rows[1:2]) }()
	require.Eventually(t, func() bool { return s.budget.snapshot()[queueStage].held > 0 }, time.Second, time.Millisecond)
	close(release)
	require.ErrorIs(t, <-done, failure)
	require.ErrorIs(t, <-second, failure)
	require.Zero(t, queueBytes)
	require.Equal(t, uint64(1), waitCount)
	require.Zero(t, testutil.ToFloat64(s.metrics.scan.queueBytes))
	require.Zero(t, testutil.ToFloat64(s.metrics.scan.newObservations))
	require.Zero(t, testutil.ToFloat64(s.metrics.newMembers))
	require.ErrorIs(t, s.Close(), failure)
}

func TestGeoMetricsDuringCheckpoint(t *testing.T) {
	rows := storageRecords(t)
	opts := DefaultStoreOptions()
	opts.FlushInterval = 100 * time.Millisecond
	opts.Registerer = prometheus.NewPedanticRegistry()
	opts.ActiveBufferBytes = 8 << 10
	rows[1].native = &nativeObservation{scan: true, columns: testColumns(make([]nativePoint, 2048)...)}
	opts.ActiveHeadBytes = 1 << 20
	s, err := Open(t.TempDir(), opts)
	require.NoError(t, err)
	entered, release := make(chan struct{}), make(chan struct{})
	resume := sync.OnceFunc(func() { close(release) })
	t.Cleanup(func() { resume(); require.NoError(t, s.Close()) })
	pause := sync.OnceFunc(func() { close(entered); <-release })
	s.storage.afterSealStep = func(step string) {
		if step == "block-synced" {
			pause()
		}
	}
	require.NoError(t, s.Write(t.Context(), rows[1:2]))
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("small chunk did not reach publication")
	}
	// The staged index is already readable while WAL protects the unsynced output.
	require.Zero(t, testutil.ToFloat64(s.metrics.frozen))
	require.Zero(t, testutil.ToFloat64(s.metrics.memoryPartBytes))
	require.Zero(t, testutil.ToFloat64(s.metrics.memoryParts))
	got, err := s.Snapshot().Range(t.Context(), rows[1].Series, rows[1].Time, rows[1].Time)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.True(t, recordsEqual(rows[1], got[0]))
	require.Zero(t, testutil.ToFloat64(s.metrics.active))
	pending := testutil.ToFloat64(s.metrics.walBytes)
	require.Positive(t, pending)
	require.NoError(t, s.Write(t.Context(), rows[:1]))
	require.Equal(t, float64(s.budget.snapshot()[activeStage].held), testutil.ToFloat64(s.metrics.active))
	all := testutil.ToFloat64(s.metrics.walBytes)
	require.Greater(t, all, pending)
	resume()
	require.Eventually(t, func() bool { return testutil.ToFloat64(s.metrics.flushed) == 1 }, 5*time.Second, time.Millisecond)
	// Publishing a chunk can release Head memory while its WAL segment is still open.
	require.Equal(t, 1., testutil.ToFloat64(s.metrics.flushed))
	require.GreaterOrEqual(t, testutil.ToFloat64(s.metrics.walBytes), all-pending)
}

func TestActiveAgeWhileFrozenIsFull(t *testing.T) {
	reg := prometheus.NewRegistry()
	o := testOptions("memory")
	o.Registerer = reg
	o.BackgroundConcurrency, o.FlushConcurrency = 1, 1
	o.ActiveBufferBytes, o.FrozenHeadBytes = 1, o.quotaMinimums()[frozenStage]
	partLimit := o.quotaMinimums()[partStage]
	o.MemoryPartsBytes, o.MemoryPartTargetBytes, o.MemoryPartMaxBytes, o.MemoryPartsFlushBytes = partLimit, 1, partLimit, 1
	s, err := Open(t.TempDir(), o)
	require.NoError(t, err)
	defer s.Close()
	entered, gate := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(gate) })
	defer release()
	hold := sync.OnceFunc(func() { close(entered); <-gate })
	s.storage.afterSealStep = func(step string) {
		if step == "flush-build" {
			hold()
		}
	}
	require.NoError(t, s.Write(t.Context(), []Record{testPoint("one", 1, 1)}))
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("missing disk build")
	}
	require.NoError(t, s.Write(t.Context(), []Record{testPoint("two", 1, 2)}))
	require.Eventually(t, func() bool {
		return testutil.ToFloat64(s.metrics.queue.WithLabelValues("frozen")) == 1 && testutil.ToFloat64(s.metrics.age.WithLabelValues("active")) > 0
	}, time.Second, 5*time.Millisecond)
	require.Equal(t, 2.0, testutil.ToFloat64(s.metrics.activeRows))
	require.Zero(t, testutil.ToFloat64(s.metrics.frozenRows))
	release()
	require.NoError(t, s.Drain(t.Context()))
	require.Positive(t, geoMetric(t, reg, "stage_wait_seconds", "stage", "frozen").GetHistogram().GetSampleSum())
	require.Zero(t, testutil.ToFloat64(s.metrics.age.WithLabelValues("active")))
	require.Zero(t, testutil.ToFloat64(s.metrics.queue.WithLabelValues("frozen")))
}

// Starting a flush early should not be reported as running out of Part
// capacity. Hold the only worker and vary only the count limit.
func TestPartWaitAttribution(t *testing.T) {
	for _, tc := range []struct {
		count int
		wait  string
	}{
		{32, "background"},
		{1, "memory_parts"},
	} {
		t.Run(tc.wait, func(t *testing.T) {
			reg := prometheus.NewRegistry()
			o := testOptions("memory")
			o.Registerer = reg
			o.BackgroundConcurrency, o.FlushConcurrency = 1, 1
			o.ActiveBufferBytes, o.MemoryPartTargetBytes, o.MemoryPartsFlushBytes = 1, 1, 1
			o.MemoryPartsTargetCount, o.MemoryPartsMaxCount = 1, tc.count
			s, err := Open(t.TempDir(), o)
			require.NoError(t, err)
			defer s.Close()
			entered, gate := make(chan struct{}), make(chan struct{})
			release := sync.OnceFunc(func() { close(gate) })
			defer release()
			hold := sync.OnceFunc(func() { close(entered); <-gate })
			s.storage.afterSealStep = func(step string) {
				if step == "flush-build" {
					hold()
				}
			}
			require.NoError(t, s.Write(t.Context(), []Record{testPoint("one", 1, 1)}))
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("missing disk build")
			}
			require.NoError(t, s.Write(t.Context(), []Record{testPoint("two", 1, 2)}))
			require.Eventually(t, func() bool {
				return testutil.ToFloat64(s.metrics.queue.WithLabelValues("frozen")) == 1 && testutil.ToFloat64(s.metrics.frozenRows) == 1
			}, time.Second, 5*time.Millisecond)
			release()
			require.NoError(t, s.Drain(t.Context()))
			wait := func(stage string) float64 {
				return geoMetric(t, reg, "stage_wait_seconds", "stage", stage).GetHistogram().GetSampleSum()
			}
			require.Positive(t, wait(tc.wait))
			// A full Part slot becomes free at handoff; the same worker
			// may still be publishing it when the next build is due.
			if tc.count > 1 {
				require.Zero(t, wait("memory_parts"))
			}
		})
	}
}

// Keep the publication lock shared after the durable direct flush. Readers
// still see the old LSN, and the request must not have a successful receipt.
func TestDirectDurableVisibility(t *testing.T) {
	for _, mode := range []string{"wal", "memory"} {
		t.Run(mode, func(t *testing.T) {
			o := testOptions(mode)
			o.Registerer = prometheus.NewRegistry()
			o.ActiveHeadBytes, o.ActiveBufferBytes = o.quotaMinimums()[activeStage], 1
			s, err := Open(t.TempDir(), o)
			require.NoError(t, err)
			defer s.Close()
			entered, gate := make(chan struct{}), make(chan struct{})
			unlock := sync.OnceFunc(func() { close(gate) })
			defer unlock()
			hold := sync.OnceFunc(func() { close(entered); <-gate })
			s.storage.afterSealStep = func(event string) {
				if event == "flush-before-publish" {
					hold()
				}
			}
			m := s.metrics
			done := queuePoint(t, s, "direct", 7, 5)
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("missing direct publication")
			}
			previous := s.Snapshot()
			require.Zero(t, previous.lsn)
			require.Zero(t, testutil.ToFloat64(m.directDurable))
			func() {
				s.indexMu.RLock()
				defer s.indexMu.RUnlock()
				unlock()
				require.Eventually(t, func() bool {
					return testutil.ToFloat64(m.directDurable) == 1
				}, 3*time.Second, time.Millisecond)
				require.Zero(t, s.last)
				require.Zero(t, testutil.ToFloat64(m.unpublished))
				require.Zero(t, testutil.ToFloat64(m.persisted.WithLabelValues("direct")))
				if mode == "wal" {
					require.Equal(t, 1., testutil.ToFloat64(m.syncedPending))
				}
				noReceipt(t, done)
			}()
			require.NoError(t, awaitWrite(t, done))
			require.Zero(t, testutil.ToFloat64(m.syncedPending))
			require.Zero(t, testutil.ToFloat64(m.directDurable))
			require.Equal(t, 1., testutil.ToFloat64(m.persisted.WithLabelValues("direct")))
			got, err := previous.Range(t.Context(), "direct", 0, 10)
			require.NoError(t, err)
			require.Empty(t, got)
			got, err = s.Snapshot().Range(t.Context(), "direct", 0, 10)
			require.NoError(t, err)
			require.Len(t, got, 1)
			require.True(t, recordsEqual(got[0], testPoint("direct", 7, 5)))
		})
	}
}
