// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

func schedulerOptions(mode string) StoreOptions {
	o := testOptions(mode)
	o.Registerer = prometheus.NewRegistry()
	o.ActiveMaxAge, o.FlushInterval = time.Hour, time.Hour
	o.ActiveBufferBytes, o.MemoryPartTargetBytes = 1, 1
	o.BackgroundConcurrency, o.FlushConcurrency = 1, 1
	return o
}

func TestScheduledMergePreservesAgeAndPages(t *testing.T) {
	for _, mode := range []string{"memory", "wal"} {
		t.Run(mode, func(t *testing.T) {
			o := schedulerOptions(mode)
			o.MemoryMergeMaxInputs = 2
			o.MemoryPartsTargetCount, o.MemoryPartsMaxCount = 2, 4
			s, err := Open(t.TempDir(), o)
			require.NoError(t, err)
			defer s.Close()
			a, b := testPoint("sensor", 30, 1), testPoint("sensor", 10, 2)
			require.NoError(t, s.Write(t.Context(), []Record{a}))
			snap := s.Snapshot()
			var oldest time.Time
			var page *memoryPage
			require.Eventually(t, func() bool {
				s.indexMu.RLock()
				defer s.indexMu.RUnlock()
				if len(s.parts) != 1 {
					return false
				}
				p := s.parts[0].part
				oldest, page = p.oldest, p.rows[0].page
				return true
			}, 3*time.Second, time.Millisecond)
			require.False(t, oldest.IsZero())
			require.NoError(t, s.Write(t.Context(), []Record{b}))
			require.Eventually(t, func() bool { return testutil.ToFloat64(s.metrics.memoryMerges) == 1 }, 3*time.Second, time.Millisecond)
			func() {
				s.indexMu.RLock()
				defer s.indexMu.RUnlock()
				require.Len(t, s.parts, 1)
				p := s.parts[0].part
				require.Equal(t, oldest, p.oldest)
				require.Len(t, p.rows, 2)
				require.Same(t, page, p.rows[1].page)
				require.Equal(t, []int{1, 0}, p.byLSN)
				require.Equal(t, p.bytes+memoryPartStateBytes, s.budget.snapshot()[partStage].owned)
			}()
			a.SeriesID, b.SeriesID = 1, 1
			check := func() {
				t.Helper()
				rows, err := snap.Range(t.Context(), "sensor", 0, 40)
				require.NoError(t, err)
				checkRecords(t, []Record{a}, rows)
				rows, err = s.Snapshot().Range(t.Context(), "sensor", 0, 40)
				require.NoError(t, err)
				checkRecords(t, []Record{b, a}, rows)
			}
			check()
			require.NoError(t, s.Drain(t.Context()))
			require.Zero(t, s.budget.snapshot()[partStage].used())
			require.Zero(t, s.budget.snapshot()[frozenStage].used())
			check()
		})
	}
}

// Hit each boundary in isolation and check the reason assigned at admission.
// A timer must not change the age of an already installed source.
func TestScheduledFlushTrigger(t *testing.T) {
	for _, reason := range []string{"count", "capacity", "age", "drain", "close", "sealed"} {
		t.Run(reason, func(t *testing.T) {
			o := schedulerOptions("memory")
			rows := 1
			switch reason {
			case "count":
				o.MemoryPartsTargetCount, o.MemoryPartsMaxCount = 2, 2
				rows = 2
			case "capacity":
				o.MemoryPartsFlushBytes = 1
			case "age":
				o.FlushInterval = 100 * time.Millisecond
			case "sealed":
				o.MemoryPartMaxBytes = o.quotaMinimums()[partStage]
			}
			s, err := Open(t.TempDir(), o)
			require.NoError(t, err)
			defer s.Close()
			started := time.Now()
			for i := range rows {
				require.NoError(t, s.Write(t.Context(), []Record{testPoint("s", int64(i), float64(i))}))
				if i == 0 && rows > 1 {
					require.Eventually(t, func() bool {
						s.indexMu.RLock()
						defer s.indexMu.RUnlock()
						return len(s.parts) == 1
					}, 3*time.Second, time.Millisecond)
					require.Zero(t, testutil.ToFloat64(s.metrics.flushDispatched.WithLabelValues("count")))
				}
			}
			switch reason {
			case "close":
				require.NoError(t, s.Close())
			case "drain":
				require.NoError(t, s.Drain(t.Context()))
			default:
				require.Eventually(t, func() bool {
					return testutil.ToFloat64(s.metrics.persisted.WithLabelValues("regular")) == float64(rows)
				}, 3*time.Second, time.Millisecond)
			}
			require.Equal(t, 1., testutil.ToFloat64(s.metrics.flushDispatched.WithLabelValues(reason)))
			require.Equal(t, float64(rows), testutil.ToFloat64(s.metrics.flushDispatchedRows.WithLabelValues(reason)))
			if reason == "age" {
				require.GreaterOrEqual(t, time.Since(started), o.FlushInterval)
			}
			builds := rows
			if reason == "sealed" {
				builds = 0
			}
			require.Equal(t, float64(builds), testutil.ToFloat64(s.metrics.partBuilds.WithLabelValues("target")))
			require.Zero(t, s.budget.snapshot()[partStage].used())
		})
	}
}

func TestPartFlushPredictionAndLowWater(t *testing.T) {
	const mib = 1 << 20
	s := &Store{opts: testOptions("memory")}
	s.opts.MemoryPartsBytes = 64 * mib
	s.opts.MemoryPartsFlushBytes = 60 * mib
	s.opts.MemoryPartTargetBytes = 2 * mib
	s.opts.MemoryPartsTargetCount = 4
	s.opts.MemoryPartsMaxCount = 8
	now := time.Unix(1000, 0)
	trigger := func(n, used int) string {
		return s.flushReason(now, n, account{limit: 64 * mib, held: used * mib}, false, false)
	}
	require.Empty(t, trigger(1, 50))
	require.Equal(t, "count", trigger(8, 10))
	require.Equal(t, "reclaim", trigger(5, 10))
	require.Empty(t, trigger(4, 10))
	s.opts.ParallelParts = true
	require.Equal(t, "count", trigger(8, 10))
	require.Empty(t, trigger(7, 10))
	require.Equal(t, "capacity", trigger(8, 60))
	require.Equal(t, "reclaim", trigger(5, 41))
	require.Empty(t, trigger(4, 10))
	s.opts.ParallelParts = false
	require.Equal(t, "capacity", trigger(1, 60))
	require.Equal(t, "reclaim", trigger(1, 41))
	require.Empty(t, trigger(1, 40))
	require.Equal(t, "pressure", s.flushReason(now, 1, account{limit: 64 * mib}, false, true))
	require.Empty(t, trigger(1, 10))
	// Ten complete seconds at 4 MiB/s, with one outlier outside the P95.
	for range 10 {
		now = now.Add(time.Second)
		s.flow.install(now, 4*mib)
	}
	for range 19 {
		s.flow.release(4 * time.Second)
	}
	s.flow.release(25 * time.Second)
	require.Equal(t, 4*time.Second, s.flow.lag)
	require.Empty(t, trigger(2, 45))
	require.Equal(t, "prediction", trigger(2, 46))
	require.Equal(t, "reclaim", trigger(2, 42))
	require.Empty(t, trigger(2, 40))
	now = now.Add(time.Minute)
	require.Empty(t, trigger(2, 46))
}

func TestPartBuildLimits(t *testing.T) {
	for _, limit := range []string{"input", "workspace", "part_size"} {
		t.Run(limit, func(t *testing.T) {
			o := schedulerOptions("memory")
			o.ActiveBufferBytes = 8 << 20
			o.MemoryPartTargetBytes = 1 << 20
			switch limit {
			case "workspace":
				o.BuildWorkBytes = 36 << 10
			case "part_size":
				o.MemoryPartTargetBytes, o.MemoryPartMaxBytes = 40<<10, 40<<10
			}
			s, err := Open(t.TempDir(), o)
			require.NoError(t, err)
			defer s.Close()
			rows := make([]Record, 3*locationRows+1)
			for i := range rows {
				rows[i] = testPoint("point", int64(i), float64(i))
			}
			require.NoError(t, s.Write(t.Context(), rows))
			require.NoError(t, s.Drain(t.Context()))
			require.Positive(t, testutil.ToFloat64(s.metrics.partBuilds.WithLabelValues(limit)))
			require.Equal(t, float64(len(rows)), testutil.ToFloat64(s.metrics.flushDispatchedRows.WithLabelValues("drain")))
			require.Zero(t, testutil.ToFloat64(s.metrics.flushDispatched.WithLabelValues("sealed")))
			got, err := s.Snapshot().Range(t.Context(), "point", 0, int64(len(rows)))
			require.NoError(t, err)
			require.Len(t, got, len(rows))
			for i, r := range got {
				require.True(t, recordsEqual(rows[i], r))
			}
		})
	}
}
