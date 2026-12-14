// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

func TestRecentQueryCacheOptions(t *testing.T) {
	h := hostLimits{memory: 8 << 30, files: 1024}
	plain, err := (StoreOptions{}).resolve(h)
	require.NoError(t, err)
	require.Zero(t, plain.QueryCacheBytes)
	require.Zero(t, newLedger(plain).snapshot()[cacheStage])
	o, err := (StoreOptions{QueryCachePercent: 50}).resolve(h)
	require.NoError(t, err)
	require.Equal(t, 5153960755, o.MemoryBytes)
	require.Equal(t, o.MemoryBytes/2, o.QueryCacheBytes)
	require.Equal(t, plain.MemoryPartsBytes, o.MemoryPartsBytes)
	require.Equal(t, plain.ActiveHeadBytes, o.ActiveHeadBytes)
	require.Equal(t, plain.WALInflightBytes, o.WALInflightBytes)
	require.Equal(t, plain.minimumBytes()+cacheDirectoryBytes(o.QueryCacheBytes), o.minimumBytes())
	o, err = (StoreOptions{MemoryBytes: 128 << 20, QueryCacheBytes: 1 << 20, QueryCachePercent: 90}).resolve(h)
	require.NoError(t, err)
	require.Equal(t, 1<<20, o.QueryCacheBytes)
	require.Zero(t, o.QueryCachePercent)
	for _, invalid := range []StoreOptions{
		{QueryCacheBytes: -1},
		{QueryCacheBytes: 1},
		{QueryCacheBytes: 6 << 30},
		{QueryCachePercent: -1},
		{QueryCachePercent: 100},
	} {
		_, err = invalid.resolve(h)
		require.Error(t, err)
	}
}

func TestRecentQueryCacheHandoff(t *testing.T) {
	for _, mode := range []string{"wal", "memory"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			cfg := testOptions(mode)
			cfg.ActiveMaxAge, cfg.FlushInterval = time.Hour, time.Hour
			cfg.QueryCacheBytes, cfg.FlushBatchRows = 1<<20, 1
			reg := prometheus.NewRegistry()
			cfg.Registerer = reg
			s, err := Open(dir, cfg)
			require.NoError(t, err)
			defer s.Close()
			rows := []Record{testPoint("a", 10, 1), testPoint("a", 20, 2), testPoint("other", 10, -1)}
			for i, members := range [][]nativePoint{
				nil,
				{{x: 2, y: -1}, {x: 3, y: 4, attrs: []nativeAttr{{name: "tag", isText: true, text: "ok"}}}, {x: 2, y: -1}},
			} {
				o := &nativeObservation{scan: true, columns: testColumns(members...)}
				o.finishSizes()
				rows = append(rows, Record{Series: "scan", Time: int64(i + 10), native: o})
			}
			require.NoError(t, s.Write(t.Context(), rows))
			before := s.Snapshot()
			s.indexMu.RLock()
			_, original, ok := s.headRecord(1)
			s.indexMu.RUnlock()
			require.True(t, ok)
			require.NoError(t, s.Drain(t.Context()))
			b := s.budget
			a := b.snapshot()
			for _, st := range []stage{activeStage, frozenStage, partStage, inflightStage, retiredStage} {
				require.Zero(t, a[st].used(), stageNames[st])
			}
			require.Greater(t, a[cacheStage].owned, b.directoryBytes())
			require.Equal(t, float64(len(rows)), geoMetric(t, reg, "query_cache_observations").GetGauge().GetValue())
			b.mu.Lock()
			kept := b.recent.lookup(1)
			b.mu.Unlock()
			require.NotNil(t, kept)
			require.Same(t, original, kept.page)
			for _, row := range rows {
				got, err := before.Range(t.Context(), row.Series, row.Time, row.Time)
				require.NoError(t, err)
				require.Len(t, got, 1)
				require.True(t, recordsEqual(row, got[0]))
			}
			require.Equal(t, float64(len(rows)), geoMetric(t, reg, "query_cache_lookups_total", "result", "hit").GetCounter().GetValue())

			backfill := testPoint("a", 15, 3)
			require.NoError(t, s.Write(t.Context(), []Record{backfill}))
			require.NoError(t, s.Drain(t.Context()))
			fresh := s.Snapshot()
			for _, tc := range []struct {
				v    View
				want int64
			}{{before, 10}, {fresh, 15}} {
				q := NewQuery(tc.v, nil, DefaultQueryLimits())
				k, err := q.latest(t.Context(), "a", 15)
				require.NoError(t, err)
				require.Equal(t, tc.want, k.time)
			}
			require.Positive(t, geoMetric(t, reg, "query_cache_exact_total").GetCounter().GetValue())
			require.NoError(t, s.Write(t.Context(), []Record{backfill}))
			require.ErrorIs(t, s.Write(t.Context(), []Record{testPoint("a", 15, -10)}), ErrConflict)
			require.Equal(t, fresh.lsn, s.Snapshot().lsn)
			require.NoError(t, s.Close())
			require.Zero(t, b.snapshot()[cacheStage].used())
			reopened, err := Open(dir, cfg)
			require.NoError(t, err)
			defer reopened.Close()
			require.Zero(t, geoMetric(t, reg, "query_cache_observations").GetGauge().GetValue())
			got, err := reopened.Snapshot().Range(t.Context(), "a", 10, 20)
			require.NoError(t, err)
			require.Len(t, got, 3)
			require.True(t, recordsEqual(backfill, got[1]))
		})
	}
}

func TestRecentQueryCachePressureWithReader(t *testing.T) {
	o := testOptions("wal")
	o.QueryCacheBytes, o.DecodeBytes = 1<<20, o.MemoryBytes
	s, err := Open(t.TempDir(), o)
	require.NoError(t, err)
	defer s.Close()
	row := testPoint("sensor", 1, 1)
	require.NoError(t, s.Write(t.Context(), []Record{row}))
	require.NoError(t, s.Drain(t.Context()))
	v := s.Snapshot()
	r, unpin, hit, err := s.borrowResident(1, nil, nil)
	require.NoError(t, err)
	require.True(t, hit)
	b := s.budget
	b.mu.Lock()
	need := b.free() + 1
	b.mu.Unlock()
	before := b.snapshot()
	require.Positive(t, before[retiredStage].held)
	require.Zero(t, before[retiredStage].owned)
	// No background progress is necessary to reclaim the cache. A pinned
	// page changes owner, and the released locator alone covers the deficit.
	require.True(t, b.take(decodeStage, need))
	after := b.snapshot()
	require.Equal(t, b.directoryBytes(), after[cacheStage].used())
	require.Equal(t, before[retiredStage].held, after[retiredStage].owned)
	require.True(t, recordsEqual(row, r))
	require.True(t, b.take(decodeStage, -need))
	unpin()
	require.Zero(t, b.snapshot()[retiredStage].used())
	got, err := v.Range(t.Context(), "sensor", 1, 1)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.True(t, recordsEqual(row, got[0]))
}

func TestRecentQueryCacheTurnover(t *testing.T) {
	o := testOptions("memory")
	o.QueryCacheBytes = 32 << 10
	o.ActiveMaxAge, o.FlushInterval = time.Hour, time.Hour
	s, err := Open(t.TempDir(), o)
	require.NoError(t, err)
	defer s.Close()
	ctx := t.Context()
	const batches = 48
	var wg sync.WaitGroup
	for seq := range batches {
		rows := make([]Record, 8)
		for i := range rows {
			ts := int64(seq*len(rows) + i + 1)
			rows[i] = testPoint("hot", ts, float64(ts))
		}
		require.NoError(t, s.Write(ctx, rows))
		if seq%8 == 7 {
			v := s.Snapshot()
			wg.Go(func() {
				for i := range 4 {
					at := int64(v.lsn) - int64(i)
					got, readErr := v.Range(ctx, "hot", at, at)
					if readErr != nil || len(got) != 1 || !recordsEqual(got[0], testPoint("hot", at, float64(at))) {
						t.Errorf("expected timestamp %d, got %d rows, error %v", at, len(got), readErr)
					}
				}
			})
			require.NoError(t, s.Drain(ctx))
		}
	}
	wg.Wait()
	b := s.budget
	b.mu.Lock()
	recent := b.recent.rows
	evicted := b.recent.stats.evicted
	first, last := b.recent.lookup(1), b.recent.lookup(batches*8)
	mismatches := 0
	for i := range batches * 8 {
		n := uint64(i + 1)
		k := b.recent.exact(1, int64(n), batches*8)
		if v := b.recent.lookup(n); (v == nil) != (k == 0) || k != 0 && k != n {
			mismatches++
		}
	}
	b.mu.Unlock()
	require.Zero(t, mismatches)
	require.Positive(t, evicted)
	require.Positive(t, recent)
	require.Nil(t, first)
	require.NotNil(t, last)
	a := b.snapshot()[cacheStage]
	require.LessOrEqual(t, a.peak, o.QueryCacheBytes)
	got, err := s.Snapshot().Range(ctx, "hot", 1, batches*8)
	require.NoError(t, err)
	require.Len(t, got, batches*8)
	for i := range got {
		require.True(t, recordsEqual(got[i], testPoint("hot", int64(i+1), float64(i+1))))
	}
}

func TestRecentQueryCacheBypass(t *testing.T) {
	for _, tc := range []struct {
		label         string
		cache, reader int
	}{
		{"disabled", 0, 1 << 20}, {"small", 1024, 1 << 20}, {"pinned limit", 1 << 20, 1},
	} {
		t.Run(tc.label, func(t *testing.T) {
			o := testOptions("memory")
			o.QueryCacheBytes, o.RetiredBytes = tc.cache, tc.reader
			s, err := Open(t.TempDir(), o)
			require.NoError(t, err)
			defer s.Close()
			points := make([]nativePoint, 256)
			for i := range points {
				points[i] = nativePoint{x: float64(i), y: 1}
			}
			n := &nativeObservation{scan: true, columns: testColumns(points...)}
			n.finishSizes()
			row := Record{Series: "scan", Time: 12, native: n}
			require.NoError(t, s.Write(t.Context(), []Record{row}))
			require.NoError(t, s.Drain(t.Context()))
			_, _, hot, err := s.borrowResident(1, nil, nil)
			require.NoError(t, err)
			require.False(t, hot)
			got, err := s.Snapshot().Range(t.Context(), "scan", 12, 12)
			require.NoError(t, err)
			require.Len(t, got, 1)
			require.True(t, recordsEqual(row, got[0]))
			require.Zero(t, s.budget.snapshot()[retiredStage].used())
		})
	}
}
