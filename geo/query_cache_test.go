// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"os"
	"path/filepath"
	"slices"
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
		{QueryCacheBytes: 256<<10 - 1},
		{QueryCacheBytes: 6 << 30},
		{QueryCachePercent: -1},
		{QueryCachePercent: 100},
	} {
		_, err = invalid.resolve(h)
		require.Error(t, err)
	}
}

// Each adjacent pair of queries reads a different observation in the same
// page. Even times exercise the pinned time index, odd times the LSN lookup.
func TestQueryColumnCacheReadPaths(t *testing.T) {
	for _, mode := range []string{"wal", "memory"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			cfg := DefaultStoreOptions()
			cfg.MemoryBytes, cfg.Durability = 256<<20, mode
			cfg.ActiveMaxAge, cfg.FlushInterval = time.Hour, time.Hour
			cfg.QueryCacheBytes = 8 << 20
			reg := prometheus.NewPedanticRegistry()
			cfg.Registerer = reg
			s, err := Open(dir, cfg)
			require.NoError(t, err)
			defer s.Close()
			const series = `{"__name__":"track"}`
			rows := make([]Record, 128)
			for i := range rows {
				rows[i] = testPoint(series, 1000+2*int64(i), float64(i)/100)
			}
			require.NoError(t, s.Write(t.Context(), rows))
			before := s.Snapshot()
			require.NoError(t, s.Drain(t.Context()))
			b := s.budget
			for _, st := range []stage{activeStage, frozenStage, partStage, inflightStage, retiredStage} {
				require.Zero(t, b.snapshot()[st].used(), stageNames[st])
			}
			require.Equal(t, b.directoryBytes(), b.snapshot()[cacheStage].owned)
			for j := range b.recent.stats {
				stats := &b.recent.stats[j]
				require.Zero(t, stats.blocks[blockRequest].Load())
				require.Zero(t, stats.blocks[blockEvict].Load())
				require.Zero(t, stats.resident.Load())
			}
			// A non-query reader sees complete records without ever touching
			// the admission policy, even if it has a query budget.
			got, err := before.Range(t.Context(), series, 1000, 1002)
			require.NoError(t, err)
			require.Len(t, got, 2)
			require.True(t, recordsEqual(rows[0], got[0]))
			_, _, err = s.storage.readQueryRecord(t.Context(), 1, NewQuery(before, nil, DefaultQueryLimits()), nil)
			require.NoError(t, err)
			require.Zero(t, b.recent.stats[cacheHeader].blocks[blockRequest].Load())
			if s.opts.mappingSlots < 2 {
				t.Skip("insufficient shared mapping slots")
			}
			read := func(v View, at, want int64, x float64) {
				t.Helper()
				q := NewQuery(v, nil, DefaultQueryLimits())
				it := ObservationIterator{ctx: t.Context(), query: q, atMS: at, maxAgeMS: 100}
				r, err := it.loadCandidate(observationCandidate{name: series}, MetricSchema{})
				require.NoError(t, err)
				require.Equal(t, want, r.Time)
				require.Equal(t, x, r.native.point.x)
			}
			hdr, val := &b.recent.stats[cacheHeader], &b.recent.stats[cacheValue]
			read(before, 1000, 1000, 0)
			require.Zero(t, hdr.resident.Load())
			require.Zero(t, val.resident.Load())
			read(before, 1003, 1002, .01)
			require.Positive(t, hdr.resident.Load())
			require.Positive(t, val.resident.Load())
			snappy, delta := hdr.blocks[blockSnappy].Load(), val.blocks[blockDelta].Load()
			require.Positive(t, snappy)
			require.Positive(t, delta)
			read(before, 1004, 1004, .02)
			// If the header and both coordinates land on the same shard,
			// the second fill wave admits the remaining coordinate.
			warmed := val.blocks[blockDelta].Load()
			require.Less(t, warmed-delta, delta/2)
			read(before, 1007, 1006, .03)
			require.Equal(t, snappy, hdr.blocks[blockSnappy].Load())
			require.Equal(t, warmed, val.blocks[blockDelta].Load())
			require.EqualValues(t, 2, hdr.blocks[blockHit].Load())
			require.Positive(t, val.blocks[blockHit].Load())
			require.EqualValues(t, 2, b.recent.reads[2].Load())
			require.EqualValues(t, 2, b.recent.reads[3].Load())
			require.Equal(t, 2., geoMetric(t, reg, "query_column_blocks_total", "kind", "header", "event", "hit").GetCounter().GetValue())
			require.Zero(t, b.snapshot()[cacheStage].reserved)
			require.Greater(t, b.snapshot()[cacheStage].owned, b.directoryBytes())

			t.Logf("two cold reads, then exact and LSN at different observations: header hits=%d, value hits=%d, Snappy headers=%d, expanded values=%d", hdr.blocks[blockHit].Load(), val.blocks[blockHit].Load(), snappy, warmed)
			// The replacement has the same path, segment metadata, payload
			// and checksums. Only the mapping generation changes.
			part, i := diskPartForLSN(t, s.storage, 1)
			v, err := mapChunk(s.storage.partDir(part), part)
			require.NoError(t, err)
			row, err := v.nativeRow(i, true)
			require.NoError(t, err)
			path := filepath.Join(v.dir, columnFile(row.column.segment))
			v.close()
			data, err := os.ReadFile(path)
			require.NoError(t, err)
			require.NoError(t, s.storage.mappings.retire(path))
			require.NoError(t, os.WriteFile(path+".replacement", data, 0o600))
			require.NoError(t, os.Rename(path+".replacement", path))
			read(before, 1004, 1004, .02)
			require.Equal(t, snappy+1, hdr.blocks[blockSnappy].Load())
			require.EqualValues(t, 2, hdr.blocks[blockHit].Load())
			t.Logf("same path new inode after retirement: Snappy headers=%d, hits=%d", hdr.blocks[blockSnappy].Load(), hdr.blocks[blockHit].Load())

			backfill := testPoint(series, 1007, -3)
			require.NoError(t, s.Write(t.Context(), []Record{backfill}))
			require.NoError(t, s.Drain(t.Context()))
			fresh := s.Snapshot()
			read(before, 1007, 1006, .03)
			read(fresh, 1007, 1007, -3)
			require.NoError(t, s.Write(t.Context(), []Record{backfill}))
			require.ErrorIs(t, s.Write(t.Context(), []Record{testPoint(series, 1007, 15)}), ErrConflict)
			require.Equal(t, fresh.lsn, s.Snapshot().lsn)
			require.NoError(t, s.Close())
			require.Zero(t, b.snapshot()[cacheStage].used())
			reopened, err := Open(dir, cfg)
			require.NoError(t, err)
			defer reopened.Close()
			require.Zero(t, reopened.budget.recent.stats[cacheHeader].resident.Load())
			require.Equal(t, reopened.budget.directoryBytes(), reopened.budget.snapshot()[cacheStage].owned)
			read(reopened.Snapshot(), 1007, 1007, -3)
		})
	}
}

func cacheTestLedger(t *testing.T, limit int) *ledger {
	t.Helper()
	o, err := (StoreOptions{MemoryBytes: 256 << 20, QueryCacheBytes: limit}).resolve(hostLimits{memory: 8 << 30, files: 4096})
	require.NoError(t, err)
	return newLedger(o)
}

func TestQueryColumnCacheIntegrity(t *testing.T) {
	rows := diskHeaderRows(128)
	raw, err := encodeDiskColumns(nil, rows)
	require.NoError(t, err)
	require.NotZero(t, raw[12]&columnPacked)
	end := 20 + int(little.Uint32(raw[16:]))
	rest := raw[end+4:]
	value := -1
	for len(rest) > 0 {
		c, tail, e := readColumnDescriptor(rest, len(rows), len(rows))
		require.NoError(t, e)
		if c.scope == columnX && c.packed {
			value = len(raw) - len(tail) - 1
		}
		rest = tail
	}
	require.Positive(t, value)

	b := cacheTestLedger(t, 8<<20)
	read := func(raw []byte, q *Query, gen uint64, ok bool) (Record, error) {
		reader := columnCacheRead{q: q, b: b, page: columnBlockKey{store: 25, generation: gen, page: diskPageRef{count: uint16(len(rows))}}}
		result, e := readColumnSlice(raw, 7, 8, columnReader{q: q, cache: &reader})
		reader.finish(e == nil && ok)
		if e != nil {
			return Record{}, e
		}
		return result[0], nil
	}
	query := func() *Query { return NewQuery(View{}, nil, DefaultQueryLimits()) }
	// A failed admission cannot leave a half-built or borrowed entry.
	_, err = read(raw, query(), 1, true)
	require.NoError(t, err)
	_, err = read(raw, query(), 1, false)
	require.NoError(t, err)
	require.Equal(t, b.directoryBytes(), b.snapshot()[cacheStage].used())
	require.Positive(t, b.recent.stats[cacheHeader].blocks[blockCancelled].Load())
	second := query()
	_, err = read(raw, second, 1, true)
	require.NoError(t, err)
	warm := query()
	got, err := read(raw, warm, 1, true)
	require.NoError(t, err)
	require.True(t, recordsEqual(rows[7], got))
	require.Equal(t, second.left, warm.left)
	require.Equal(t, second.memoryLeft, warm.memoryLeft)
	require.Equal(t, second.columnStats, warm.columnStats)
	require.Positive(t, b.recent.stats[cacheValue].blocks[blockHit].Load())
	for _, gen := range []uint64{1, 2, 0} {
		for _, index := range []int{21, value} {
			bad := slices.Clone(raw)
			bad[index] ^= 1
			_, err = read(bad, query(), gen, true)
			require.ErrorIs(t, err, errColumnPage)
			if index == value {
				narrow := query()
				narrow.projection = &columnProjection{}
				_, err = read(bad, narrow, gen, true)
				require.NoError(t, err)
				require.Positive(t, narrow.columnStats.skipped)
			}
		}
		for _, limit := range []string{"bytes", "members", "live"} {
			q := query()
			switch limit {
			case "bytes":
				q.left.MaxBytes = 0
			case "members":
				q.left.MaxMembers = 0
			case "live":
				q.memoryLeft = DefaultQueryLimits().MaxBytes - warm.memoryLeft - 1
			}
			_, err = read(raw, q, gen, true)
			require.ErrorIs(t, err, ErrQueryLimit, limit)
		}
	}
	require.Zero(t, b.snapshot()[cacheStage].reserved)
	for j := range b.recent.stats {
		require.Zero(t, b.recent.stats[j].borrowed.Load())
		require.Zero(t, b.recent.stats[j].building.Load())
	}
}

func cacheTestKey(id int) columnBlockKey {
	return columnBlockKey{store: 1, generation: 1, page: diskPageRef{segment: uint64(id), count: 128}, ordinal: 1, flags: columnDecimal, size: 1024, stored: 135}
}

// Exercise the same reserve, fill, publish and release sequence as one
// successful decoded query, without involving the disk scheduler.
func touchColumn(b *ledger, key columnBlockKey, q *Query) bool {
	read := columnCacheRead{b: b, q: q}
	l := read.acquire(key)
	if l.slot != nil {
		l.release(b)
		return true
	}
	if l.fill != nil {
		read.copy(l.fill, make([]byte, key.size))
		read.finish(true)
	}
	return false
}

func TestQueryColumnCacheQuota(t *testing.T) {
	for _, fixed := range []bool{false, true} {
		b := cacheTestLedger(t, 1<<20)
		b.fixed = fixed
		firstGoal := b.goal(cacheStage)
		floor := b.floor[cacheStage]
		key := cacheTestKey(1)
		query := func() *Query { return NewQuery(View{}, nil, DefaultQueryLimits()) }
		require.False(t, touchColumn(b, key, query()))
		require.False(t, touchColumn(b, key, query()))
		read := columnCacheRead{b: b, q: query()}
		lease := read.acquire(key)
		require.NotNil(t, lease.slot)
		account := b.snapshot()[cacheStage]
		require.Equal(t, floor+int(key.size), account.owned)
		require.EqualValues(t, 1, b.recent.stats[cacheValue].borrowed.Load())

		tick := func() {
			b.mu.Lock()
			b.adjust(b.lastTick.Add(quotaPeriod), 0, false, false)
			b.mu.Unlock()
		}
		trim := func() {
			for range cacheSlots(b.accounts[cacheStage].limit)/64 + 1 {
				b.trimRecent()
			}
		}
		b.pressureWaiters++
		tick()
		trim()
		if fixed {
			require.Equal(t, firstGoal, b.goal(cacheStage))
		} else {
			require.Equal(t, floor, b.goal(cacheStage))
		}
		require.Equal(t, account.owned, b.snapshot()[cacheStage].owned)
		require.False(t, touchColumn(b, key, query()))
		require.Len(t, lease.slot.data, int(key.size))
		before := b.free()
		lease.release(b)
		require.Equal(t, before+int(key.size), b.free())
		require.Equal(t, floor, b.snapshot()[cacheStage].owned)
		require.Zero(t, b.recent.stats[cacheValue].borrowed.Load())
		b.pressureWaiters--
		trim()
		for range 4 {
			tick()
		}
		if !fixed {
			for i := range 2 {
				for range 40 {
					require.False(t, touchColumn(b, key, query()))
				}
				tick()
				if i == 0 {
					require.Equal(t, floor, b.goal(cacheStage))
				}
			}
			require.Greater(t, b.goal(cacheStage), floor)
			require.GreaterOrEqual(t, b.recent.stats[cacheValue].blocks[blockTarget].Load(), uint64(80))
		}
		require.False(t, touchColumn(b, key, query()))
		require.True(t, touchColumn(b, key, query()))
		t.Logf("fixed=%t initial=%d floor=%d released=%d restored_target=%d retained=%d", fixed, firstGoal, floor, key.size, b.goal(cacheStage), b.snapshot()[cacheStage].owned)
	}
}

func TestQueryColumnCacheAdmissionAndTurnover(t *testing.T) {
	b := cacheTestLedger(t, 256<<10)
	query := func() *Query { return NewQuery(View{}, nil, DefaultQueryLimits()) }
	stats := &b.recent.stats[cacheValue]
	oversized := cacheTestKey(1)
	oversized.size = uint32(b.recent.cache.maxItem) + 1
	for range 3 {
		require.False(t, touchColumn(b, oversized, query()))
	}
	require.EqualValues(t, 3, stats.blocks[blockTooLarge].Load())
	for i := range 1024 {
		require.False(t, touchColumn(b, cacheTestKey(i), query()))
	}
	require.Zero(t, stats.resident.Load())
	q := query()
	for i := range 128 {
		for range 4 {
			touchColumn(b, cacheTestKey(i+2048), q)
		}
	}
	require.Equal(t, cacheMaxFills, q.cacheItems)
	require.Positive(t, stats.blocks[blockQueryLimit].Load())
	full := query()
	full.cacheBytes = cacheMaxFillBytes - 1023
	for range 2 {
		touchColumn(b, cacheTestKey(2047), full)
	}
	require.Zero(t, full.cacheItems)

	for i := range 256 {
		key := cacheTestKey(i + 4096)
		for range 6 {
			touchColumn(b, key, query())
		}
	}
	require.Positive(t, stats.blocks[blockEvict].Load())
	require.LessOrEqual(t, stats.peak.Load(), int64(cacheSlots(256<<10)))
	require.LessOrEqual(t, b.snapshot()[cacheStage].peak, 256<<10)
	// Distinct keys with one descriptor difference cannot share a hit.
	key := cacheTestKey(12345)
	for range 512 {
		touchColumn(b, key, query())
	}
	require.True(t, touchColumn(b, key, query()))
	for _, change := range []func(*columnBlockKey){
		func(k *columnBlockKey) { k.store++ },
		func(k *columnBlockKey) { k.generation++ },
		func(k *columnBlockKey) { k.page.checksum++ },
		func(k *columnBlockKey) { k.flags = columnPacked },
		func(k *columnBlockKey) { k.descriptor++ },
		func(k *columnBlockKey) { k.descriptorCRC++ },
		func(k *columnBlockKey) { k.ordinal++ },
		func(k *columnBlockKey) { k.checksum++ },
	} {
		changed := key
		change(&changed)
		require.False(t, touchColumn(b, changed, query()))
	}
}

func TestQueryColumnCacheConcurrentMissAndEviction(t *testing.T) {
	b := cacheTestLedger(t, 1<<20)
	key := cacheTestKey(101)
	query := func() *Query { return NewQuery(View{}, nil, DefaultQueryLimits()) }
	stats := &b.recent.stats[cacheValue]
	touchColumn(b, key, query())
	read := columnCacheRead{b: b, q: query()}
	l := read.acquire(key)
	require.NotNil(t, l.fill)
	read.copy(l.fill, make([]byte, key.size))
	require.Equal(t, int(key.size), b.snapshot()[cacheStage].reserved)
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() { touchColumn(b, key, query()) })
	}
	wg.Wait()
	require.EqualValues(t, 1, stats.building.Load())
	require.Zero(t, stats.blocks[blockFill].Load())
	b.mu.Lock()
	b.reclaimRecent(b.limit)
	b.mu.Unlock()
	read.finish(true)
	require.Zero(t, stats.blocks[blockFill].Load())
	require.Zero(t, b.snapshot()[cacheStage].reserved)
	b.trimRecent()
	for i := range 12 {
		wg.Go(func() {
			for j := range 1024 {
				touchColumn(b, cacheTestKey(1+(i*j)%32), query())
			}
		})
	}
	for range 256 {
		b.mu.Lock()
		b.reclaimRecent(b.limit)
		b.mu.Unlock()
		b.trimRecent()
	}
	wg.Wait()
	b.mu.Lock()
	b.reclaimRecent(b.limit)
	b.mu.Unlock()
	for range 10 {
		b.trimRecent()
	}
	require.Zero(t, stats.borrowed.Load())
	require.Zero(t, stats.building.Load())
	require.Zero(t, stats.resident.Load())
	require.Equal(t, b.directoryBytes(), b.snapshot()[cacheStage].used())
}

func BenchmarkQueryColumnCache(b *testing.B) {
	for _, enabled := range []bool{false, true} {
		name := "disabled"
		if enabled {
			name = "adaptive"
		}
		b.Run(name, func(b *testing.B) {
			o := DefaultStoreOptions()
			o.Durability = "memory"
			o.MemoryBytes = 256 << 20
			if enabled {
				o.QueryCacheBytes = 8 << 20
			}
			s, err := Open(b.TempDir(), o)
			require.NoError(b, err)
			defer s.Close()
			rows := make([]Record, 256)
			for i := range rows {
				rows[i] = testPoint("track", 1000+2*int64(i), float64(i)/100)
			}
			require.NoError(b, s.Write(b.Context(), rows))
			require.NoError(b, s.Drain(b.Context()))
			view := s.Snapshot()
			b.ReportAllocs()
			i := 0
			for b.Loop() {
				i = (i + 1) % 128
				at := rows[i].Time
				it := ObservationIterator{ctx: b.Context(), query: NewQuery(view, nil, DefaultQueryLimits()), atMS: at, maxAgeMS: 10}
				r, err := it.loadCandidate(observationCandidate{name: "track"}, MetricSchema{})
				if err != nil || r.Time != at || r.native.point.x != rows[i].native.point.x {
					b.Fatalf("time=%d got=%d error=%v", at, r.Time, err)
				}
			}
			b.ReportMetric(float64(s.budget.recent.stats[cacheHeader].blocks[blockSnappy].Load())/float64(b.N), "snappy_header/op")
			b.ReportMetric(float64(s.budget.recent.stats[cacheValue].blocks[blockDelta].Load())/float64(b.N), "delta_value/op")
		})
	}
}

func TestQueryColumnCacheDuringFlush(t *testing.T) {
	o := testOptions("memory")
	o.QueryCacheBytes = 256 << 10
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
					it := ObservationIterator{ctx: ctx, query: NewQuery(v, nil, DefaultQueryLimits()), atMS: at, maxAgeMS: 10}
					r, err := it.loadCandidate(observationCandidate{name: "hot"}, MetricSchema{})
					if err != nil || !recordsEqual(r, testPoint("hot", at, float64(at))) {
						t.Errorf("expected timestamp %d, got %d, error %v", at, r.Time, err)
					}
					it.Close()
				}
			})
			require.NoError(t, s.Drain(ctx))
		}
	}
	wg.Wait()
	b := s.budget
	require.Zero(t, b.recent.stats[cacheHeader].borrowed.Load())
	require.Zero(t, b.recent.stats[cacheHeader].building.Load())
	a := b.snapshot()[cacheStage]
	require.LessOrEqual(t, a.peak, o.QueryCacheBytes)
	got, err := s.Snapshot().Range(ctx, "hot", 1, batches*8)
	require.NoError(t, err)
	require.Len(t, got, batches*8)
	for i := range got {
		require.True(t, recordsEqual(got[i], testPoint("hot", int64(i+1), float64(i+1))))
	}
}

func TestQueryColumnCacheMultiPointBypass(t *testing.T) {
	for _, tc := range []struct {
		label         string
		cache, reader int
	}{
		{"disabled", 0, 1 << 20}, {"small", 256 << 10, 1 << 20}, {"pinned limit", 1 << 20, 64 << 10},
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
			for range 3 {
				it := ObservationIterator{ctx: t.Context(), query: NewQuery(s.Snapshot(), nil, DefaultQueryLimits()), atMS: 12, maxAgeMS: 0}
				r, err := it.loadCandidate(observationCandidate{name: "scan"}, MetricSchema{})
				require.NoError(t, err)
				require.True(t, recordsEqual(row, r))
				it.Close()
			}
			require.Zero(t, s.budget.recent.stats[cacheHeader].blocks[blockRequest].Load())
			require.Zero(t, s.budget.recent.stats[cacheValue].blocks[blockRequest].Load())
			got, err := s.Snapshot().Range(t.Context(), "scan", 12, 12)
			require.NoError(t, err)
			require.Len(t, got, 1)
			require.True(t, recordsEqual(row, got[0]))
			require.Zero(t, s.budget.snapshot()[retiredStage].used())
		})
	}
}

// A full-size directory sees independent accesses to a small set of pages.
// Keep the uncompressed data and the projection identical across policies.
func BenchmarkQueryColumnHotSet(b *testing.B) {
	rows := diskHeaderRows(maxDiskPageRows)
	raw, err := encodeDiskColumns(nil, rows)
	require.NoError(b, err)
	for _, limit := range []int{0, 256 << 20} {
		name := "disabled"
		if limit > 0 {
			name = "adaptive"
		}
		b.Run(name, func(b *testing.B) {
			o, err := (StoreOptions{MemoryBytes: 1 << 30, QueryCacheBytes: limit}).resolve(hostLimits{memory: 8 << 30, files: 4096})
			require.NoError(b, err)
			budget := newLedger(o)
			var i int
			b.ReportAllocs()
			for b.Loop() {
				i++
				idx := (i >> 6) % len(rows)
				key := columnBlockKey{store: 25, generation: 1, page: diskPageRef{segment: uint64(i%64 + 1), count: uint16(len(rows))}}
				q := NewQuery(View{}, nil, DefaultQueryLimits())
				read := columnCacheRead{b: budget, q: q, page: key}
				out, e := readColumnSlice(raw, idx, idx+1, columnReader{q: q, cache: &read})
				if read.n > 0 {
					read.finish(e == nil)
				}
				if e != nil || out[0].native.point.x != rows[idx].native.point.x || out[0].Time != rows[idx].Time {
					b.Fatalf("row %d: %v", idx, e)
				}
			}
		})
	}
}

func TestQueryColumnCacheSetAging(t *testing.T) {
	b := cacheTestLedger(t, 1<<20)
	s := &b.recent.cache.shards[0]
	first := s.group(0)
	other := s.group(cacheWays)
	for i := range first {
		first[i].heat, first[i].history = 255, 2
		other[i].heat, other[i].history = 3, 1
	}
	// The staggered set has crossed its boundary; the first is still hot.
	s.tick = 4095
	s.group(0)
	s.group(cacheWays)
	for i := range first {
		require.EqualValues(t, 255, first[i].heat)
		require.EqualValues(t, 2, first[i].history)
		require.EqualValues(t, 1, other[i].heat)
		require.Zero(t, other[i].history)
	}
	s.tick++
	s.group(0)
	s.group(0)
	for i := range first {
		require.EqualValues(t, 127, first[i].heat)
		require.EqualValues(t, 1, first[i].history)
	}
	s.tick += 4096 * 10
	s.group(0)
	s.group(cacheWays)
	for i := range first {
		require.Zero(t, first[i].heat)
		require.Zero(t, first[i].history)
		require.Zero(t, other[i].heat)
	}
}

func TestQueryColumnCacheScalar(t *testing.T) {
	b := cacheTestLedger(t, 1<<20)
	key := cacheTestKey(11)
	query := func() *Query { return NewQuery(View{}, nil, DefaultQueryLimits()) }
	require.False(t, touchColumn(b, key, query()))
	read := columnCacheRead{b: b, q: query()}
	fill := read.acquire(key).fill
	require.NotNil(t, fill)
	data := make([]byte, key.size)
	const value = uint64(0x8000000000000000)
	little.PutUint64(data[len(data)-8:], value)
	read.copy(fill, data)
	read.finish(true)
	next := columnCacheRead{b: b, q: query()}
	scalar := next.lookup(key, len(data)/8-1)
	require.True(t, scalar.scalar)
	require.Nil(t, scalar.slot)
	require.Zero(t, b.recent.stats[cacheValue].borrowed.Load())
	b.mu.Lock()
	b.reclaimRecent(b.limit)
	b.mu.Unlock()
	for range cacheSlots(b.accounts[cacheStage].limit)/64 + 1 {
		b.trimRecent()
	}
	require.Equal(t, b.directoryBytes(), b.snapshot()[cacheStage].owned)
	require.Equal(t, value, scalar.number)
}
