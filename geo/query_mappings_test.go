// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bytes"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

func TestQueryMappingRetirement(t *testing.T) {
	cache := queryMappings{entries: make([]queryMapping, 2), limit: 1000}
	dir := t.TempDir()
	a, b := filepath.Join(dir, "a"), filepath.Join(dir, "b")
	require.NoError(t, os.WriteFile(a, bytes.Repeat([]byte{1}, 700), 0o600))
	require.NoError(t, os.WriteFile(b, bytes.Repeat([]byte{2}, 500), 0o600))
	first, err := cache.open(a)
	require.NoError(t, err)
	second, err := cache.open(a)
	require.NoError(t, err)
	require.Same(t, first, second)
	require.Equal(t, 700, cache.size)
	bypass, err := cache.open(b)
	require.NoError(t, err)
	require.Equal(t, 700, cache.size)
	require.NoError(t, cache.release(bypass))
	_, err = bypass.File().Stat()
	require.ErrorIs(t, err, os.ErrClosed)
	require.NoError(t, cache.retire(dir))
	require.Equal(t, byte(1), first.Bytes()[699])
	require.NoError(t, cache.release(first))
	require.Equal(t, byte(1), second.Bytes()[699])
	require.NoError(t, cache.release(second))
	require.Zero(t, cache.size)
	_, err = first.File().Stat()
	require.ErrorIs(t, err, os.ErrClosed)

	// Only idle mappings may be evicted. Closing drops the last idle one.
	first, err = cache.open(a)
	require.NoError(t, err)
	require.NoError(t, cache.release(first))
	second, err = cache.open(b)
	require.NoError(t, err)
	require.Equal(t, 500, cache.size)
	_, err = first.File().Stat()
	require.ErrorIs(t, err, os.ErrClosed)
	require.NoError(t, cache.release(second))
	require.NoError(t, cache.retire(""))
	require.Zero(t, cache.size)
	require.Zero(t, cache.heads)
	_, err = second.File().Stat()
	require.ErrorIs(t, err, os.ErrClosed)
}

func TestQueryMappingsBoundedUnderReaders(t *testing.T) {
	dir := t.TempDir()
	cache := queryMappings{entries: make([]queryMapping, 4), limit: 2048}
	names := make([]string, 9)
	for i := range names {
		names[i] = filepath.Join(dir, columnFile(uint64(i+1)))
		require.NoError(t, os.WriteFile(names[i], bytes.Repeat([]byte{byte(i)}, 512), 0o600))
	}
	var g sync.WaitGroup
	for worker := range 12 {
		g.Go(func() {
			for j := range 75 {
				i := (worker + j) % len(names)
				m, e := cache.open(names[i])
				if e != nil {
					t.Error(e)
					return
				}
				if m.Bytes()[511] != byte(i) {
					t.Error("wrong mapped file")
				}
				cache.mu.Lock()
				if cache.size > cache.limit {
					t.Error("mapping byte limit exceeded")
				}
				cache.mu.Unlock()
				if worker == 0 && j%10 == 0 {
					if err := cache.retire(dir); err != nil {
						t.Error(err)
					}
				}
				if e := cache.release(m); e != nil {
					t.Error(e)
					return
				}
			}
		})
	}
	g.Wait()
	require.NoError(t, cache.retire(""))
	require.Zero(t, cache.size)
	require.Zero(t, cache.heads)
}

func TestQueryMappingsReadPath(t *testing.T) {
	o := testOptions("memory")
	o.Registerer = prometheus.NewRegistry()
	s, err := Open(t.TempDir(), o)
	require.NoError(t, err)
	defer s.Close()
	rows := diskHeaderRows(128)
	for i := range rows {
		rows[i].Series = "a"
		rows[i].SeriesID = 1
	}
	require.NoError(t, s.Write(t.Context(), rows))
	require.NoError(t, s.Drain(t.Context()))
	for range 2 {
		got, err := s.Snapshot().Range(t.Context(), "a", -5, 122)
		require.NoError(t, err)
		checkRecords(t, rows, got)
	}
	m := s.metrics
	if s.opts.mappingSlots > 0 {
		require.Positive(t, testutil.ToFloat64(m.mappingMisses))
		if s.opts.mappingSlots >= 2 {
			require.Positive(t, testutil.ToFloat64(m.mappingHits))
		}
		require.Positive(t, testutil.ToFloat64(m.mappedBytes))
		require.LessOrEqual(t, testutil.ToFloat64(m.mappedBytes), float64(o.MemoryBytes))
	}
	require.NoError(t, s.Close())
	require.Zero(t, testutil.ToFloat64(m.mappedBytes))
}

func TestQueryMappingControlLimits(t *testing.T) {
	raw := DefaultStoreOptions()
	raw.MemoryBytes = 256 << 20
	low, err := raw.resolve(hostLimits{memory: 4 << 30, files: 32})
	require.NoError(t, err)
	require.Zero(t, low.mappingSlots)
	many, err := raw.resolve(hostLimits{memory: 4 << 30, files: 1 << 20})
	require.NoError(t, err)
	require.Equal(t, maxMappingSlots, many.mappingSlots)
	require.Equal(t, maxMappingSlots*mappingControlBytes, many.controlBytes()-low.controlBytes())
	limited, err := raw.resolve(hostLimits{memory: 4 << 30, files: 500})
	require.NoError(t, err)
	require.Equal(t, 3, limited.mappingSlots)
	raw.MetadataBytes = 8 << 20
	few, err := raw.resolve(hostLimits{memory: 4 << 30, files: 1 << 20})
	require.NoError(t, err)
	require.Equal(t, 32, few.mappingSlots)
}

// Reusing the same name after retirement cannot make a new reader borrow
// the old inode. Both leases may be live until their own readers release.
func TestQueryMappingPathReuse(t *testing.T) {
	cache := queryMappings{entries: make([]queryMapping, 3), limit: 1024}
	defer cache.retire("")
	dir := t.TempDir()
	path, next := filepath.Join(dir, "data"), filepath.Join(dir, "replacement")
	require.NoError(t, os.WriteFile(path, []byte{1}, 0o600))
	first, g1, err := cache.openGeneration(path)
	require.NoError(t, err)
	require.NoError(t, cache.retire(path))
	require.NoError(t, os.WriteFile(next, []byte{2}, 0o600))
	require.NoError(t, os.Rename(next, path))
	second, g2, err := cache.openGeneration(path)
	require.NoError(t, err)
	require.NotSame(t, first, second)
	require.NotZero(t, g1)
	require.NotZero(t, g2)
	require.NotEqual(t, g1, g2)
	require.False(t, cache.current(first, g1))
	require.True(t, cache.current(second, g2))
	require.Equal(t, byte(1), first.Bytes()[0])
	require.Equal(t, byte(2), second.Bytes()[0])
	require.NoError(t, cache.release(first))
	require.Equal(t, 1, cache.size)
	again, g3, err := cache.openGeneration(path)
	require.NoError(t, err)
	require.Same(t, second, again)
	require.Equal(t, g2, g3)
	require.NoError(t, cache.retire(dir))
	require.NoError(t, cache.release(again))
	require.Equal(t, 1, cache.size)
	require.NoError(t, cache.release(second))
	require.Zero(t, cache.size)
}

func BenchmarkQueryMappingHit(b *testing.B) {
	for _, n := range []int{1, 64, 256} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			if detectLimits().files < n+2 {
				b.Skip("not enough descriptors")
			}
			cache := queryMappings{entries: make([]queryMapping, n), limit: 1024}
			defer cache.retire("")
			dir := b.TempDir()
			paths := make([]string, n)
			for i := range n {
				paths[i] = filepath.Join(dir, columnFile(uint64(i+1)))
				require.NoError(b, os.WriteFile(paths[i], []byte{1}, 0o600))
				m, err := cache.open(paths[i])
				require.NoError(b, err)
				require.NoError(b, cache.release(m))
			}
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				for pb.Next() {
					m, err := cache.open(paths[i])
					if err != nil {
						b.Error(err)
						return
					}
					if err = cache.release(m); err != nil {
						b.Error(err)
						return
					}
					i = (i + 37) % n
				}
			})
		})
	}
}

func TestQueryMappingGenerationBoundaries(t *testing.T) {
	dir := t.TempDir()
	path, link := filepath.Join(dir, "original"), filepath.Join(dir, "merged")
	require.NoError(t, os.WriteFile(path, []byte("immutable"), 0o600))
	require.NoError(t, os.Link(path, link))
	cache := queryMappings{entries: make([]queryMapping, 1), limit: 1024}
	defer cache.retire("")
	first, g1, err := cache.openGeneration(path)
	require.NoError(t, err)
	require.NotZero(t, g1)
	private, gen, err := cache.openGeneration(link)
	require.NoError(t, err)
	require.Zero(t, gen)
	require.NoError(t, cache.release(private))
	require.NoError(t, cache.release(first))
	second, g2, err := cache.openGeneration(link)
	require.NoError(t, err)
	require.NotEqual(t, g1, g2)
	require.True(t, cache.current(second, g2))
	require.NoError(t, cache.release(second))
	remap, g3, err := cache.openGeneration(path)
	require.NoError(t, err)
	require.NotEqual(t, g1, g3)
	require.NoError(t, cache.release(remap))
	cache.generation = ^uint64(0)
	bypass, gen, err := cache.openGeneration(link)
	require.NoError(t, err)
	require.Zero(t, gen)
	require.False(t, cache.current(bypass, gen))
	require.NoError(t, cache.release(bypass))
}

func TestQueryTableHintLifecycle(t *testing.T) {
	cache := &queryMappings{entries: make([]queryMapping, 3), limit: 4096}
	m := chunkCatalog{StoreID: 1, Generation: 2, Count: 1, readCache: cache, dir: t.TempDir()}
	write := func(path string, value byte) {
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		buf := bytes.Repeat([]byte{value}, catalogRowBytes*int(catalogOrders))
		require.NoError(t, os.WriteFile(path+".tmp", buf, 0o600))
		require.NoError(t, os.Rename(path+".tmp", path))
	}
	check := func(c chunkCatalog, want byte) {
		t.Helper()
		r, err := c.openIndex()
		require.NoError(t, err)
		require.Equal(t, want, r.mapped.Bytes()[0])
		require.NoError(t, r.close())
	}
	write(m.table(), 1)
	reader, err := m.openIndex()
	require.NoError(t, err)
	check(m, 1)
	require.NoError(t, cache.retire(m.table()))
	write(m.table(), 2)
	check(m, 2)
	require.Equal(t, byte(1), reader.mapped.Bytes()[0])
	require.NoError(t, reader.close())
	for _, change := range []func(*chunkCatalog){
		func(other *chunkCatalog) { other.Generation++ },
		func(other *chunkCatalog) { other.StoreID++ },
		func(other *chunkCatalog) { other.dir = t.TempDir() },
		func(other *chunkCatalog) { other.path = filepath.Join(other.dir, "pending") },
	} {
		other := m
		change(&other)
		write(other.table(), 3)
		check(other, 3)
		check(m, 2)
	}
	require.NoError(t, cache.retire(""))
	require.Zero(t, cache.size)
}
