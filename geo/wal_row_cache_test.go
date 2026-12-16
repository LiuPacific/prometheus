// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestWALDescriptorCapacity(t *testing.T) {
	const first = 101
	for _, def := range []int{0, 1, 31, 32} {
		for _, capacity := range []int{32, 33, 63, 64, 65, 8192} {
			g := newCommitGroup(2 << 20)
			g.fresh = make([]Record, 32, capacity)
			for i := range g.fresh {
				id := uint64(1)
				if i < def {
					id = first + uint64(i)
				}
				g.fresh[i] = testPoint("series", int64(i), float64(i))
				g.fresh[i].SeriesID = id
			}
			ptr := &g.fresh[0]
			rows, unused, moved := g.takeWALRows(first)
			require.Equal(t, capacity*recordBytes+def*(walFreshBytes-recordBytes) <= 32*walFreshBytes, moved)
			require.Equal(t, 32*walFreshBytes, cap(rows)*recordBytes+def*(walFreshBytes-recordBytes)+unused)
			require.Equal(t, moved, ptr == &rows[0])
			g.reset()
			// Resetting the coordinator must never clear a writer's group.
			for i, r := range rows {
				require.Equal(t, "series", r.Series)
				require.Equal(t, float64(i), r.native.point.x)
			}
			cache := walRowCache{limit: cap(rows) * recordBytes}
			cache.put(rows)
			cache.put(make([]Record, 1))
			require.Equal(t, cache.limit, cache.bytes)
			again := cache.prepare(nil, cap(rows))
			require.Same(t, &rows[0], &again[:cap(again)][0])
			for _, r := range again[:cap(again)] {
				require.Equal(t, Record{}, r)
			}
			require.Zero(t, cache.bytes)
			require.Zero(t, cache.count)
		}
	}
}

func TestWALDescriptorClasses(t *testing.T) {
	c := walRowCache{limit: 2048 * recordBytes}
	for _, n := range []int{512, 64, 256, 128} {
		c.put(make([]Record, n))
	}
	for _, n := range []int{129, 63, 400, 2, 16, 2000, 2001, 257, 65536, 2, 0} {
		rows := c.prepare(nil, n)
		require.Empty(t, rows)
		require.GreaterOrEqual(t, cap(rows), n)
		require.LessOrEqual(t, cap(rows), 2*n)
		if n == 129 {
			require.Equal(t, 256, cap(rows))
		}
		for _, r := range rows[:cap(rows)] {
			if r != (Record{}) {
				t.Fatal("stale WAL value")
			}
		}
		for i := range n {
			rows = append(rows, Record{Series: "input", Time: int64(i)})
		}
		c.put(rows)
		require.LessOrEqual(t, c.bytes, c.limit)
		var total int
		for _, v := range c.free {
			total += cap(v) * recordBytes
		}
		require.Equal(t, total, c.bytes)
	}
}

func TestWALDescriptorReservation(t *testing.T) {
	o := StoreOptions{MemoryBytes: 1 << 30, MetadataBytes: 256 << 20, Durability: "wal"}
	base := o.controlBytes()
	o.ParallelParts = true
	require.Equal(t, 4<<20, o.walRowExtra())
	require.Equal(t, base+o.walRowExtra(), o.controlBytes())
	o.MetadataBytes = 127 << 20
	require.Equal(t, 1<<20, o.walRowExtra())
	o.Durability = "memory"
	require.Zero(t, o.walRowExtra())
	o.Durability = "wal"
	o.MemoryBytes--
	require.Zero(t, o.walRowExtra())
}
