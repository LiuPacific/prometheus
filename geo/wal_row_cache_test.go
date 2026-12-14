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
			again := cache.take()
			require.Same(t, &rows[0], &again[:cap(again)][0])
			for _, r := range again[:cap(again)] {
				require.Equal(t, Record{}, r)
			}
			require.Zero(t, cache.bytes)
			require.Nil(t, cache.take())
		}
	}
}
