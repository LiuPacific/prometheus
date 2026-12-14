// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

// The coordinator alone borrows cleared, exact-type slices. Together with
// the active candidate they may retain at most the existing row portion
// (half) of the precharged coordinator cache. Live groups pay I for their
// entire capacity until the writer and ordered publisher have both finished.
type walRowCache struct {
	free                [4][]Record
	count, bytes, limit int
}

func (c *walRowCache) put(rows []Record) {
	size := cap(rows) * recordBytes
	if size == 0 || c.count == len(c.free) || size > c.limit-c.bytes {
		return
	}
	clear(rows)
	c.free[c.count] = rows[:0]
	c.count++
	c.bytes += size
}

func (c *walRowCache) take() []Record {
	if c.count == 0 {
		return nil
	}
	c.count--
	rows := c.free[c.count]
	c.free[c.count] = nil
	c.bytes -= cap(rows) * recordBytes
	return rows
}

// Existing series do not need the per-definition allowance. Transfer the
// backing array if that allowance covers all unused slots. A tiny prefix
// split off a large batch must never keep the large allocation in flight.
func (g *commitGroup) takeWALRows(first uint64) (rows []Record, unused int, moved bool) {
	for i, r := range g.fresh {
		if r.SeriesID != first+uint64(i) {
			unused += walFreshBytes - recordBytes
		}
	}
	extra := (cap(g.fresh) - len(g.fresh)) * recordBytes
	if extra <= unused {
		rows, g.fresh = g.fresh, nil
		return rows, unused - extra, true
	}
	rows = make([]Record, len(g.fresh))
	copy(rows, g.fresh)
	return rows, unused, false
}
