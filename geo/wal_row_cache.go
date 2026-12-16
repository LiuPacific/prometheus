// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import "math/bits"

// The coordinator alone borrows cleared, exact-type slices. Together with
// the active candidate they retain at most the precharged row portion
// of the coordinator cache plus the dedicated WAL allowance in J. Live
// groups pay I for their entire capacity until both consumers finish.
type walRowCache struct {
	free                [16][]Record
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

// Match an empty candidate to a whole block before staging. An arbitrary
// larger block will often exceed the transfer allowance, forcing the
// writer to copy the entire prefix. Never grow an undersized idle block.
func (c *walRowCache) prepare(rows []Record, need int) []Record {
	if need == 0 || cap(rows) >= need && cap(rows)-need <= need {
		return rows
	}
	c.put(rows)
	best := -1
	for i, block := range c.free[:c.count] {
		if n := cap(block); n >= need && n-need <= need && (best < 0 || n < cap(c.free[best])) {
			best = i
		}
	}
	if best >= 0 {
		return c.remove(best)
	}
	// Uniform classes serve adjacent batch sizes. When the traffic
	// changes, let a miss displace old blocks, within the original J
	// reservation. Exceptional sizes never displace the working set.
	if need > c.limit/recordBytes {
		return make([]Record, 0, need)
	}
	size := min(1<<bits.Len(uint(need-1)), c.limit/recordBytes)
	for c.count == len(c.free) || size*recordBytes > c.limit-c.bytes {
		c.remove(0)
	}
	return make([]Record, 0, size)
}

func (c *walRowCache) remove(i int) []Record {
	rows := c.free[i]
	c.count--
	c.free[i] = c.free[c.count]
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
