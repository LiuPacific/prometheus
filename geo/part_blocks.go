// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"math/bits"
	"unsafe"
)

// A retired L0 can donate its two fixed-capacity index arrays. Readers copy
// the row under indexMu and pin the geometry page separately. Once the
// coordinator has removed the index under the write lock, no iterator
// needs either array. Never recycle the page directory with the index.
type partIndexBlock struct {
	rows  []memoryPartRow
	byLSN []int
	next  *partIndexBlock
}

type partIndexCache struct {
	free            [257]*partIndexBlock
	bytes           int
	window          uint64
	requests, reuse uint64
}

func partBlockSize(n int) int {
	return int(unsafe.Sizeof(partIndexBlock{})) + n*memoryRowBytes
}

// Eight classes per doubling keep the largest unused suffix below 1/8
// of the row count. Tiny and uncached indexes stay exact. Both admission
// and the reader-visible index pay for every slot, including the suffix.
func partIndexCapacity(rows int) int {
	if rows <= 64 || rows > 8192 {
		return rows
	}
	mask := 1<<(bits.Len(uint(rows-1))-4) - 1
	return (rows + mask) &^ mask
}

// The ledger lock protects all lists. Idle storage remains in P, below
// both the local target and the global progress reserves. Bound collisions
// even if many unusual row counts hash to the same list.
func (b *ledger) saveIndex(p *memoryPart) {
	c := &b.indexes
	n := cap(p.rows)
	if n < 2 || n > 8192 || n != cap(p.byLSN) {
		return
	}
	goal, size := b.goal(partStage), partBlockSize(n)
	if goal < 4<<20 || c.bytes+size > min(16<<20, goal/8) || size > goal-b.accounts[partStage].used() || size > b.free() {
		return
	}
	slot := &c.free[n%len(c.free)]
	for v, left := *slot, 8; v != nil; v, left = v.next, left-1 {
		if left <= 1 {
			return
		}
	}
	clear(p.rows[:n])
	*slot = &partIndexBlock{rows: p.rows[:n], byLSN: p.byLSN[:n], next: *slot}
	c.bytes += size
	c.window = b.window
	b.private(partStage, size)
}

// A new job already reserves the entire index. Transfer only arrays of
// exactly the planned class and remove their idle charge atomically.
func (b *ledger) takeIndex(p *memoryPart, rows int) {
	n := partIndexCapacity(rows)
	c := &b.indexes
	c.requests++
	link := &c.free[n%len(c.free)]
	for *link != nil {
		v := *link
		if len(v.rows) == n {
			*link = v.next
			p.rows, p.byLSN = v.rows[:rows], v.byLSN[:rows]
			size := partBlockSize(n)
			c.bytes -= size
			c.reuse++
			b.private(partStage, -size)
			return
		}
		link = &v.next
	}
}

func (b *ledger) dropIndexes() {
	c := &b.indexes
	if c.bytes != 0 {
		b.private(partStage, -c.bytes)
		clear(c.free[:])
		c.bytes = 0
		b.commit(partStage)
	}
}
