// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import "unsafe"

// Each bucket contains item arrays of exactly one input page length.
// Geometry never enters this cache. Only a page's final completion can
// return the array, even if it was split between several WAL groups.
type queueCache struct {
	slots [memoryPointPageRows + 1]*queueBlock
	bytes int
}

func idleBlockBytes(n int) int { return blockBytes + n*int(unsafe.Sizeof(item{})) }

// The caller holds the store and ledger locks. The store lock prevents
// reuse until complete has removed every reference to inputs and requests.
// Ledger-only eviction can discard the lists without touching any item.
func (b *ledger) cacheBlock(block *queueBlock) {
	n := len(block.items)
	if n == 0 || n == 1 && !reusableScan(block.items[0].record) || n > memoryPointPageRows || block.share.payer != noStage {
		return
	}
	charge := idleBlockBytes(n)
	a := b.accounts[queueStage]
	if charge+b.blocks.bytes > b.goal(queueStage)/16 || charge > b.goal(queueStage)-a.used() || charge > b.free() {
		return
	}
	b.private(queueStage, charge)
	block.next = b.blocks.slots[n]
	b.blocks.slots[n] = block
	b.blocks.bytes += charge
}

// The current fragment already owns the full queue reservation. Transfer
// matching idle arrays in this same transaction. The linked list keeps
// admission allocation-free even for requests that span many pages.
func (b *ledger) reuseBlocks(rows []Record) *queueBlock {
	if b.blocks.bytes == 0 {
		return nil
	}
	var first *queueBlock
	next := &first
	for len(rows) > 0 {
		page := rows[0].pointStorage()
		n := 1
		if page != nil {
			n = len(page.x)
		} else if !reusableScan(rows[0]) {
			rows = rows[1:]
			continue
		}
		if n > 0 && n <= memoryPointPageRows {
			if blk := b.blocks.slots[n]; blk != nil {
				b.blocks.slots[n] = blk.next
				blk.next = nil
				*next = blk
				next = &blk.next
				charge := idleBlockBytes(n)
				b.blocks.bytes -= charge
				b.private(queueStage, -charge)
			}
		}
		rows = rows[n:]
	}
	return first
}

func reusableScan(r Record) bool {
	return r.native != nil && r.native.scan && r.native.columns != nil && r.native.columns.sizeClass != 0
}

func (b *ledger) dropBlocks() {
	if b.blocks.bytes == 0 {
		return
	}
	b.private(queueStage, -b.blocks.bytes)
	b.blocks = queueCache{}
	b.commit(queueStage)
}
