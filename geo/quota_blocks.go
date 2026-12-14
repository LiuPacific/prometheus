// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

// A quota block grants capacity for whole pages, index entries or other
// existing allocations. The bytes charged for each allocation still come
// from the actual owner. The WAL encoder manages its own physical pool.
//
// Base is the immutable tail of the online allocation, after accounting for
// recovered metadata. A non-aligned minimum or cap must never be rounded
// across its boundary. All mutable fields below are counts, not bytes.
type quotaBlocks struct {
	size, base                       int
	minimum, initial, maximum, count int
}

// The controller only requests blocks for positive shortages.
func (q quotaBlocks) cover(bytes int) int {
	return (bytes + q.size - 1) / q.size
}

// Rescaling the initial goals can leave less than one block between
// the largest attainable allocation and the second complete flush slot.
// Align down at startup and again after replay, preserving every floor
// and existing reservation. Only the immutable tail changes here.
func alignFlushGoal(goal, low, next int) int {
	if goal >= next {
		return goal
	}
	blocks := (next - goal + quotaBlockBytes - 1) / quotaBlockBytes
	if aligned := next - blocks*quotaBlockBytes; aligned >= low {
		return aligned
	}
	return goal
}

func (b *ledger) initQuotaBlocks() {
	for s := stage(1); s < recoveryStage; s++ {
		limit := b.accounts[s].limit
		if s == bufferStage || limit == 0 {
			continue
		}
		size := quotaBlockBytes
		if s == cacheStage && limit < 8<<20 {
			// A small cache directory is allocated in groups of 64
			// slots. Use their 2 KiB alignment for small cache pools.
			size = 2 << 10
		}
		goal := b.goals[s]
		q := quotaBlocks{size: size, base: goal % size, initial: goal / size}
		q.minimum = q.cover(max(0, b.floor[s]-q.base))
		q.maximum = (limit - q.base) / size
		q.count = q.initial
		b.samples[s].blocks = q
	}
}

func (b *ledger) blockSize(s stage) int  { return b.samples[s].blocks.size }
func (b *ledger) blockBase(s stage) int  { return b.samples[s].blocks.base }
func (b *ledger) blockCount(s stage) int { return b.samples[s].blocks.count }

func (a *quotaSample) pendingBytes() int { return a.pendingBlocks * a.blocks.size }

func (b *ledger) setBlockCount(s stage, count int, rollback bool) {
	q := &b.samples[s].blocks
	if q.count == count {
		return
	}
	if count < q.minimum || count > q.maximum {
		panic("Geo quota block count outside stage limits")
	}
	q.count = count
	b.setGoal(s, q.base+q.count*q.size, rollback)
}

// Pending blocks reserve target space only. All physical allocations must
// also pass the independent global admission check under the ledger lock.
func (b *ledger) targetRoom() int {
	available := b.limit - b.progress - b.install
	for s := stage(1); s < stageCount; s++ {
		available -= b.goals[s] + b.samples[s].pendingBytes()
	}
	return available
}

func (b *ledger) reclaimTarget(s stage, need int) int {
	a := &b.samples[s]
	q := a.blocks
	if q.size == 0 || a.idle < 8 || a.quiet > 0 || a.trialBlocks != 0 || a.pendingBlocks != 0 || a.age > 0 || need <= 0 {
		return 0
	}
	peak := max(a.recent[0], a.recent[1], a.recent[2], a.recent[3])
	low := max(q.minimum, q.cover(max(a.last, peak+q.size)-q.base))
	give := min(max(1, q.count/8), q.cover(need), q.count-low)
	if give <= 0 {
		return 0
	}
	b.setBlockCount(s, q.count-give, false)
	a.quiet = 4
	return give * q.size
}
