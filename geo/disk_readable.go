// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"iter"
	"slices"
	"unsafe"
)

type readableBatch struct {
	bytes   int
	parts   []chunkPart // Immutable after handoff, including during catalog sorting.
	readers int         // Protected by catalogMu.
	retired bool
}

// A read pins a durable generation and its immutable overlay together. The
// overlay is never used to certify WAL coverage or select compaction inputs.
type readableCatalog struct {
	chunkCatalog
	staged []*readableBatch
}

// stageReadable registers a whole validated batch at its final paths. On
// failure the caller must retain the memory sources until durable publication.
func (c *chunkDisk) stageReadable(parts []chunkPart) bool {
	if len(parts) == 0 {
		return false
	}
	c.catalogMu.Lock()
	defer c.catalogMu.Unlock()

	// withParts sorts its input in place. Neither that slice nor a reader's
	// existing list of batches may be mutated through the new read view.
	// Readers may outlive both the workspace and the published batch.
	// Acquire R before handing off. With no room the caller simply keeps
	// the original source readable until the catalog is durable.
	bytes := int(unsafe.Sizeof(readableBatch{})) + len(parts)*(int(unsafe.Sizeof(chunkPart{}))+24) + 16
	if !c.budget.takeNew(retiredStage, bytes) {
		return false
	}
	b := &readableBatch{parts: slices.Clone(parts), bytes: bytes}
	c.staged = append(slices.Clip(c.staged), b)
	return true
}

// retireReadableLocked runs in the critical section that installs the new
// durable generation. Readers pinned before it can still open the old paths.
func (c *chunkDisk) retireReadableLocked(added []chunkPart) {
	if len(c.staged) == 0 || len(added) == 0 {
		return
	}
	var remaining []*readableBatch
	for _, b := range c.staged {
		all := true
		for _, p := range b.parts {
			if !slices.Contains(added, p) {
				all = false
				break
			}
		}
		if !all {
			remaining = append(remaining, b)
			continue
		}
		c.retireBatchLocked(b)
	}
	// Unrelated compactions need no change of read view.
	if len(remaining) != len(c.staged) {
		c.staged = remaining
	}
}

func (c *chunkDisk) retireBatchLocked(b *readableBatch) {
	b.retired = true
	if b.readers != 0 {
		c.retiredReadable++
	} else {
		c.budget.take(retiredStage, -b.bytes)
	}
}

// pinReadable protects the staged paths with the same generation pin used for
// durable paths. A compaction retiring a staged file necessarily installs a
// later generation, so reapCatalogs waits for this reader as well.
func (c *chunkDisk) pinReadable() (readableCatalog, func()) {
	c.catalogMu.Lock()
	m := readableCatalog{c.pinLocked(), c.staged}
	m.readCache = &c.mappings
	for _, b := range m.staged {
		b.readers++
	}
	c.catalogMu.Unlock()
	return m, func() { c.unpin(m.oldestIndex(), m.staged) }
}

// parts merges a bounded set of possibly out-of-order windows with the sorted
// durable index. Both seek and the caller's early termination apply to the
// combined order, even when two files cover overlapping LSN intervals.
func (m readableCatalog) parts(order catalogOrder, seek func(chunkPart) bool) iter.Seq2[chunkPart, error] {
	durable := m.chunkCatalog.parts(order, seek)
	if len(m.staged) == 0 {
		return durable
	}
	return func(yield func(chunkPart, error) bool) {
		var pending []*chunkPart
		for _, b := range m.staged {
			for i := range b.parts {
				p := &b.parts[i]
				if seek == nil || seek(*p) {
					pending = append(pending, p)
				}
			}
		}
		slices.SortFunc(pending, func(a, b *chunkPart) int { return partCompare(*a, *b, order) })
		for p, err := range durable {
			if err != nil {
				yield(p, err)
				return
			}
			for len(pending) > 0 && partCompare(*pending[0], p, order) < 0 {
				if !yield(*pending[0], nil) {
					return
				}
				pending = pending[1:]
			}
			if !yield(p, nil) {
				return
			}
		}
		for _, p := range pending {
			if !yield(*p, nil) {
				return
			}
		}
	}
}

// A readable LSN belongs to exactly one part. Try staged files, then seek
// to the last durable part whose minimum is no greater than n. Different
// windows can interleave, so a gap in that part still requires looking
// backwards. The reader owns the generation pin for the whole search.
func (m readableCatalog) coveringLSN(ctx context.Context, n uint64) iter.Seq2[chunkPart, error] {
	return func(yield func(chunkPart, error) bool) {
		for _, b := range m.staged {
			for _, p := range b.parts {
				if p.Min <= n && n <= p.Max && !yield(p, nil) {
					return
				}
			}
		}
		// Search recent additions first. A different window may have
		// interleaved LSNs in either file, so a hole still needs the base.
		if m.BaseCount != 0 {
			for p, e := range m.recentIndex().indexCoveringLSN(ctx, n) {
				if !yield(p, e) || e != nil {
					return
				}
			}
		}
		m.baseIndex().indexCoveringLSN(ctx, n)(yield)
	}
}

func (m chunkCatalog) indexCoveringLSN(ctx context.Context, n uint64) iter.Seq2[chunkPart, error] {
	return func(yield func(chunkPart, error) bool) {
		if m.Count == 0 {
			return
		}
		f, err := m.openIndex()
		if err != nil {
			yield(chunkPart{}, err)
			return
		}
		defer func() { _ = f.close() }()

		var last chunkPart
		lo, hi := int64(0), m.Count
		for lo < hi {
			mid := lo + (hi-lo)/2
			p, err := f.at(byLSN, mid)
			if err != nil {
				yield(chunkPart{}, err)
				return
			}
			if p.Min > n {
				hi = mid
			} else {
				last = p
				lo = mid + 1
			}
		}
		for lo > 0 {
			if err := ctx.Err(); err != nil {
				yield(chunkPart{}, err)
				return
			}
			if n <= last.Max && !yield(last, nil) {
				return
			}
			lo--
			if lo == 0 {
				return
			}
			last, err = f.at(byLSN, lo-1)
			if err != nil {
				yield(chunkPart{}, err)
				return
			}
		}
	}
}
