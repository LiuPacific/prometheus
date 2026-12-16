// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"cmp"
	"errors"
	"math/bits"
	"slices"
	"sync"
	"time"
	"unsafe"
)

// One job is paid for by its own admitted prefix, including its fixed
// descriptor and index blocks. The workers never borrow capacity
// from the flush pool, even if a synced predecessor is waiting for a build.
type partBuild struct {
	part              *memoryPart
	rows              []Record
	items             []*item
	first             uint64
	reserved          int
	started, finished time.Time
	done              chan struct{}
	err               error
}

type partBuilders struct {
	jobs    chan *partBuild
	workers sync.WaitGroup
	// Hooks used by the controlled publication and failure tests.
	beforeBuild, beforeInstall func(uint64) error
}

func newPartBuilders(n, limit int) *partBuilders {
	// The reservation enforces the actual pending limit. Cap the fixed
	// pointer directory even when the configured part count is very large.
	b := &partBuilders{jobs: make(chan *partBuild, min(limit, 128))}
	for range n {
		b.workers.Go(func() {
			for job := range b.jobs {
				job.started = time.Now()
				if b.beforeBuild != nil {
					job.err = b.beforeBuild(job.first)
				}
				if job.err == nil {
					job.build()
				}
				job.finished = time.Now()
				close(job.done)
			}
		})
	}
	return b
}

func (b *partBuilders) close() {
	close(b.jobs)
	b.workers.Wait()
}

const partTaskBytes = int(unsafe.Sizeof(partBuild{})) + 128

// The output block itself holds the sort keys until the final scatter.
func partBuildBytes(rows, pages, windows int) int {
	return partIndexSize(partIndexCapacity(rows), pages, windows) + partTaskBytes
}

// The coordinator is the sole planner. The two marks distinguish a page
// encountered only in a duplicate from a page contributing an output row.
// Do not acquire anything until the exact WAL prefix is known.
func (s *Store) planPart(g *commitGroup) (publication, int, int) {
	b := s.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	wal := s.pipeline != nil
	parts, flight := b.accounts[partStage], b.accounts[inflightStage]
	freeP, freeI := b.goal(partStage)-parts.used(), b.goal(inflightStage)-flight.used()
	s.planGeneration += 2
	seen, fresh := s.planGeneration-1, s.planGeneration
	var plan publication
	var body, incoming, held, rows, pages, windows int
	var window int64
	for j, it := range g.items {
		if plan.direct {
			return plan, j, rows
		}
		pg := it.record.page
		private := plan.private
		if wal {
			private += walItemBytes
			if j == 0 {
				private += s.opts.walDescriptorBytes()
			}
			if pg.selected != seen && pg.selected != fresh {
				pg.selected = seen
				if it.block.share.refs[inflightStage] == 0 {
					held += it.block.bytes
				}
				if pg.share.refs[inflightStage] == 0 {
					held += pg.bytes
				}
			}
			if it.fresh {
				private += walFreshBytes
			}
			if need := held + private; need > freeI {
				if !b.permit(inflightStage, need, j == 0 && flight.used() == 0) && (j != 0 || flight.used() != 0 || need > flight.left()) {
					plan.waiting = inflightStage
					return plan, j, rows
				}
			}
		}
		if it.fresh {
			w := geoWindow(it.record.Time)
			if rows == 0 || w != window {
				windows++
				window = w
			}
			if pg.selected != fresh {
				pg.selected = fresh
				pages++
				body += pg.bytes
				if pg.share.refs[partStage] == 0 {
					incoming += pg.bytes
				}
			}
			index := partIndexSize(partIndexCapacity(rows+1), pages, windows)
			reserved := index + partTaskBytes
			if reserved+incoming > freeP && b.indexes.bytes > 0 {
				b.dropIndexes()
				parts = b.accounts[partStage]
				freeP = b.goal(partStage) - parts.used()
			}
			switch {
			case index+body > s.opts.MemoryPartMaxBytes || reserved+body > parts.limit:
				if rows != 0 {
					return plan, j, rows
				}
				plan.direct = true
			case len(s.parts)+s.pendingParts >= s.opts.MemoryPartsMaxCount:
				plan.waiting = partStage
				plan.partSlotsFull = true
				return plan, j, rows
			case reserved+incoming > freeP:
				b.permit(partStage, reserved+incoming, rows == 0 && parts.used() == 0)
				if rows != 0 || parts.used() != 0 {
					plan.waiting = partStage
					return plan, j, rows
				}
			}
			if !plan.direct {
				plan.build = partReservation{pages: pages, windows: windows, bytes: reserved}
			}
			rows++
		}
		plan.private, plan.retained = private, held
	}
	return plan, len(g.items), rows
}

type partReservation struct {
	job                   *partBuild
	pages, windows, bytes int
}

// Acquire the shared payload and reserve all output positions before either
// consumer starts. Each input block is still covered by Q until the transfer.
func (s *Store) reservePart(plan *publication, g *commitGroup) {
	pre := &plan.build
	if !plan.direct {
		p := &memoryPart{pages: make([]*memoryPage, 0, pre.pages), windows: make([]memoryPartWindow, 0, pre.windows)}
		for i := range g.fresh {
			pg := g.fresh[i].page
			if pg.selected == s.planGeneration {
				pg.selected = 0
				p.pages = append(p.pages, pg)
			}
		}
		pre.job = &partBuild{part: p, first: s.assignedLSN() + 1, reserved: pre.bytes}
		s.reservePartSlot()
	}
	b := s.budget
	b.mu.Lock()
	b.promise(queueStage, -len(g.items)*s.opts.queueReservationBytes())
	if s.pipeline != nil {
		b.moveInput(g.items, queueStage, inflightStage)
		b.private(inflightStage, plan.private)
	} else {
		g.items[0].planned = true
	}
	if pre.job != nil {
		b.promise(partStage, pre.bytes)
		b.takeIndex(pre.job.part, len(g.fresh))
		for _, pg := range pre.job.part.pages {
			pg.share.add(b, partStage, pg.bytes, 1)
		}
	}
	b.commit(queueStage, inflightStage, partStage)
	b.mu.Unlock()
	if s.pipeline != nil {
		for _, it := range g.items {
			it.stage = inflightStage
		}
		s.mu.Lock()
		s.leaveQueue(g.items)
		s.wakeAdmission()
		s.mu.Unlock()
	}
}

func (s *Store) discardPart(job *partBuild) {
	s.pendingParts--
	b := s.budget
	b.mu.Lock()
	b.promise(partStage, -job.reserved)
	for _, pg := range job.part.pages {
		pg.share.drop(b, partStage, pg.bytes, 1)
	}
	b.commit(partStage, queueStage, inflightStage)
	b.mu.Unlock()
}

// Sort compact positions, then scatter the reverse index in one pass. Known
// series carry an immutable lexical abbreviation. Unpublished definitions
// have no such key yet, so a group introducing one uses full comparisons.
func (j *partBuild) build() {
	rows, p := j.rows, j.part
	n := len(rows)
	if p.rows == nil {
		slots := partIndexCapacity(n)
		p.rows = make([]memoryPartRow, n, slots)
		p.byLSN = make([]int, n, slots)
	}
	// Neither index is visible yet. Use the reverse index as a permutation
	// and the payload slots to map a fresh ordinal to its input item. The
	// two ordinals can differ when retransmissions share the group.
	order := p.byLSN
	p.bounds = partBounds{first: j.first, last: j.first + uint64(n-1), mint: rows[0].Time, maxt: rows[0].Time}
	mask := int(uint(1)<<bits.Len(uint(n-1)) - 1)
	known := cap(p.windows) == 1
	ordered := true
	k := 0
	for pos, it := range j.items {
		if !it.fresh {
			continue
		}
		p.rows[k].payload = pos
		order[k] = k
		if ss := it.summary; ss != nil {
			// Retain the high bits in a nonnegative native int. Prefix
			// collisions always fall back to the full comparison.
			order[k] |= int(ss.order>>(65-bits.UintSize)) &^ mask
		} else {
			known = false
		}
		if k > 0 && order[k-1] > order[k] {
			ordered = false
		}
		k++
	}
	compare := func(a, b int) int {
		x, y := &rows[a&mask], &rows[b&mask]
		if cap(p.windows) > 1 {
			if c := cmp.Compare(geoWindow(x.Time), geoWindow(y.Time)); c != 0 {
				return c
			}
		}
		if x.SeriesID != y.SeriesID {
			return cmp.Compare(x.Series, y.Series)
		}
		if c := cmp.Compare(x.Time, y.Time); c != 0 {
			return c
		}
		return cmp.Compare(a&mask, b&mask)
	}
	if known {
		if !ordered {
			slices.Sort(order)
		}
		for start := 0; start < n; {
			end := start + 1
			for end < n && (order[start]^order[end])&^mask == 0 {
				end++
			}
			if end > start+1 {
				slices.SortFunc(order[start:end], compare)
			}
			start = end
		}
	} else {
		slices.SortFunc(order, compare)
	}
	for pos, packed := range order {
		i := packed & mask
		r := &rows[i]
		p.bounds.mint = min(p.bounds.mint, r.Time)
		p.bounds.maxt = max(p.bounds.maxt, r.Time)
		v := &p.rows[pos]
		if ss := j.items[p.rows[i].payload].summary; ss != nil {
			v.index = &ss.seriesIndex
		}
		v.time, v.crs, v.sequence, v.page = r.Time, r.CRS, j.first+uint64(i), r.page
		if r.pointStorage() != nil {
			v.slot, v.wireFields = r.native.pointSlot, r.native.wireFieldsBytes
		}
	}
	// All sorted positions and item ordinals have been consumed.
	for pos := range p.rows {
		v := &p.rows[pos]
		i := int(v.sequence - j.first)
		v.payload = recordPayloadSize(rows[i])
		p.logicalBytes += v.payload
		p.byLSN[i] = pos
	}
	if cap(p.windows) == 1 {
		p.windows = append(p.windows, memoryPartWindow{window: geoWindow(rows[0].Time), end: n})
		p.measureIndex()
	} else {
		p.finishIndex()
	}
	if p.indexBytes+memoryPartStateBytes > j.reserved {
		j.err = errors.New("parallel Geo L0 exceeded its index reservation")
	}
}

// A memory-mode build is synchronous. A WAL build runs independently of
// encoding, page sealing and sync, and is consumed only at the head.
func (s *Store) publishPart(j *partBuild, rows []Record) error {
	if s.pipeline == nil {
		j.started = time.Now()
		j.rows = rows
		j.build()
		j.finished = time.Now()
	}
	if j.err != nil {
		return j.err
	}
	if s.builders != nil && s.builders.beforeInstall != nil {
		if err := s.builders.beforeInstall(j.first); err != nil {
			return err
		}
	}
	p := j.part
	if j.first != s.last+1 || p.count() != len(rows) || p.bytes+memoryPartStateBytes > s.opts.MemoryPartMaxBytes {
		return errors.New("invalid Geo L0 publication")
	}
	now := time.Now()
	p.oldest = now
	s.indexMu.Lock()
	for i, pos := range p.byLSN {
		v := &p.rows[pos]
		if v.index == nil {
			v.index = &s.updateSummary(v.sequence, rows[i]).seriesIndex
		} else {
			v.index.observe(v.time, v.sequence)
		}
		if len(s.history.keys) > 0 {
			s.noteHistoricalCommit(rows[i], v.sequence)
		}
	}
	for _, w := range p.windows {
		s.advanceWindow(w.window)
	}
	s.last += uint64(len(rows))
	s.pendingParts--
	s.parts = append(s.parts, &memoryPartState{part: p, chunks: 1, l0: true})
	s.indexMu.Unlock()
	b := s.budget
	b.mu.Lock()
	b.promise(partStage, -j.reserved)
	b.private(partStage, p.indexBytes+memoryPartStateBytes)
	b.commit(partStage)
	b.mu.Unlock()
	s.flow.install(now, p.bytes+memoryPartStateBytes)
	s.lastWrite = now
	if m := s.metrics; m != nil {
		m.partBuilds.WithLabelValues("l0").Inc()
		m.partSize.Observe(float64(p.bytes + memoryPartStateBytes))
		m.partRows.Observe(float64(len(rows)))
		m.observeStorageStageDuration("l0", "build", j.finished.Sub(j.started))
		m.unpublished.Add(float64(len(rows)))
		if s.pipeline != nil {
			m.syncedPending.Sub(float64(len(rows)))
			m.walPublish.Observe(time.Since(now).Seconds())
		}
	}
	s.reportHead()
	return nil
}
