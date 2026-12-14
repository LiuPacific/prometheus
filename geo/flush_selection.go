// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"cmp"
	"slices"
	"time"
)

type flushSelection struct {
	source     *memoryPartState
	page       *headPage
	start, end int // Immutable key order for parts, append order for sealed pages.
}

type flushPlan struct {
	remainingRows, remainingBytes int
	metadata, workspace, windows  int
	seen                          map[int64]struct{}
}

// Keep one file allowance for validation and publication. Each selected
// window retains its data and indexed metadata until sync. Metadata and
// cursor budgets bound actual fan-out independently of the row target.
func (s *Store) newFlushPlan() flushPlan {
	return flushPlan{
		remainingRows: s.opts.FlushBatchRows, remainingBytes: s.opts.FlushBatchBytes,
		windows:   (s.opts.FlushOpenFiles - s.flush.files - 8) / 3,
		metadata:  s.opts.FlushMetadataBytes - s.flush.metadata - 4096,
		workspace: s.opts.FlushWorkBytes / 2,
		seen:      make(map[int64]struct{}),
	}
}

const (
	windowMetadata    = 2048
	selectionMetadata = 256
)

// Offset, expected-LSN, order and partition scratch are all per selected
// row. Sealed sources also need a transient sorted index in the same slot.
func (p *flushPlan) pick(rows []memoryPartRow, start int, b *flushBatch) int {
	return p.selectRows(len(rows), start, b, 32, func(i int) *memoryPartRow { return &rows[i] })
}

func (p *flushPlan) selectRows(end, start int, b *flushBatch, cost int, at func(int) *memoryPartRow) int {
	if p.metadata < selectionMetadata || p.workspace < 512+cost {
		return start
	}
	p.metadata -= selectionMetadata
	p.workspace -= 512
	b.metadata += selectionMetadata
	i := start
	for ; i < end && p.remainingRows > 0 && p.workspace >= cost; i++ {
		r := at(i)
		if p.remainingBytes < r.payload && b.rows > 0 {
			break
		}
		w := geoWindow(r.time)
		if _, ok := p.seen[w]; !ok {
			if p.metadata < windowMetadata || len(p.seen) >= p.windows {
				break
			}
			p.metadata -= windowMetadata
			b.metadata += windowMetadata
			p.seen[w] = struct{}{}
			b.files += 3
		}
		p.remainingRows--
		p.remainingBytes -= r.payload
		p.workspace -= cost
		if b.rows == 0 || r.sequence < b.first {
			b.first = r.sequence
		}
		b.rows++
		b.transferred += r.payload
		if p.remainingBytes <= 0 {
			i++
			break
		}
	}
	return i
}

func (s *Store) dispatchFlush(available []*memoryPartState, reason string) bool {
	slices.SortFunc(available, func(a, b *memoryPartState) int { return a.part.oldest.Compare(b.part.oldest) })
	plan := s.newFlushPlan()
	b := &flushBatch{started: time.Now(), oldest: available[0].part.oldest, metadata: 4096}
	for _, state := range available {
		part := state.part
		start := part.firstReadable
		if b.rows > 0 && (part.count()-start > plan.remainingRows || part.logicalBytes > plan.remainingBytes) {
			break
		}
		end := plan.pick(part.rows, start, b)
		if end == start {
			break
		}
		b.sources = append(b.sources, flushSelection{source: state, start: start, end: end})
		if end < part.count() {
			break
		}
		b.headChunks += state.chunks
	}
	return s.startFlush(b, reason)
}

// If even a minimal locator page cannot be installed, its rows follow the
// same parallel build, validation, handoff and ordered publication pipeline.
func (s *Store) dispatchSealed() bool {
	plan := s.newFlushPlan()
	b := &flushBatch{started: time.Now(), oldest: s.ready.first.born, metadata: 4096}
	for c := s.ready.first; c != nil; c = c.next {
		end := plan.selectRows(len(c.rows), 0, b, memoryRowBytes+64, func(i int) *memoryPartRow { return &c.rows[i].value })
		if end == 0 {
			break
		}
		b.sources = append(b.sources, flushSelection{page: c, end: end})
		if c.born.Before(b.oldest) {
			b.oldest = c.born
		}
		if end < len(c.rows) {
			break
		}
		b.headChunks++
	}
	return s.startFlush(b, "sealed")
}

// Build only the reverse index for the exact selected key range. Scanning
// the full LSN index for each small prefix would be quadratic.
func (v flushSelection) view() *memoryPart {
	p := v.source.part
	if v.start == 0 && v.end == len(p.rows) {
		return p
	}
	rows := p.rows[v.start:v.end:v.end]
	out := &memoryPart{rows: rows, byLSN: make([]int, len(rows))}
	for i := range out.byLSN {
		out.byLSN[i] = i
	}
	slices.SortFunc(out.byLSN, func(a, b int) int { return cmp.Compare(rows[a].sequence, rows[b].sequence) })
	out.finishIndex()
	return out
}

func (b *flushBatch) inputs(m *storeMetrics) []*memoryPart {
	if b.sources[0].page == nil {
		inputs := make([]*memoryPart, len(b.sources))
		for i, v := range b.sources {
			inputs[i] = v.view()
		}
		return inputs
	}
	pages := make([]*headPage, len(b.sources))
	for i, v := range b.sources {
		pages[i] = &headPage{first: v.page.first, rows: v.page.rows[:v.end:v.end]}
	}
	return []*memoryPart{buildPagePart(pages, b.rows, b.oldest, m, nil, len(pages))}
}

// Partial retirement leaves the original LSN order intact. A lookup must
// check the key-order row it finds. Release geometry as soon as the final
// readable row referencing that allocation moves to a disk source.
func (s *Store) advancePart(v flushSelection) {
	state := v.source
	p := state.part
	if v.end == len(p.rows) {
		s.releasePart(state)
		return
	}
	if p.firstReadable == 0 {
		for _, row := range p.rows {
			row.page.share.add(s.budget, partStage, row.page.bytes, 1)
		}
		for _, pg := range p.pages {
			pg.share.drop(s.budget, partStage, pg.bytes, 1)
		}
		clear(p.pages)
	}
	for i := v.start; i < v.end; i++ {
		row := &p.rows[i]
		row.page.share.drop(s.budget, partStage, row.page.bytes, 1)
		p.logicalBytes -= row.payload
		*row = memoryPartRow{sequence: row.sequence}
	}
	state.busy = false
	p.firstReadable = v.end
}

func (s *Store) advanceSealed(v flushSelection) {
	c := v.page
	if v.end == len(c.rows) {
		s.removeHeadPages([]*headPage{c})
		return
	}
	// Keep the locator allocation charged at its full size until the last
	// range is handed off. Only complete runs lose their geometry reference.
	for i := 0; i < v.end; i++ {
		e := &c.rows[i]
		e.unlink()
		if pg := e.value.page; pg != c.rows[i+1].value.page {
			pg.share.drop(s.budget, c.stage, pg.bytes, 1)
			c.payload -= pg.bytes
		}
		c.logical -= e.value.payload
		*e = headRow{}
	}
	c.first += uint64(v.end)
	c.rows = c.rows[v.end:]
	if c.stage == activeStage {
		s.activeRows -= v.end
	} else {
		s.frozenRows -= v.end
	}
	s.ready.add(c)
	s.readyRows += len(c.rows)
	s.readyBytes += c.charge + c.payload
	s.readySince = s.ready.first.readyAt
}

func (s *Store) releaseSources(batch *flushBatch) {
	if len(batch.sources) == 0 {
		return
	}
	b := s.budget
	b.mu.Lock()
	before := b.total
	for _, v := range batch.sources {
		if v.source == nil {
			s.advanceSealed(v)
		} else {
			s.advancePart(v)
		}
	}
	batch.sources = nil
	s.removeConsumed()
	b.commit(activeStage, frozenStage, partStage, retiredStage, cacheStage)
	released := before - b.total
	b.mu.Unlock()
	if released > 0 {
		s.flow.release(time.Since(batch.started))
		if s.metrics != nil {
			s.metrics.released.Add(float64(released))
		}
	}
}
