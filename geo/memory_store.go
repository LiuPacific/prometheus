// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"errors"
	"slices"
	"time"
	"unsafe"
)

// Only the coordinator replaces indexes. Readers pin individual immutable
// payloads, so an old index can be reclaimed in the installation transaction.
type memoryPartState struct {
	part   *memoryPart
	chunks int
	busy   bool
}

const (
	memoryPartStateBytes = int(unsafe.Sizeof(memoryPartState{})) + 2*int(unsafe.Sizeof((*memoryPartState)(nil)))
	memoryRowBytes       = int(unsafe.Sizeof(memoryPartRow{})) + int(unsafe.Sizeof(int(0)))
)

type maintenanceKind uint8

const (
	buildHead maintenanceKind = iota
	mergeParts
	flushParts
	syncParts
	publishParts
	compactDisk
)

type maintenanceJob struct {
	batch                         *flushBatch
	group                         []*flushBatch
	kind                          maintenanceKind
	chunks                        []*headPage
	parts                         []*memoryPartState
	window                        int64
	work, index, bridge, incoming int
	pages                         []*memoryPage
}
type maintenanceResult struct {
	outputs   []*stagedChunk
	job       *maintenanceJob
	part      *memoryPart
	compacted bool
	err       error
}

func partIndexSize(rows, pages, windows int) int {
	return memoryPartStateBytes + int(unsafe.Sizeof(memoryPart{})) + rows*memoryRowBytes +
		pages*int(unsafe.Sizeof((*memoryPage)(nil))) + windows*int(unsafe.Sizeof(memoryPartWindow{}))
}

type installBlock uint8

const (
	installOK installBlock = iota
	installPartLimit
	installWorkLimit
	installGlobalLimit
)

// Before sizing either pointer directory, plan without allocating a slice.
// The coordinator is the only writer of the selected pages and Parts.
// Reserve both the complete workspace and the future index atomically,
// then allocate outside the ledger lock. The exact shared pages are
// claimed before dispatch and stay immutable until installation.
func (s *Store) reserveInstall(j *maintenanceJob, source int, assemble func()) installBlock {
	b := s.budget
	b.mu.Lock()
	switch {
	case j.index > b.accounts[partStage].left():
		b.mu.Unlock()
		return installPartLimit
	case j.work > b.accounts[workStage].left():
		b.mu.Unlock()
		return installWorkLimit
	}
	j.bridge = max(0, j.index-source)
	b.reclaimRecent(j.work + j.bridge)
	if j.kind == mergeParts && j.work > b.free() {
		b.mu.Unlock()
		return installGlobalLimit
	}
	b.promise(partStage, j.index)
	b.promise(workStage, j.work)
	b.overlap += j.index - j.bridge
	if b.charge()+b.progress > b.limit {
		b.overlap -= j.index - j.bridge
		b.promise(workStage, -j.work)
		b.promise(partStage, -j.index)
		b.mu.Unlock()
		return installGlobalLimit
	}
	b.commit(partStage, workStage)
	b.mu.Unlock()

	assemble()

	b.mu.Lock()
	defer b.mu.Unlock()
	before := b.accounts[partStage].held
	for _, p := range j.pages {
		p.claimPart(b)
	}
	j.incoming = b.accounts[partStage].held - before
	b.useWork(j.index)
	if b.accounts[partStage].left() < 0 {
		s.unreserveInstall(j)
		b.commit(partStage, workStage)
		return installPartLimit
	}
	b.commit(partStage, workStage)
	s.pendingParts++
	return installOK
}

func (s *Store) unreserveInstall(j *maintenanceJob) {
	b := s.budget
	b.promise(partStage, -j.index)
	b.useWork(-j.index)
	b.promise(workStage, -j.work)
	b.overlap -= j.index - j.bridge
	for _, p := range j.pages {
		p.unclaimPart(b)
	}
}

func (s *Store) install(j *maintenanceJob, p *memoryPart) {
	index := p.indexBytes + memoryPartStateBytes
	if index > j.index || p.bytes+memoryPartStateBytes > s.opts.MemoryPartMaxBytes {
		panic("Geo memory part exceeded its installation reservation")
	}
	s.indexMu.Lock()
	b := s.budget
	b.mu.Lock()
	b.private(partStage, index)
	for _, pg := range p.pages {
		pg.share.add(b, partStage, pg.bytes, 1)
	}
	s.unreserveInstall(j)
	s.pendingParts--
	chunks := len(j.chunks)
	if j.kind == mergeParts {
		for _, source := range j.parts {
			chunks += source.chunks
			s.releasePart(source)
		}
		s.removeConsumed()
	} else {
		s.removeHeadPages(j.chunks)
	}
	s.parts = append(s.parts, &memoryPartState{part: p, chunks: chunks})
	b.commit(partStage, workStage, activeStage, frozenStage, cacheStage, retiredStage)
	if j.kind == buildHead {
		s.flow.install(time.Now(), j.incoming+index)
	}
	b.mu.Unlock()
	s.indexMu.Unlock()
	if m := s.metrics; m != nil {
		m.partSize.Observe(float64(p.bytes + memoryPartStateBytes))
		m.partRows.Observe(float64(p.count()))
		if j.kind == mergeParts {
			m.memoryMerges.Inc()
		}
	}
}

func (s *Store) releasePart(state *memoryPartState) {
	p := state.part
	if p.firstReadable == 0 {
		for _, pg := range p.pages {
			pg.share.drop(s.budget, partStage, pg.bytes, 1)
		}
	} else {
		for _, r := range p.rows[p.firstReadable:] {
			r.page.share.drop(s.budget, partStage, r.page.bytes, 1)
		}
	}
	s.budget.private(partStage, -memoryPartStateBytes-p.indexBytes)
	state.part = nil
}

func (s *Store) removeConsumed() {
	s.parts = slices.DeleteFunc(s.parts, func(p *memoryPartState) bool { return p.part == nil })
	if len(s.parts) == 0 {
		s.parts = nil
	}
}

func (s *Store) removeReady(c *headPage) {
	s.ready.remove(c)
	s.readyRows -= len(c.rows)
	s.readyBytes -= c.charge + c.payload
	if s.ready.first != nil {
		s.readySince = s.ready.first.readyAt
	} else {
		s.readySince = time.Time{}
	}
}

func (s *Store) startHeadBuild() installBlock {
	if len(s.parts)+s.pendingParts >= s.opts.MemoryPartsMaxCount {
		return installPartLimit
	}
	j := &maintenanceJob{kind: buildHead, window: s.window}
	rows, source, body := 0, 0, 0
	chunks, pages, windows := 0, 0, 0
	var oldest time.Time
	var lastWindow int64
	s.planGeneration++
	limit := "input"
selectPages:
	for c := s.ready.first; c != nil; c = c.next {
		n := rows + len(c.rows)
		pageCount, payload := pages, body
		for i := range c.rows {
			pg := c.rows[i].value.page
			if pg.selected != s.planGeneration {
				pg.selected = s.planGeneration
				pageCount++
				payload += pg.bytes
			}
		}
		// The number of window runs bounds the sorted window directory.
		runs := windows
		if chunks == 0 || lastWindow != c.window {
			runs++
		}
		index := partIndexSize(n, pageCount, runs)
		work := 4096 + index + 8*n + 8*(chunks+1)
		size := index + payload
		target := s.opts.MemoryPartTargetBytes
		switch {
		case size > s.opts.MemoryPartMaxBytes:
			limit = "part_size"
			break selectPages
		case work > s.opts.BuildWorkBytes:
			limit = "workspace"
			break selectPages
		case rows > 0 && size > target && size-target > target-(j.index+body):
			limit = "target"
			break selectPages
		}
		chunks++
		pages, windows, lastWindow = pageCount, runs, c.window
		j.work, j.index = work, index
		rows, body = n, payload
		source += c.charge
		if oldest.IsZero() || c.born.Before(oldest) {
			oldest = c.born
		}
		if size >= target {
			limit = "target"
			break
		}
	}
	if rows == 0 {
		// This page needs the direct flush path.
		return installWorkLimit
	}
	if blocked := s.reserveInstall(j, source, func() {
		j.chunks = make([]*headPage, chunks)
		j.pages = make([]*memoryPage, 0, pages)
		c := s.ready.first
		for k := range j.chunks {
			j.chunks[k] = c
			for i := range c.rows {
				pg := c.rows[i].value.page
				if pg.selected == s.planGeneration {
					pg.selected = 0
					j.pages = append(j.pages, pg)
				}
			}
			c = c.next
		}
	}); blocked != installOK {
		return blocked
	}
	if s.metrics != nil {
		s.metrics.partBuilds.WithLabelValues(limit).Inc()
	}
	for _, c := range j.chunks {
		s.removeReady(c)
	}
	s.launch(j, func() maintenanceResult {
		start := time.Now()
		p := buildPagePart(j.chunks, rows, oldest, s.metrics, j.pages, windows)
		s.metrics.observeStorageStage("memory_build", "total", start)
		return maintenanceResult{job: j, part: p}
	})
	return installOK
}

// Index-only merge of similarly sized, complete parts in the same window.
func (s *Store) startMerge(available []*memoryPartState) bool {
	if len(available) < 2 || len(s.parts)+s.pendingParts >= s.opts.MemoryPartsMaxCount {
		return false
	}
	slices.SortFunc(available, func(a, b *memoryPartState) int {
		if a.part.bytes == b.part.bytes {
			return a.part.oldest.Compare(b.part.oldest)
		}
		return a.part.bytes - b.part.bytes
	})
	for i, base := range available[:len(available)-1] {
		if base.part.firstReadable != 0 || len(base.part.windows) != 1 {
			continue
		}
		// Reject an impossible pair before copying the page directory of
		// even the smallest input. This executes on every scheduling pass.
		if base.part.bytes > (s.opts.MemoryPartMaxBytes-memoryPartStateBytes)/2 {
			break
		}
		count := 0
		window := base.part.windows[0].window
		eligible := func(p *memoryPart) bool {
			return p.firstReadable == 0 && len(p.windows) == 1 && p.windows[0].window == window
		}
		size, source, rows, pages, work := 0, 0, 0, 0, 0
		for _, v := range available[i:] {
			p := v.part
			if !eligible(p) {
				continue
			}
			if count >= s.opts.MemoryMergeMaxInputs || (p.bytes-1)/base.part.bytes >= s.opts.MemoryMergeSizeRatio {
				break
			}
			index := p.indexBytes + memoryPartStateBytes
			need := source + index + 4096 + 8*(rows+p.count()) + 48*(pages+len(p.pages)) + 160*(count+1)
			if size+p.bytes+memoryPartStateBytes > s.opts.MemoryPartMaxBytes || need > s.opts.BuildWorkBytes {
				break
			}
			count++
			pages += len(p.pages)
			rows += p.count()
			size += p.bytes
			source += index
			work = need
		}
		if count < 2 {
			continue
		}
		j := &maintenanceJob{kind: mergeParts, index: source, work: work}
		// Busy inputs already hold all pages in P until the output has
		// taken over. A second list of those pages serves no purpose.
		if s.reserveInstall(j, source, func() {
			j.parts = make([]*memoryPartState, 0, count)
			for _, v := range available[i:] {
				if eligible(v.part) {
					j.parts = append(j.parts, v)
				}
				if len(j.parts) == count {
					break
				}
			}
		}) != installOK {
			continue
		}
		inputs := make([]*memoryPart, len(j.parts))
		for i, v := range j.parts {
			v.busy = true
			inputs[i] = v.part
		}
		s.launch(j, func() maintenanceResult {
			started := time.Now()
			p := mergeMemoryPartsMeasured(inputs, func(stage string, t time.Time) { s.metrics.observeStorageStage("memory_merge", stage, t) })
			s.metrics.observeStorageStage("memory_merge", "total", started)
			return maintenanceResult{job: j, part: p}
		})
		return true
	}
	return false
}

func (s *Store) launch(j *maintenanceJob, run func() maintenanceResult) {
	s.jobs = append(s.jobs, j)
	go func() { s.maintenance <- run() }()
}

func (s *Store) finishWork(result maintenanceResult) {
	job := result.job
	var cleanup walCleanupError
	committed := job.kind == publishParts && (result.err == nil || errors.As(result.err, &cleanup))
	if result.err != nil {
		s.maintenanceFailed = true
		s.fail(result.err)
	}
	if job.index == 0 && job.work != 0 {
		s.budget.releaseWork(job.work)
		job.work = 0
	}
	if s.maintenanceFailed && !committed {
		if job.index != 0 {
			s.budget.mu.Lock()
			s.unreserveInstall(job)
			s.budget.mu.Unlock()
			s.pendingParts--
		}
		s.jobs = slices.DeleteFunc(s.jobs, func(j *maintenanceJob) bool { return j == job })
		s.discardFlush(result)
		s.reportHead()
		return
	}
	if s.maintenanceFailed {
		defer s.discardFlush(result)
	}
	if job.batch != nil || len(job.group) > 0 {
		s.finishFlush(result)
		return
	}
	if result.part != nil {
		s.install(job, result.part)
	}
	s.jobs = slices.DeleteFunc(s.jobs, func(j *maintenanceJob) bool { return j == job })
	if result.compacted {
		s.compact = true
	}
	if s.metrics != nil && job.kind == compactDisk {
		if result.compacted {
			s.metrics.compacted.Inc()
		}
		s.metrics.windowsPending.Set(float64(s.storage.pendingWindows(s.window)))
	}
	s.reportHead()
}

func (s *Store) reportHead() {
	m := s.metrics
	if m == nil {
		return
	}
	accounts := s.budget.snapshot()
	m.active.Set(float64(accounts[activeStage].held))
	m.frozen.Set(float64(accounts[frozenStage].held))
	m.activeRows.Set(float64(s.activeRows))
	m.frozenRows.Set(float64(s.frozenRows))
	m.work.Set(float64(accounts[workStage].used()))
	pending := s.ready.length + s.directPending
	for _, j := range s.jobs {
		pending += len(j.chunks)
	}
	unflushed := accounts[activeStage].owned + accounts[frozenStage].owned + accounts[partStage].owned
	var oldest time.Time
	if s.oldestUnflushed != nil {
		oldest = s.oldestUnflushed.born
	}
	for _, p := range s.parts {
		pending += p.chunks
		if oldest.IsZero() || p.part.oldest.Before(oldest) {
			oldest = p.part.oldest
		}
	}
	staged, size := 0, 0
	for _, b := range s.flush.queue {
		if b.handed.IsZero() {
			continue
		}
		pending += b.headChunks
		staged += b.rows
		size += b.transferred
		if oldest.IsZero() || b.oldest.Before(oldest) {
			oldest = b.oldest
		}
	}
	m.stagedRows.Set(float64(staged))
	m.stagedBytes.Set(float64(size))
	m.queuedBatches.Set(float64(len(s.flush.queue)))
	m.builders.Set(float64(s.flush.builders))
	m.pending.Set(float64(pending))
	m.unflushedBytes.Set(float64(unflushed + size))
	stamp := float64(0)
	if !oldest.IsZero() {
		stamp = float64(oldest.UnixNano()) / 1e9
	}
	m.oldestUnflushed.Set(stamp)
	m.memoryParts.Set(float64(len(s.parts)))
	m.memoryPartBytes.Set(float64(accounts[partStage].owned))
	m.workers.Set(float64(len(s.jobs) + s.directPending))
	s.observeBacklog()
}
