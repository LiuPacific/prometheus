// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"slices"
	"time"
	"unsafe"
)

// Query references outlive replacement of an index. Geometry pages shared by
// successive indexes are charged only once, until the final owner releases them.
type memoryPartState struct {
	part        *memoryPart
	chunks      int
	readers     int
	owned, busy bool
	// A busy flush source cannot acquire new geometry owners through a merge.
	// Keep a lower bound: old retired readers can release more shared pages.
	flushPageBytes, flushPages int
	flushReclaimCached         bool
	flushAfterFallback         bool
}

const (
	memoryPartStateBytes = int(unsafe.Sizeof(memoryPartState{}))
	memoryPartSlotBytes  = int(unsafe.Sizeof((*memoryPartState)(nil)))
	// Reserve key/value storage, loading slack and growth-directory overhead.
	// Go maps retain capacity after deletion, so this is a high-water charge.
	memoryPageOwnerBytes = 64
)

type maintenanceKind uint8

const (
	buildHead maintenanceKind = iota
	mergeParts
	flushParts
	compactDisk
)

type maintenanceJob struct {
	kind        maintenanceKind
	chunks      []*headChunk
	parts       []*memoryPartState
	window      int64
	flushing    bool
	pendingPart *memoryPart // Holds this worker reservation while another flush finishes.
}

type maintenanceResult struct {
	job                  *maintenanceJob
	part                 *memoryPart
	persisted, compacted bool
	err                  error
}

func (s *Store) usedHeadBytes() int {
	return s.walReserved + s.workBytes + s.activeBytes + s.frozenBytes + s.hotBytes + int(s.retiredBytes.Load()+s.partBytes.Load())
}

// indexMu is held by callers of these reference-accounting methods. The part
// list grows explicitly so both preflight admission and publication charge its
// exact backing capacity, including retained slots after partial deletion.
func (s *Store) partAddCharge(p *memoryPart) int {
	charge := memoryPartStateBytes + p.indexBytes
	newPages := 0
	for _, page := range p.pages {
		if s.pageOwners[page] == 0 {
			charge += page.bytes
			newPages++
		}
	}
	charge += max(0, len(s.pageOwners)+newPages-s.pageOwnerSlots) * memoryPageOwnerBytes
	if len(s.parts) == cap(s.parts) {
		charge += (max(1, 2*cap(s.parts)) - cap(s.parts)) * memoryPartSlotBytes
	}
	return charge
}

func retiredPartCharge(p *memoryPart) int {
	// This gauge conservatively attributes each referenced page and map slot
	// to the retired part. The total budget separately deduplicates pages and
	// retains unused map capacity until the entire map can be replaced.
	return memoryPartStateBytes + p.bytes + len(p.pages)*memoryPageOwnerBytes
}

func (s *Store) ownPart(p *memoryPart, chunks int) *memoryPartState {
	charge := s.partAddCharge(p)
	state := &memoryPartState{part: p, chunks: chunks, owned: true}
	if len(s.parts) == cap(s.parts) {
		parts := make([]*memoryPartState, len(s.parts), max(1, 2*cap(s.parts)))
		copy(parts, s.parts)
		s.parts = parts
	}
	s.parts = append(s.parts, state)
	for _, page := range p.pages {
		s.pageOwners[page]++
	}
	s.pageOwnerSlots = max(s.pageOwnerSlots, len(s.pageOwners))
	s.partBytes.Add(int64(charge))
	return state
}

func (s *Store) releasePart(state *memoryPartState) {
	charge := memoryPartStateBytes + state.part.indexBytes
	for _, page := range state.part.pages {
		s.pageOwners[page]--
		if s.pageOwners[page] == 0 {
			delete(s.pageOwners, page)
			charge += page.bytes
		}
	}
	if len(s.pageOwners) == 0 {
		charge += s.pageOwnerSlots * memoryPageOwnerBytes
		s.pageOwners = make(map[*memoryPage]int)
		s.pageOwnerSlots = 0
	}
	s.partBytes.Add(-int64(charge))
}

func (s *Store) retirePart(state *memoryPartState) {
	s.parts = slices.DeleteFunc(s.parts, func(p *memoryPartState) bool { return p == state })
	if len(s.parts) == 0 {
		s.partBytes.Add(-int64(cap(s.parts) * memoryPartSlotBytes))
		s.parts = nil
	}
	state.owned = false
	if state.readers == 0 {
		s.releasePart(state)
	} else {
		s.partRetiredBytes += retiredPartCharge(state.part)
	}
}

// pinMemoryPart is called with indexMu locked and returns with it unlocked.
func (s *Store) pinMemoryPart(n uint64) (Record, func(), bool) {
	for _, state := range s.parts {
		if i, ok := state.part.findLSN(n); ok {
			state.readers++
			r := state.part.record(i)
			if ss := s.summaries[r.Series]; ss != nil && ss.latestLSN == n {
				ss.lastRead = n
			}
			s.indexMu.Unlock()
			return r, func() {
				s.indexMu.Lock()
				state.readers--
				if state.readers == 0 && !state.owned {
					s.partRetiredBytes -= retiredPartCharge(state.part)
					s.releasePart(state)
					s.signal()
				}
				s.indexMu.Unlock()
			}, true
		}
	}
	s.indexMu.Unlock()
	return Record{}, nil, false
}

// prepareFlushParts freezes a reclaim estimate before launching the disk job.
// The coordinator excludes busy sources from merges, and ordinary builds create
// new geometry pages. Thus an initially exclusive page stays exclusive until
// this flush retires its part. New query pins are checked on every estimate.
func (s *Store) prepareFlushParts(parts []*memoryPartState) {
	s.indexMu.Lock()
	defer s.indexMu.Unlock()
	for _, state := range parts {
		state.busy = true
		state.flushPageBytes, state.flushPages = 0, 0
		for _, page := range state.part.pages {
			if s.pageOwners[page] == 1 {
				state.flushPageBytes += page.bytes
				state.flushPages++
			}
		}
		state.flushReclaimCached = true
	}
}

// markFallbackFlush prevents an expired part from waiting forever when Head
// builds repeatedly go directly to disk and cannot enlarge the memory batch.
// Only this exceptional path sets the per-part signal; ordinary admission
// pressure still gathers frozen inputs. Retiring the part removes the signal.
func (s *Store) markFallbackFlush() {
	s.indexMu.Lock()
	defer s.indexMu.Unlock()
	now := time.Now()
	for _, state := range s.parts {
		if !state.busy && (s.draining || !now.Before(state.part.oldest.Add(s.opts.FlushInterval))) {
			state.flushAfterFallback = true
		}
	}
}

// Return only memory which publication can currently release. The busy flush
// sources use a cached lower bound instead of probing every scan page on each
// commit group. Query pins and global metadata capacity are always checked live.
// This is a scheduling forecast, never a deduction from admission accounting.
func (s *Store) releasableParts(parts []*memoryPartState) int {
	s.indexMu.RLock()
	defer s.indexMu.RUnlock()
	n, pages := 0, 0
	for _, state := range parts {
		if state.readers != 0 {
			continue
		}
		n += memoryPartStateBytes + state.part.indexBytes
		if state.busy && state.flushReclaimCached {
			n += state.flushPageBytes
			pages += state.flushPages
			continue
		}
		for _, page := range state.part.pages {
			// Live generations normally have disjoint pages. Sharing with a
			// retired reader must prevent reclamation. A manually shared live
			// page is conservatively excluded rather than building a new map
			// proportional to the scan count on every scheduler pass.
			if s.pageOwners[page] == 1 {
				n += page.bytes
				pages++
			}
		}
	}
	if pages != 0 && pages == len(s.pageOwners) {
		n += s.pageOwnerSlots * memoryPageOwnerBytes
	}
	if len(parts) != 0 && len(parts) == len(s.parts) {
		n += cap(s.parts) * memoryPartSlotBytes
	}
	return n
}

func (s *Store) inFlightReclaim() int {
	n := 0
	for _, job := range s.jobs {
		if job.kind == flushParts {
			// Prepared flush parts require only one reader-count check each.
			n += s.releasableParts(job.parts)
		}
	}
	return n
}

// A single disk flush gathers the output of the other builders. The exceptional
// oversized-Head and query-pinned fallback paths share this same limit.
func (s *Store) flushRunning() bool {
	for _, job := range s.jobs {
		if job.kind == flushParts || job.flushing {
			return true
		}
	}
	return false
}

func (s *Store) headBuildReady(now time.Time, forced bool) bool {
	return s.ready.length > 0 && (forced || s.draining || s.readyRows >= 512 ||
		s.readyBytes >= max(1, min(16<<20, s.opts.HeadBytes/16)) ||
		!now.Before(s.readySince.Add(10*time.Millisecond)) ||
		!now.Before(s.ready.first.born.Add(s.opts.FlushInterval)))
}

// Keep whole parts together while respecting both row and cursor workspace.
// A near-full batch avoids waiting forever for an exact fit at the row limit.
func (s *Store) selectFlushBatch(available []*memoryPartState) ([]*memoryPartState, bool) {
	slices.SortFunc(available, func(a, b *memoryPartState) int { return a.part.oldest.Compare(b.part.oldest) })
	rowLimit, partLimit := max(1, s.storage.workBytes/128), max(1, s.storage.workBytes/512)
	// At a full Head, releasing at most 3/8 leaves enough resident work to
	// continue reclaiming above the 60% low-water mark without tiny disk batches.
	payloadLimit := max(1, min(96<<20, s.opts.HeadBytes/8*3))
	rows, payload, end := 0, 0, 0
	full := false
	for _, p := range available {
		if rows > 0 && (rows+p.part.count() > rowLimit || end >= partLimit || payload+p.part.sourceBytes > payloadLimit) {
			full = true
			break
		}
		rows += p.part.count()
		payload += p.part.sourceBytes
		end++
		// The first oversized part remains whole; later parts must fit before
		// selection so one publication cannot retain most of the Head.
		if payload >= payloadLimit {
			full = true
			break
		}
	}
	full = full || rows >= (rowLimit*7+7)/8
	return available[:end], full
}

func (s *Store) startWork() {
	if s.maintenanceFailed {
		return
	}
	// A completed build whose source is still query-pinned keeps its reserved
	// slot until it can flush. Never let two such continuations bypass the cap.
	if !s.flushRunning() {
		var pending *maintenanceJob
		for _, job := range s.jobs {
			if job.pendingPart != nil {
				pending = job
				break
			}
		}
		preferExpiredPart := false
		if pending != nil && len(s.jobs) < s.opts.BackgroundConcurrency {
			now := time.Now()
			for _, state := range s.parts {
				if !state.busy && state.flushAfterFallback && (s.draining || !now.Before(state.part.oldest.Add(s.opts.FlushInterval))) {
					preferExpiredPart = true
					break
				}
			}
		}
		// A chain of pending continuations must leave an available worker
		// slot to the expired part marked by their fallback. If every slot is
		// reserved, resume a continuation so there is still work to complete.
		if pending != nil && !preferExpiredPart {
			part := pending.pendingPart
			pending.pendingPart = nil
			s.flushBuiltHead(pending, part)
		}
	}
	high, target := s.opts.HeadBytes-s.opts.HeadBytes/4, s.opts.HeadBytes/5*3
	pressured := s.pressure
	if s.usedHeadBytes() >= high || pressured {
		s.reclaiming = true
		s.indexMu.Lock()
		for n := range s.hot {
			s.dropHot(n)
		}
		s.indexMu.Unlock()
	}
	s.pressure = false
	if s.usedHeadBytes() <= target && !pressured {
		s.reclaiming = false
	}
	for len(s.jobs) < s.opts.BackgroundConcurrency {
		projected := s.usedHeadBytes() - s.inFlightReclaim()
		reclaim := s.reclaiming && projected > target
		flushing, building, compacting := s.flushRunning(), false, false
		for _, job := range s.jobs {
			building = building || job.kind == buildHead
			compacting = compacting || job.kind == compactDisk
		}
		var available []*memoryPartState
		due := s.draining
		fallbackDue := false
		now := time.Now()
		for _, p := range s.parts {
			if p.busy {
				continue
			}
			available = append(available, p)
			if s.draining || !now.Before(p.part.oldest.Add(s.opts.FlushInterval)) {
				due = true
				fallbackDue = fallbackDue || p.flushAfterFallback
			}
		}
		if !flushing && len(available) > 0 && (reclaim || pressured || due) {
			batch, full := s.selectFlushBatch(available)
			// Expired parts still gather already-frozen or building Head data.
			// Otherwise a busy compactor turns each small completed build into
			// its own disk part. Full batches never wait; low traffic and drain
			// flush the final partial batch as soon as those sources run out.
			sourcesPending := s.ready.length != 0 || building
			stalled := (reclaim || pressured) && s.ready.length == 0 && !building &&
				(s.oldest == nil || projected-target <= s.releasableParts(available) || pressured && len(s.jobs) == 0)
			if full || due && (!sourcesPending || fallbackDue) || stalled {
				job := &maintenanceJob{kind: flushParts, parts: batch, window: s.window}
				s.prepareFlushParts(batch)
				s.launch(job, func() maintenanceResult {
					parts := make([]*memoryPart, len(batch))
					for i, p := range batch {
						parts[i] = p.part
					}
					started := time.Now()
					err := s.storage.flushMemoryParts(parts, job.window)
					if s.metrics != nil {
						s.metrics.checkpoint.Observe(time.Since(started).Seconds())
					}
					return maintenanceResult{job: job, persisted: true, err: err}
				})
				continue
			}
		}
		if reclaim || pressured {
			// Frozen and currently building chunks can satisfy the remaining
			// deficit once converted to parts. Do not freeze them a second time.
			potential := s.frozenBytes + s.releasableParts(available)
			deficit := projected - target - potential
			s.indexMu.Lock()
			for deficit > 0 && s.oldest != nil {
				c := s.oldest
				deficit -= c.charge
				s.freeze(c)
			}
			// Admission can need more space even below the normal low-water
			// mark. Ensure waitForHead has work to await, rather than just a timer.
			if pressured && s.ready.length == 0 && !building && !flushing && s.oldest != nil {
				s.freeze(s.oldest)
			}
			s.indexMu.Unlock()
		}
		if s.ready.length > 0 {
			// An existing flush already gives admission a completion to await.
			// Let the other worker gather a real batch instead of turning every
			// pressured commit group into another tiny immutable part.
			if s.headBuildReady(now, (reclaim || pressured) && !flushing) && s.startHeadBuild() {
				continue
			}
			// Do not spend the worker on an optional merge while a small Head
			// batch is gathering for its next timer wakeup.
			break
		}
		if !reclaim && !pressured && !s.draining && !flushing {
			minimum := 4
			if !now.Before(s.lastWrite.Add(100 * time.Millisecond)) {
				minimum = 2
			}
			if len(available) >= minimum {
				slices.SortFunc(available, func(a, b *memoryPartState) int { return a.part.bytes - b.part.bytes })
				var batch []*memoryPartState
				for first := 0; first+minimum <= len(available); first++ {
					workspace, payload := 0, 0
					payloadLimit := max(1, min(32<<20, s.opts.HeadBytes/8))
					end := first
					for end < len(available) && end-first < 8 {
						p := available[end].part
						need := 2*p.indexBytes + 8*p.count() + 64*len(p.pages)
						if p.bytes > 4*available[first].part.bytes || workspace+need > s.storage.workBytes || payload+p.sourceBytes > payloadLimit {
							break
						}
						workspace += need
						payload += p.sourceBytes
						end++
					}
					if end-first >= minimum {
						batch = available[first:end]
						break
					}
				}
				if len(batch) > 0 {
					job := &maintenanceJob{kind: mergeParts, parts: batch, window: s.window}
					for _, p := range batch {
						p.busy = true
					}
					s.launch(job, func() maintenanceResult {
						parts := make([]*memoryPart, len(batch))
						for i, p := range batch {
							parts[i] = p.part
						}
						p := mergeMemoryPartsMeasured(parts, func(stage string, started time.Time) { s.metrics.observeStorageStage("memory_merge", stage, started) })
						return maintenanceResult{job: job, part: p}
					})
					continue
				}
			}
		}
		if s.compact && !compacting && (!reclaim || len(s.jobs) == 0) {
			s.compact = false
			job := &maintenanceJob{kind: compactDisk, window: s.window}
			s.launch(job, func() maintenanceResult {
				did, err := s.storage.compactWindow(job.window)
				return maintenanceResult{job: job, compacted: did, err: err}
			})
			continue
		}
		break
	}
	s.reportHead()
}

func (s *Store) launch(job *maintenanceJob, run func() maintenanceResult) {
	s.jobs = append(s.jobs, job)
	go func() { s.maintenance <- run() }()
}

func (s *Store) startHeadBuild() bool {
	job := &maintenanceJob{kind: buildHead, window: s.window}
	base := estimateMemoryPartBytes(nil)
	reserved, total := base, 0
	sourceBytes, sourceLimit := 0, max(1, min(16<<20, s.opts.HeadBytes/16))
	raw := false
	var oldest time.Time
	for s.ready.first != nil && len(job.chunks) < 4096 {
		c := s.ready.first
		need := 0
		_ = c.each(func(k headKey) error {
			need += estimateMemoryPartBytes([]residentRow{{k.lsn, s.resident[k.lsn]}}) - base
			return nil
		})
		// Scan geometry is borrowed and absent from the scratch estimate, but
		// its lifetime still controls how much Head a whole part can pin.
		if total > 0 && (reserved+need > s.storage.workBytes || sourceBytes+c.charge > sourceLimit) {
			break
		}
		if total == 0 && reserved+need > s.storage.workBytes {
			if s.flushRunning() {
				return false
			}
			raw = true
			job.flushing = true
		}
		reserved += need
		sourceBytes += c.charge
		total += c.count
		s.ready.remove(c)
		s.readyRows -= c.count
		s.readyBytes -= c.charge
		if s.ready.first == nil {
			s.readySince = time.Time{}
		} else {
			s.readySince = s.ready.first.readyAt
		}
		job.chunks = append(job.chunks, c)
		if oldest.IsZero() || c.born.Before(oldest) {
			oldest = c.born
		}
		if c.window < job.window {
			s.compact = true
		}
		if raw {
			break
		}
	}
	// Capture once into exact storage. No per-chunk temporary slices or
	// geometric append growth compete with the worker's reserved workspace.
	rows := make([]residentRow, 0, total)
	for _, c := range job.chunks {
		_ = c.each(func(k headKey) error {
			rows = append(rows, residentRow{k.lsn, s.resident[k.lsn]})
			return nil
		})
	}
	if raw {
		s.markFallbackFlush()
	}
	s.launch(job, func() maintenanceResult {
		if raw {
			err := s.storage.flushResident(rows, job.window)
			return maintenanceResult{job: job, persisted: true, err: err}
		}
		part := buildMemoryPartMeasured(rows, oldest, func(stage string, started time.Time) { s.metrics.observeStorageStage("memory_build", stage, started) })
		return maintenanceResult{job: job, part: part}
	})
	return true
}

// The job already owns a worker slot and its immutable source Head. Keep that
// ownership across the disk continuation, including when it waited for a flush.
func (s *Store) flushBuiltHead(job *maintenanceJob, part *memoryPart) {
	job.flushing = true
	go func() {
		err := s.storage.flushMemoryParts([]*memoryPart{part}, job.window)
		s.maintenance <- maintenanceResult{job: job, persisted: true, err: err}
	}()
}

func (s *Store) removeHeadChunks(chunks []*headChunk, cache bool) {
	for _, c := range chunks {
		if s.metrics != nil {
			if c.unflushedPrev == nil {
				s.oldestUnflushed = c.unflushedNext
			} else {
				c.unflushedPrev.unflushedNext = c.unflushedNext
			}
			if c.unflushedNext == nil {
				s.newestUnflushed = c.unflushedPrev
			} else {
				c.unflushedNext.unflushedPrev = c.unflushedPrev
			}
		}
		_ = c.each(func(k headKey) error {
			if cache && c.owner.lastRead == k.lsn && c.owner.latestLSN == k.lsn && s.keepHot(k.lsn) {
				return nil
			}
			s.evictResident(k.lsn)
			return nil
		})
		if c.newer != nil {
			c.newer.older = c.older
		} else {
			c.owner.head = c.older
		}
		if c.older != nil {
			c.older.newer = c.newer
		}
		s.frozenBytes -= c.charge
	}
}

func (s *Store) finishWork(result maintenanceResult) {
	job := result.job
	if result.err != nil {
		// Waiting continuations have no goroutine left to report completion.
		// Drop their temporary output on failure while retaining the source Head.
		s.jobs = slices.DeleteFunc(s.jobs, func(j *maintenanceJob) bool {
			if j == job || j.pendingPart != nil {
				j.pendingPart = nil
				return true
			}
			return false
		})
		s.maintenanceFailed = true
		s.fail(result.err)
		s.reportHead()
		return
	}
	if s.maintenanceFailed {
		// Other workers can complete after the first failure. Their source
		// remains visible, and no new fallback continuation may be launched.
		s.jobs = slices.DeleteFunc(s.jobs, func(j *maintenanceJob) bool { return j == job })
		s.reportHead()
		return
	}
	s.indexMu.Lock()
	flushed := 0
	switch job.kind {
	case buildHead:
		if !result.persisted {
			delta := s.partAddCharge(result.part)
			for _, c := range job.chunks {
				delta -= c.charge
				_ = c.each(func(k headKey) error {
					if pin := s.pinned[k.lsn]; pin != nil {
						delta += residentCharge(s.resident[k.lsn])
					}
					return nil
				})
			}
			if s.usedHeadBytes()+delta > s.opts.HeadBytes {
				// The new allocations fit this job's reserved workspace, but
				// queries may still retain its source rows. Publish directly
				// while keeping those rows visible and charged.
				s.indexMu.Unlock()
				s.markFallbackFlush()
				if s.flushRunning() {
					job.pendingPart = result.part
				} else {
					s.flushBuiltHead(job, result.part)
				}
				return
			}
			s.ownPart(result.part, len(job.chunks))
		}
		s.removeHeadChunks(job.chunks, result.persisted)
		if result.persisted {
			flushed = len(job.chunks)
		}
	case mergeParts:
		// Replacing indexes can temporarily retain the old generations.
		// If pinned readers exhaust the budget, discard this optional merge.
		delta := s.partAddCharge(result.part)
		chunks := 0
		for _, p := range job.parts {
			if p.readers == 0 {
				delta -= memoryPartStateBytes + p.part.indexBytes
			}
			chunks += p.chunks
		}
		if s.usedHeadBytes()+delta <= s.opts.HeadBytes {
			s.ownPart(result.part, chunks)
			for _, p := range job.parts {
				s.retirePart(p)
			}
			if s.metrics != nil {
				s.metrics.memoryMerges.Inc()
			}
		} else {
			for _, p := range job.parts {
				p.busy = false
			}
			s.reclaiming = true
		}
	case flushParts:
		for _, p := range job.parts {
			s.retirePart(p)
			flushed += p.chunks
		}
		// Retain only latest observations that were actually queried, within
		// the existing cache cap and the shared budget after publication.
		for _, p := range job.parts {
			for i := range p.part.rows {
				r := p.part.metadata(i)
				n := p.part.lsn(i)
				ss := s.summaries[r.Series]
				if ss == nil || ss.lastRead != n || ss.latestLSN != n || s.pinned[n] != nil {
					continue
				}
				r = p.part.record(i)
				if residentCharge(r)+32 > s.opts.HeadBytes-s.usedHeadBytes() {
					continue
				}
				s.resident[n] = r
				if !s.keepHot(n) {
					delete(s.resident, n)
				}
			}
		}
	}
	s.sealed = s.storage.sealedLSN()
	s.indexMu.Unlock()
	s.jobs = slices.DeleteFunc(s.jobs, func(j *maintenanceJob) bool { return j == job })
	if result.compacted {
		s.compact = true
	}
	if result.persisted {
		for _, c := range job.chunks {
			s.compact = s.compact || c.window < s.window
		}
		for _, p := range job.parts {
			s.compact = s.compact || len(p.part.windows) > 0 && p.part.windows[0].window < s.window
		}
	}
	if s.metrics != nil {
		s.metrics.flushed.Add(float64(flushed))
		if result.compacted {
			s.metrics.compacted.Inc()
		}
		s.metrics.windowsPending.Set(float64(s.storage.pendingWindows(s.window)))
	}
	s.reportHead()
}

func (s *Store) reportHead() {
	if s.metrics == nil {
		return
	}
	s.metrics.active.Set(float64(s.activeBytes))
	s.metrics.hot.Set(float64(s.hotBytes))
	s.metrics.frozen.Set(float64(s.frozenBytes + int(s.retiredBytes.Load())))
	pending := s.ready.length + s.directPending
	for _, j := range s.jobs {
		pending += len(j.chunks)
	}
	unflushed := s.activeBytes + s.frozenBytes
	var oldest time.Time
	if s.oldestUnflushed != nil {
		oldest = s.oldestUnflushed.born
	}
	for _, p := range s.parts {
		pending += p.chunks
		unflushed += p.part.bytes
		if oldest.IsZero() || p.part.oldest.Before(oldest) {
			oldest = p.part.oldest
		}
	}
	s.metrics.pending.Set(float64(pending))
	s.metrics.unflushedBytes.Set(float64(unflushed))
	stamp := float64(0)
	if !oldest.IsZero() {
		stamp = float64(oldest.UnixNano()) / 1e9
	}
	s.metrics.oldestUnflushed.Set(stamp)
	s.metrics.memoryParts.Set(float64(len(s.parts)))
	s.indexMu.RLock()
	s.metrics.memoryPartRetiredBytes.Set(float64(s.partRetiredBytes))
	s.indexMu.RUnlock()
	s.metrics.memoryPartBytes.Set(float64(s.partBytes.Load()))
	s.metrics.workers.Set(float64(len(s.jobs) + s.directPending))
	if used := s.usedHeadBytes(); used > s.highWater {
		s.highWater = used
		s.metrics.highWater.Set(float64(used))
	}
}
