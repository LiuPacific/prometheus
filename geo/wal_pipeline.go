// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"errors"
	"fmt"
	"io"
	"iter"
	"os"
	"slices"
	"strconv"
	"sync"
	"time"
	"unsafe"
)

// Charge both the ready queue and sync grouping table per lane.
// All entries refer to the original, bounded in-flight descriptors.
const walSlotControlBytes = int(unsafe.Sizeof(walSlot{})) + 4*walItemBytes

type walSyncFile interface {
	io.Writer
	Sync() error
}

// A frame's encoding and publication metadata. In page mode all frames
// in a page refer to one completion channel owned by the page.
type walSlot struct {
	next                                     *walSlot // Next publication record in this page, nil in legacy mode.
	offset, length                           int      // Immutable byte range in a shared encoding block.
	stats                                    *bufferSyncStats
	prepared                                 time.Time
	encoded                                  int // Actual bytes, visible to the coordinator only after done.
	first, number                            uint64
	seg                                      *walSegment
	file                                     walSyncFile
	buffer                                   *walBuffer
	plan                                     walPlan
	source                                   publication
	rows                                     []Record
	items                                    []*item
	dispatched, returned, completed, blocked time.Time
	syncStart, syncEnd                       time.Time
	linger                                   time.Duration
	done                                     chan struct{}
	err                                      error
}

type walLane struct {
	// Only the coordinator borrows or trims blocks.
	dormant []*walBuffer
	mu      sync.Mutex // Protects tail and reference counts, never held across I/O.
	tail    *walBuffer
	ready   chan *walSlot
	jobs    chan *walSlot
	free    chan *walBuffer
}

type walPipeline struct {
	pageWait                   time.Duration
	pageMu                     sync.Mutex // Serializes tail appends with the timer callback.
	open                       *walPage
	pages                      []walPage
	encoding                   chan *walPage
	pendingFrame               *sync.Cond
	compactFrames              bool      // Coordinator's hint from completed, ordinary frames.
	prefixReady                time.Time // Latest WAL/build completion of any earlier group.
	sealed                     chan *walPage
	pool                       walBlockPool
	rows                       walRowCache
	disk                       *disk
	writers                    []walLane
	batches, limit             int
	workers                    sync.WaitGroup
	ring                       []walSlot
	head, count                int
	waiting                    map[string]itemQueue
	defining                   map[string]bool
	assigned                   uint64
	segment                    *walSegment
	files                      []*os.File
	nextSlot                   uint64
	segmentBytes, segmentLimit int64
	beforeSync                 func(uint64) error
	beforeFrame                func(uint64)
	traceSync                  func(walSyncCoverage)
}

// Each independently checksummed frame carries one commit group. Direct
// publications have no L0. Zero pages denotes the older frame transport.
type walSyncCoverage struct {
	firstLSN                uint64
	pages, groups, l0, rows int
}

func newWALPipeline(d *disk, o StoreOptions) *walPipeline {
	p := &walPipeline{
		pageWait: o.WALPageWait,
		rows:     walRowCache{limit: o.groupCache()/4 + o.walRowExtra()},
		disk:     d, assigned: d.last,
		waiting: make(map[string]itemQueue), defining: make(map[string]bool),
		segmentLimit: int64(o.WALSegmentBytes),
		writers:      make([]walLane, o.WALWriters),
		batches:      o.WALSyncBatches, limit: o.WALSyncBytes,
	}
	perLane := o.WALBuffers / o.WALWriters
	maxPerLane := max(perLane, o.WALMaxBuffers/o.WALWriters)
	if p.pageWait > 0 {
		p.pages = make([]walPage, maxPerLane)
		p.sealed = make(chan *walPage, maxPerLane)
		if o.ParallelParts {
			p.encoding = make(chan *walPage, maxPerLane)
			p.pendingFrame = sync.NewCond(&p.pageMu)
			p.workers.Go(p.runPageEncoder)
		}
	} else {
		p.ring = make([]walSlot, o.WALInflightGroups)
		maxPerLane = max(perLane, min(maxPerLane, len(p.ring)))
	}
	p.pool = walBlockPool{initial: perLane, count: perLane, size: o.WALBufferBytes}
	for i := range p.writers {
		w := &p.writers[i]
		if p.pages == nil {
			w.jobs = make(chan *walSlot, perLane)
			w.ready = make(chan *walSlot, len(p.ring))
		}
		w.free = make(chan *walBuffer, maxPerLane)
		w.dormant = make([]*walBuffer, 0, maxPerLane-perLane)
		for j := range perLane {
			buf := newWALBuffer(o.WALBufferBytes, i, j, d.metrics)
			w.free <- &buf
		}
		if m := d.metrics; m != nil {
			key := strconv.Itoa(i)
			m.walWriterSyncs.WithLabelValues(key)
			m.writerFrames.WithLabelValues(key)
			m.writerRows.WithLabelValues(key)
			m.writerBytes.WithLabelValues(key)
			m.writerSeconds.WithLabelValues(key)
			m.walFailures.WithLabelValues(key)
		}
		if p.pageWait > 0 {
			p.workers.Go(p.runPageWriter)
			continue
		}
		p.workers.Go(func() { p.runEncoder(i) })
		p.workers.Go(func() { p.runWriter(i) })
	}
	return p
}

// Encoding a frame that fits in a single physical block does not touch
// the file. Overlap that work with a previous sync on the same lane.
// Streaming oversized observations and every file write stay on the
// single ordered writer. Both channels carry already admitted slots.
func (p *walPipeline) runEncoder(id int) {
	lane := &p.writers[id]
	defer close(lane.ready)
	for h := range lane.jobs {
		start := time.Now()
		if h.plan.bytes <= len(h.buffer.data) {
			h.err = h.buffer.encode(nil, h.plan, h.first, h.number, p.disk.storeID, h.seg.number, len(p.writers), h.rows)
		}
		lane.queueFrame(h)
		h.prepared = time.Now()
		if m := p.disk.metrics; m != nil {
			m.wait.WithLabelValues("wal_encoder").Observe(start.Sub(h.dispatched).Seconds())
			if h.plan.bytes <= len(h.buffer.data) {
				m.observeStorageStageDuration("wal", "encode", h.prepared.Sub(start))
			}
		}
		lane.ready <- h
	}
}

// A lane has one encoder. Pack an already encoded frame into the unused
// suffix of a queued block only under pressure. This frees its scratch
// block for the next group even while the writer is blocked in Sync.
// Each frame remains independently checksummed, written and published.
func (w *walLane) queueFrame(h *walSlot) {
	b := h.buffer
	if h.err != nil || h.plan.bytes > len(b.data) {
		b.refs = 1 // The writer needs an exclusive block to stream.
		return
	}
	h.length = b.used
	b.observePeak(h.length)
	w.mu.Lock()
	dst := w.tail
	if dst == nil || len(w.ready) == 0 || len(w.free) > 0 || h.length > len(dst.data)-dst.used {
		b.refs = 1
		w.tail = b
		w.mu.Unlock()
		return
	}
	// Pin before dropping the lock. Only this encoder advances used,
	// while the writer sees just the previously published slices.
	dst.refs++
	h.buffer, h.offset = dst, dst.used
	dst.used += h.length
	w.mu.Unlock()
	copy(dst.data[h.offset:dst.used], b.data[:h.length])
	dst.observePeak(dst.used)
	b.used = 0
	w.free <- b
}

func (w *walLane) releaseBlock(b *walBuffer) {
	w.mu.Lock()
	b.refs--
	last := b.refs == 0
	if last && w.tail == b {
		w.tail = nil
	}
	w.mu.Unlock()
	if last {
		b.used = 0
		b.file = nil
		w.free <- b
	}
}

// A ready frame has an exact length. A streamed frame does not shrink.
func (h *walSlot) readyBytes() int {
	if h.length > 0 {
		return h.length
	}
	return h.plan.bytes
}

func (p *walPipeline) runWriter(id int) {
	w := &p.writers[id]
	slots := make([]*walSlot, min(p.batches, len(p.ring)))
	var next *walSlot
	var failure error
	for {
		if next == nil {
			next = <-w.ready
		}
		if next == nil {
			return
		}
		// Pull only work which is already ready. After returning a block
		// another group may use it while this lane encodes the next frame.
		// The sync has separate byte and frame limits, even with one block.
		seg := next.seg
		n, encoded := 0, 0
		for next != nil {
			h := next
			next = nil
			slots[n] = h
			n++
			if failure == nil {
				failure = p.write(h, h.length)
			}
			b := h.buffer
			h.stats, h.buffer = b.stats, nil
			w.releaseBlock(b)
			h.returned = time.Now()
			encoded += h.encoded
			if failure != nil || n == len(slots) || encoded >= p.limit {
				break
			}
			select {
			case next = <-w.ready:
			default:
			}
			// Leave any frame exceeding the target for a fresh sync.
			if next != nil && (next.seg != seg || next.readyBytes() > p.limit-encoded) {
				break
			}
		}
		failure = p.finishSync(id, slots[:n], failure)
	}
}

// Complete the entire prefix together. A failed write or sync poisons the
// lane, including all later work, even if some bytes reached the file.
func (p *walPipeline) finishSync(id int, slots []*walSlot, failure error) error {
	if failure == nil {
		failure = p.syncGroup(id, slots[0], 0, slices.Values(slots))
	}
	completed := time.Now()
	for _, h := range slots {
		if failure != nil && p.disk.metrics != nil {
			p.disk.metrics.walFailures.WithLabelValues(strconv.Itoa(id)).Inc()
		}
		h.err, h.completed = failure, completed
		close(h.done)
	}
	clear(slots)
	return failure
}

func (p *walPipeline) write(h *walSlot, length int) error {
	started := time.Now()
	if m := p.disk.metrics; m != nil {
		m.writerWait.Observe(started.Sub(h.prepared).Seconds())
		m.wait.WithLabelValues("wal_writer").Observe(started.Sub(h.prepared).Seconds())
	}
	if h.err != nil {
		return h.err
	}
	if length > 0 {
		end := h.offset + length
		n, err := h.file.Write(h.buffer.data[h.offset:end:end])
		if err != nil {
			return err
		}
		if n != length {
			return io.ErrShortWrite
		}
		h.encoded = n
	} else {
		if err := h.buffer.encode(h.file, h.plan, h.first, h.number, p.disk.storeID, h.seg.number, len(p.writers), h.rows); err != nil {
			return err
		}
		if err := h.buffer.flush(); err != nil {
			return err
		}
		h.encoded = h.buffer.written
	}
	if m := p.disk.metrics; m != nil {
		m.walWrite.Observe(time.Since(started).Seconds())
		m.walBytes.Add(float64(h.encoded))
	}
	return nil
}

func (p *walPipeline) syncGroup(id int, first *walSlot, pages int, slots iter.Seq[*walSlot]) error {
	if p.beforeSync != nil {
		if err := p.beforeSync(first.first); err != nil {
			return err
		}
	}
	start := time.Now()
	err := first.file.Sync()
	if m := p.disk.metrics; m != nil {
		end := time.Now()
		elapsed := end.Sub(start).Seconds()
		m.walSync.Observe(elapsed)
		m.wait.WithLabelValues("wal_sync").Observe(elapsed)
		m.writerSeconds.WithLabelValues(strconv.Itoa(id)).Add(elapsed)
		if err == nil {
			size, distinct := 0, 0
			coverage := walSyncCoverage{firstLSN: first.first, pages: pages}
			for h := range slots {
				h.syncStart, h.syncEnd = start, end
				coverage.groups++
				if h.source.build.job != nil {
					coverage.l0++
				}
				if h.stats.first != first.first {
					h.stats.first = first.first
					distinct++
				}
				size += h.encoded
				m.walEncodingInput.Add(float64(h.plan.bytes))
				coverage.rows += len(h.rows)
				actual := h.plan
				actual.bytes = h.encoded
				h.stats.synced(m, actual)
				if h.offset > 0 {
					m.walPackedFrames.Inc()
					m.walPackedBytes.Add(float64(h.encoded))
				}
			}
			m.synced(id, distinct, coverage.groups, size, coverage.rows)
			m.syncL0.Observe(float64(coverage.l0))
			if pages > 0 {
				m.syncPages.Observe(float64(pages))
			}
			if p.traceSync != nil {
				p.traceSync(coverage)
			}
		}
	}
	return err
}

func (p *walPipeline) closeFiles() error {
	var err error
	for _, f := range p.files {
		err = errors.Join(err, f.Close())
	}
	p.files = nil
	return err
}

func (p *walPipeline) close(s *Store) {
	p.drain(s)
	if p.pages != nil {
		p.stopPageWorkers()
	} else {
		for i := range p.writers {
			close(p.writers[i].jobs)
		}
	}
	p.workers.Wait()
	if err := p.closeFiles(); err != nil {
		s.fail(err)
	}
}

// Rotation waits for the old writers only. An already durable but blocked
// publication keeps its original position, even across a segment boundary.
func (p *walPipeline) openSegment(s *Store) error {
	start := time.Now()
	p.flushPage("rotation")
	for j := range p.count {
		h := p.at(j)
		if h.seg != p.segment {
			continue
		}
		for {
			select {
			case <-h.done:
				if h.err != nil {
					return h.err
				}
			case r := <-s.maintenance:
				s.finishWork(r)
				continue
			}
			break
		}
	}
	if err := p.closeFiles(); err != nil {
		return err
	}
	seg, files, err := s.storage.activateSegment(p.assigned+1, s.opts)
	if err != nil {
		return err
	}
	p.segment, p.files = seg, files
	p.segmentBytes, p.nextSlot = 0, 0
	if s.metrics != nil {
		s.metrics.observeStorageStage("wal", "rotate", start)
		s.metrics.observeWait("wal_rotate", start)
		s.metrics.walSegment.WithLabelValues("rotate").Observe(time.Since(start).Seconds())
	}
	return nil
}

func (s *Store) assignedLSN() uint64 {
	if s.pipeline != nil {
		return s.pipeline.assigned
	}
	return s.last
}

// An independent series may bypass a blocked key. For a known series only
// strictly increasing times may run ahead of its durable visible prefix.
func (p *walPipeline) deferDependency(ss *seriesSummary, i *item) bool {
	name := i.record.Series
	if ss == nil {
		if !p.defining[name] {
			return false
		}
	} else if ss.pendingRows == 0 || i.record.Time > max(ss.pendingMax, ss.maxTime) && p.waiting[name].first == nil {
		return false
	}
	q := p.waiting[name]
	q.push(i)
	p.waiting[name] = q
	return true
}

func (p *walPipeline) track(h *walSlot) {
	for _, it := range h.items {
		if !it.fresh {
			continue
		}
		if it.batch.replayExtra > 0 {
			it.batch.replaySegment = h.seg.number
		}
		r := &it.record
		if it.summary == nil {
			p.defining[r.Series] = true
			continue
		}
		ss := it.summary
		if ss.pendingRows == 0 || r.Time > ss.pendingMax {
			ss.pendingMax = r.Time
		}
		ss.pendingRows++
	}
}

func (p *walPipeline) untrack(s *Store, h *walSlot) {
	var resumed itemQueue
	for _, it := range h.items {
		if !it.fresh {
			continue
		}
		r := &it.record
		if it.summary == nil {
			delete(p.defining, r.Series)
		} else {
			ss := it.summary
			ss.pendingRows--
			if ss.pendingRows > 0 {
				continue
			}
		}
		if len(p.waiting) > 0 {
			if items := p.waiting[r.Series]; items.first != nil {
				resumed.join(items)
				delete(p.waiting, r.Series)
			}
		}
	}
	if resumed.first != nil {
		resumed.join(s.carry)
		s.carry = resumed
	}
}

func (p *walPipeline) submit(s *Store, g *commitGroup) {
	defer g.reset()
	if len(g.fresh) == 0 {
		s.complete(g.items, nil)
		return
	}
	if err := p.dispatch(s, g); err != nil {
		if !errors.Is(err, ErrBusy) && !errors.Is(err, ErrTooLarge) {
			s.fail(err)
		}
		s.complete(g.items, err)
	}
}

func (p *walPipeline) dispatch(s *Store, g *commitGroup) error {
	// Do not hold a new reservation while a full worker queue prevents
	// publication of an earlier, already durable prefix.
	for s.builders != nil && len(s.builders.jobs) == cap(s.builders.jobs) {
		p.retireReady(s)
		if s.failure != nil {
			return s.failure
		}
		if len(s.builders.jobs) == cap(s.builders.jobs) {
			s.advanceWork()
		}
	}
	if p.segment == nil || p.segmentBytes >= p.segmentLimit {
		if err := p.openSegment(s); err != nil {
			return err
		}
	}
	lane := int(p.nextSlot % uint64(len(p.writers)))
	w := &p.writers[lane]
	start := time.Now()
	var stall time.Time
	if p.pages != nil {
		for !p.hasPageSpace(g.plan.bytes) {
			p.retireReady(s)
			if s.failure != nil {
				return s.failure
			}
			if p.hasPageSpace(g.plan.bytes) {
				break
			}
			if time.Since(g.items[0].waitStart(start)) >= time.Second {
				return ErrBusy
			}
			since := time.Now()
			s.advanceWork()
			s.metrics.observeWait("wal_buffer", since)
		}
	}
	for p.pages == nil && (p.count == len(p.ring) || len(w.free) == 0) {
		p.retireReady(s)
		if s.failure != nil {
			return s.failure
		}
		if p.count < len(p.ring) && len(w.free) != 0 {
			break
		}
		if time.Since(g.items[0].waitStart(start)) >= time.Second {
			return ErrBusy
		}
		if stall.IsZero() {
			stall = time.Now()
		}
		resource := "wal_groups"
		if p.count < len(p.ring) {
			resource = "wal_buffer"
			select {
			case buf := <-w.free:
				w.free <- buf
			case <-p.firstDone():
			case r := <-s.maintenance:
				s.finishWork(r)
			case <-time.After(10 * time.Millisecond):
			}
		} else {
			s.advanceWork()
		}
		s.metrics.observeWait(resource, stall)
		stall = time.Time{}
	}
	if s.metrics != nil && p.pageWait == 0 {
		s.metrics.freeWait.Observe(time.Since(start).Seconds())
	}
	plan, err := s.reservePrefix(g)
	if err != nil {
		return err
	}
	if len(g.fresh) == 0 {
		s.complete(g.items, nil)
		return nil
	}
	var h *walSlot
	var buf *walBuffer
	var done chan struct{}
	if p.pages != nil {
		h = new(walSlot)
	} else {
		h = &p.ring[(p.head+p.count)%len(p.ring)]
		buf = p.acquireBlock(s, lane)
		done = make(chan struct{})
	}
	*h = walSlot{
		first: p.assigned + 1, number: p.nextSlot, seg: p.segment, file: p.files[lane],
		plan: g.plan, buffer: buf, done: done, source: plan,
		items: make([]*item, len(g.items)), dispatched: time.Now(), linger: g.linger,
	}
	planned := h.source.index + h.source.private
	copy(h.items, g.items)
	rows, unused, moved := g.takeWALRows(h.first)
	h.rows = rows
	if unused > 0 {
		h.source.private -= unused
		s.budget.take(inflightStage, -unused)
	}
	p.track(h)
	if job := h.source.build.job; job != nil {
		job.items, job.rows = h.items, h.rows
		job.done = make(chan struct{})
		s.builders.jobs <- job
	}
	p.nextSlot++
	p.segmentBytes += int64(h.plan.bytes)
	p.assigned += uint64(len(h.rows))
	if m := s.metrics; m != nil {
		action := "copied"
		if moved {
			action = "transferred"
		}
		m.walRowStorage.WithLabelValues(action).Add(float64(len(h.rows)))
		m.dispatchDuration.Observe(h.dispatched.Sub(h.plan.sealed).Seconds())
		m.observeDispatch(planned, h.source.index+h.source.private, h.source.retained)
	}
	if p.pages != nil {
		p.appendPage(s, h)
	} else {
		p.count++
		w.jobs <- h
	}
	return nil
}

// Suppress an already-consumed notification while A is full. Maintenance
// and new independent writes can still wake the loop.
func (p *walPipeline) firstDone() <-chan struct{} {
	if p == nil || p.count == 0 || !p.at(0).blocked.IsZero() {
		return nil
	}
	h := p.at(0)
	if job := h.source.build.job; job != nil {
		select {
		case <-h.done:
			return job.done
		default:
		}
	}
	return h.done
}

func (p *walPipeline) retireReady(s *Store) {
	for p.count != 0 {
		h := p.at(0)
		select {
		case <-h.done:
		default:
			return
		}
		job := h.source.build.job
		completed := h.completed
		if job != nil {
			select {
			case <-job.done:
			default:
				return
			}
			if job.finished.After(completed) {
				completed = job.finished
			}
			if m := s.metrics; m != nil {
				m.observeStorageStageDuration("l0", "wal_overlap", max(0, min(job.finished.Sub(job.started), h.completed.Sub(job.started))))
				if !h.syncEnd.IsZero() {
					begin := max(time.Duration(0), h.syncStart.Sub(job.started))
					end := min(job.finished.Sub(job.started), h.syncEnd.Sub(job.started))
					m.observeStorageStageDuration("l0", "sync_overlap", max(0, end-begin))
					m.observeStorageStageDuration("l0", "after_sync", max(0, job.finished.Sub(h.syncEnd)))
				}
			}
		}
		ready := time.Now()
		synced := h.err == nil
		if m := s.metrics; m != nil {
			if h.blocked.IsZero() {
				// The earliest possible ordered retirement is the maximum
				// completion of this group and every predecessor. Isolate
				// that dependency from scheduling and publication work.
				if job != nil {
					m.observeStorageStageDuration("l0", "predecessor", max(0, p.prefixReady.Sub(completed)))
				}
				if completed.After(p.prefixReady) {
					p.prefixReady = completed
				}
				elapsed := ready.Sub(completed).Seconds()
				m.walPredecessor.Observe(elapsed)
				m.wait.WithLabelValues("publication").Observe(elapsed)
			}
		}
		switch {
		case s.failure != nil:
			h.err = s.failure
		case h.err != nil:
			h.err = fmt.Errorf("write Geo WAL from LSN %d: %w", h.first, h.err)
		case job != nil && job.err != nil:
			h.err = fmt.Errorf("build Geo L0 from LSN %d: %w", h.first, job.err)
		case h.first != p.disk.last+1 || h.first != s.last+1:
			h.err = errors.New("non-contiguous Geo WAL publication")
		case !s.opts.ParallelParts && !s.takeActive(&h.source, nil):
			if h.blocked.IsZero() {
				h.blocked = ready
			}
			s.pressure = true
			return
		default:
			p.observeFrameSize(h.plan.bytes, h.encoded, s.opts.WALBufferBytes)
			if h.seg == p.segment {
				p.segmentBytes -= int64(h.plan.bytes - h.encoded)
			}
			p.disk.recordGroup(h.seg, h.first, h.rows, int64(h.encoded))
			h.err = s.publish(h.source, h.rows)
			h.source.index = 0
		}
		if h.err != nil {
			if job != nil {
				s.discardPart(job)
			}
			if m := s.metrics; m != nil && synced {
				m.syncedPending.Sub(float64(len(h.rows)))
				m.syncedFailed.Add(float64(len(h.rows)))
			}
			s.fail(h.err)
		}
		if m := s.metrics; m != nil && !h.blocked.IsZero() {
			elapsed := ready.Sub(h.blocked).Seconds()
			m.headWait.Observe(elapsed)
			m.wait.WithLabelValues("active").Observe(elapsed)
		}
		if m := s.metrics; m != nil && h.err == nil {
			m.walReturn.Observe(time.Since(h.returned).Seconds())
		}
		p.untrack(s, h)
		p.rows.put(h.rows)
		b := s.budget
		b.mu.Lock()
		b.movable[inflightStage] -= h.source.index
		b.private(inflightStage, -h.source.index-h.source.private)
		b.commit(inflightStage)
		b.mu.Unlock()
		s.complete(h.items, h.err)
		if s.metrics != nil && p.count == 1 {
			// The final group may be a direct publication with no
			// background handoff to trigger a later sample.
			s.metrics.lastObservation = time.Time{}
		}
		p.retireFrame()
		*h = walSlot{}
	}
}

func (p *walPipeline) drain(s *Store) {
	p.flushPage("close")
	for p.count > 0 {
		p.retireReady(s)
		if p.count > 0 {
			s.advanceWork()
		}
	}
}
