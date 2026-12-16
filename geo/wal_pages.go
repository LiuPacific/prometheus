// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import "time"

// The coordinator owns a page from allocation through ordered publication.
// Frames are immutable byte ranges and publication records, never jobs.
// There is one completion notification and one physical block per page.
type walPage struct {
	block       *walBuffer
	first, last *walSlot
	frames      int
	// Upper bound for the frames the encoder has not yet finished.
	// Only a completed frame gives back any compression savings.
	pendingBytes int
	done         chan struct{}
	deadline     time.Time
	timer        *time.Timer
	waiting      time.Time
}

// A full-size uncompressed frame forces a new page even if most of the
// previous page is unused. Only change the grouping estimate when a
// completed frame demonstrates substantial savings. Ignore tiny samples
// and streaming rows. The actual fit and all physical sizes are unchanged.
func (p *walPipeline) observeFrameSize(raw, encoded, capacity int) {
	if p.encoding == nil || raw < 64<<10 || raw > capacity || encoded == 0 {
		return
	}
	if encoded <= raw/8 {
		p.compactFrames = true
	} else if encoded >= raw/4 {
		p.compactFrames = false
	}
}

func (s *Store) frameTarget() int {
	capacity := s.opts.WALBufferBytes
	if !s.pipeline.compactFrames || capacity < 256<<10 || len(s.parts)+s.pendingParts >= s.opts.MemoryPartsTargetCount {
		return capacity
	}
	// Leave room for two pending frames and an eighth of a page of
	// encoded data. Revert to large groups when L0 needs fewer inputs.
	return capacity / 16 * 7
}

func (p *walPipeline) window() int {
	if p.pages != nil {
		return len(p.pages)
	}
	return len(p.ring)
}

// Only the coordinator advances the page's publication cursor. It may
// pause inside a durable page if the Active budget needs to be replenished.
func (p *walPipeline) at(i int) *walSlot {
	if p.pages != nil {
		return p.pages[(p.head+i)%len(p.pages)].first
	}
	return &p.ring[(p.head+i)%len(p.ring)]
}

func (p *walPipeline) retireFrame() {
	if p.pages != nil {
		pg := &p.pages[p.head]
		pg.first = pg.first.next
		pg.frames--
		if pg.first != nil {
			return
		}
		p.writers[0].releaseBlock(pg.block)
		*pg = walPage{}
	}
	p.head = (p.head + 1) % p.window()
	p.count--
}

// Called with pageMu held. The queue is sized to the maximum physical
// pool and each page can be enqueued once, so sending never waits for I/O.
func (p *walPipeline) sealPage(reason string) {
	pg := p.open
	if pg == nil {
		return
	}
	p.open = nil
	if pg.timer != nil {
		pg.timer.Stop()
	}
	if m := p.disk.metrics; m != nil {
		if !pg.waiting.IsZero() {
			m.pageWait.Observe(time.Since(pg.waiting).Seconds())
		}
		m.pageSeals.WithLabelValues(reason).Inc()
		m.pageFrames.Observe(float64(pg.frames))
		if p.encoding == nil && reason != "oversize" && reason != "error" {
			m.pageFill.Observe(float64(pg.block.used) / float64(len(pg.block.data)))
		}
	}
	if p.encoding != nil {
		p.pendingFrame.Signal()
		return
	}
	p.sealed <- pg
}

func (p *walPipeline) flushPage(reason string) {
	if p.pages == nil {
		return
	}
	p.pageMu.Lock()
	p.sealPage(reason)
	p.pageMu.Unlock()
}

// The timer also runs while the coordinator is blocked on admission,
// maintenance or a previous page. A stale callback cannot seal a reused
// page, since every opening gets its own completion channel.
func (p *walPipeline) expirePage(done chan struct{}) {
	p.pageMu.Lock()
	defer p.pageMu.Unlock()
	if p.open != nil && p.open.done == done {
		p.sealPage("deadline")
	}
}

// A frame that cannot fit in the remaining space starts the next page.
// The size before optional compression is a safe bound. Never split a
// normal checksummed frame across pages.
func (p *walPipeline) fitsPage(size int) bool {
	if p.open == nil {
		return false
	}
	if !time.Now().Before(p.open.deadline) {
		p.sealPage("deadline")
		return false
	}
	b := p.open.block
	if size > len(b.data)-b.used-p.open.pendingBytes {
		p.sealPage("next")
		return false
	}
	return true
}

func (p *walPipeline) hasPageSpace(size int) bool {
	if len(p.writers[0].free) > 0 {
		return true
	}
	p.pageMu.Lock()
	defer p.pageMu.Unlock()
	return p.fitsPage(size)
}

// Append the descriptor under the same lock used by the deadline callback.
// The encoder follows the page's existing list. Only physical pages need
// queue slots and completion channels.
func (p *walPipeline) appendPage(s *Store, h *walSlot) {
	p.pageMu.Lock()
	if !p.fitsPage(h.plan.bytes) {
		p.pageMu.Unlock()
		// Admission may have split the group or outlived the previous tail.
		// The admitted bytes are already owned. Wait only for a physical page.
		w := &p.writers[0]
		start := time.Now()
		if len(w.free) == 0 {
			for len(w.free) == 0 {
				p.retireReady(s)
				if len(w.free) == 0 {
					s.advanceWork()
				}
			}
			p.disk.metrics.observeWait("wal_buffer", start)
		}
		b := p.acquireBlock(s, 0)
		b.refs = 1
		if m := p.disk.metrics; m != nil {
			m.freeWait.Observe(time.Since(start).Seconds())
		}
		pg := &p.pages[(p.head+p.count)%len(p.pages)]
		// A small group already spent part of this page's wait allowance
		// gathering adjacent inputs. A new arrival never resets the timer.
		*pg = walPage{block: b, done: make(chan struct{}), deadline: h.dispatched.Add(p.pageWait - h.linger)}
		p.pageMu.Lock()
		p.count++
		p.open = pg
	}
	pg := p.open
	b := pg.block
	h.done, h.buffer = pg.done, b
	if pg.last == nil {
		pg.first = h
	} else {
		pg.last.next = h
	}
	pg.last = h
	pg.frames++
	start := time.Now()
	if !pg.waiting.IsZero() {
		if m := p.disk.metrics; m != nil {
			m.pageWait.Observe(start.Sub(pg.waiting).Seconds())
		}
		pg.waiting = time.Time{}
	}
	checked := start
	if p.encoding != nil {
		pg.pendingBytes += h.plan.bytes
		if pg.first == h {
			p.encoding <- pg
		} else {
			p.pendingFrame.Signal()
		}
	} else {
		p.encodePageFrame(b, h, start)
		b.used += h.length
		b.observePeak(b.used)
		checked = h.prepared
	}
	switch {
	case h.err != nil:
		p.sealPage("error")
	case h.plan.bytes > len(b.data):
		p.sealPage("oversize")
	case b.used == len(b.data):
		p.sealPage("full")
	case !checked.Before(pg.deadline):
		p.sealPage("deadline")
	default:
		if p.encoding == nil {
			pg.waiting = checked
		}
		if pg.timer == nil {
			done := pg.done
			pg.timer = time.AfterFunc(time.Until(pg.deadline), func() { p.expirePage(done) })
		}
	}
	p.pageMu.Unlock()
}

func (p *walPipeline) encodePageFrame(b *walBuffer, h *walSlot, start time.Time) {
	if h.plan.bytes <= len(b.data) {
		frame := walBuffer{data: b.data[b.used:]}
		h.err = frame.encode(nil, h.plan, h.first, h.number, p.disk.storeID, h.seg.number, 1, h.rows)
		h.offset, h.length = b.used, frame.used
	}
	h.prepared = time.Now()
	if m := p.disk.metrics; m != nil {
		m.wait.WithLabelValues("wal_encoder").Observe(start.Sub(h.dispatched).Seconds())
		if h.plan.bytes <= len(b.data) {
			m.observeStorageStageDuration("wal", "encode", h.prepared.Sub(start))
		}
	}
}

// A single encoder owns the tail bytes, including while the page is
// still open. It never touches the file. The writer only sees a closed,
// fully prepared page. Both queues are bounded by the physical page pool,
// so the coordinator never waits for I/O while holding pageMu.
func (p *walPipeline) runPageEncoder() {
	defer close(p.sealed)
	for pg := range p.encoding {
		p.pageMu.Lock()
		b := pg.block
		valid := true
		for h := pg.first; h != nil; h = h.next {
			p.pageMu.Unlock()
			if p.beforeFrame != nil {
				p.beforeFrame(h.first)
			}
			p.encodePageFrame(b, h, time.Now())
			p.pageMu.Lock()
			pg.pendingBytes -= h.plan.bytes
			b.used += h.length
			b.observePeak(b.used)
			valid = valid && h.err == nil && h.length != 0
			if p.open != pg {
				continue
			}
			switch {
			case h.err != nil:
				p.sealPage("error")
			case b.used == len(b.data):
				p.sealPage("full")
			case !h.prepared.Before(pg.deadline):
				p.sealPage("deadline")
			case h.next == nil:
				pg.waiting = h.prepared
				for p.open == pg && h.next == nil {
					p.pendingFrame.Wait()
				}
			}
		}
		p.pageMu.Unlock()
		if m := p.disk.metrics; valid && m != nil {
			m.pageFill.Observe(float64(b.used) / float64(len(b.data)))
		}
		p.sealed <- pg
	}
}

func (p *walPipeline) stopPageWorkers() {
	if p.encoding != nil {
		close(p.encoding)
	} else {
		close(p.sealed)
	}
}

// Take only sealed pages, in FIFO order. A newer open page never delays
// the oldest page. Rotation drains the segment before changing files.
func (p *walPipeline) runPageWriter() {
	batch := make([]*walPage, 0, len(p.pages))
	var failure error
	for next := <-p.sealed; next != nil; {
		seg := next.first.seg
		for {
			pg := next
			next = nil
			batch = append(batch, pg)
			failure = p.writePage(pg, failure)
			if failure != nil || pg.first.length == 0 || len(batch) == cap(batch) {
				break
			}
			select {
			case next = <-p.sealed:
			default:
			}
			if next == nil || next.first.seg != seg || next.first.length == 0 {
				break
			}
		}
		if failure == nil {
			// Only metrics need to traverse individual records after Sync.
			failure = p.syncGroup(0, batch[0].first, len(batch), func(yield func(*walSlot) bool) {
				for _, pg := range batch {
					for h := pg.first; h != nil; h = h.next {
						if !yield(h) {
							return
						}
					}
				}
			})
		}
		completed := time.Now()
		for _, pg := range batch {
			for h := pg.first; h != nil; h = h.next {
				h.err, h.completed = failure, completed
				if failure != nil && p.disk.metrics != nil {
					p.disk.metrics.walFailures.WithLabelValues("0").Inc()
				}
			}
			close(pg.done)
		}
		clear(batch)
		batch = batch[:0]
		if next == nil {
			next = <-p.sealed
		}
	}
}

func (p *walPipeline) writePage(pg *walPage, failure error) error {
	first := pg.first
	for h := pg.first; h != nil; h = h.next {
		if failure == nil {
			failure = h.err
		}
	}
	if failure == nil {
		if m := p.disk.metrics; m != nil && pg.frames > 1 {
			now := time.Now()
			for h := pg.first.next; h != nil; h = h.next {
				m.writerWait.Observe(now.Sub(h.prepared).Seconds())
				m.wait.WithLabelValues("wal_writer").Observe(now.Sub(h.prepared).Seconds())
			}
		}
		failure = p.write(first, pg.block.used)
	}
	returned := time.Now()
	for h := pg.first; h != nil; h = h.next {
		h.stats, h.buffer, h.returned = pg.block.stats, nil, returned
		if h.length > 0 {
			h.encoded = h.length
		}
	}
	return failure
}
