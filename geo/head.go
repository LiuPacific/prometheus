// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"time"
	"unsafe"
)

const (
	headChunkRows    = 64
	headChunkPayload = 16 << 10
)

type headKey struct {
	time int64
	lsn  uint64
}

// The first key lives in the chunk. The remaining pages have capacities
// 1, 2, 4, 8, 16 and 32, so readers never retain a copy during growth.
type headPage struct {
	prev *headPage
	keys []headKey
}

type headChunk struct {
	owner                  *seriesSummary
	older, newer           *headChunk // Same series, including frozen chunks.
	prev, next             *headChunk // Active LRU or ready queue.
	bornPrev, bornNext     *headChunk // Active chunks in first-LSN order.
	page                   *headPage
	first                  headKey
	window, mint, maxt     int64
	count, encoded, charge int
	frozen                 bool
}

type chunkList struct {
	first, last *headChunk
	length      int
}

func (l *chunkList) add(c *headChunk) {
	c.prev, c.next = l.last, nil
	if l.last == nil {
		l.first = c
	} else {
		l.last.next = c
	}
	l.last = c
	l.length++
}

func (l *chunkList) remove(c *headChunk) {
	if c.prev == nil {
		l.first = c.next
	} else {
		c.prev.next = c.next
	}
	if c.next == nil {
		l.last = c.prev
	} else {
		c.next.prev = c.prev
	}
	c.prev, c.next = nil, nil
	l.length--
}

// Chunk and page charges round the structs up to an allocation class. A
// frozen batch also needs one diskChunk and one pointer per chunk, and an
// LSN per row. Reserve those slots up front, including allocator rounding.
const (
	headBaseBytes = (int(unsafe.Sizeof(headChunk{}))+31)/32*32 + 2*(int(unsafe.Sizeof(diskChunk{}))+8)
	headPageBytes = (int(unsafe.Sizeof(headPage{})) + 15) / 16 * 16
)

func headGrowth(n int) int {
	if n == 0 {
		return headBaseBytes + 16
	}
	if n&(n-1) == 0 {
		return 16 + headPageBytes + int(unsafe.Sizeof(headKey{}))*n
	}
	return 16
}

func (c *headChunk) each(visit func(headKey) error) error {
	if err := visit(c.first); err != nil {
		return err
	}
	for p := c.page; p != nil; p = p.prev {
		for _, k := range p.keys {
			if err := visit(k); err != nil {
				return err
			}
		}
	}
	return nil
}

// Callers hold indexMu until they have copied the keys they need. No reader
// references escape, so removing a published chunk returns its entire charge.
func (s *Store) visitHeadRows(series string, mint, maxt int64, through uint64, visit func(int64, uint64) error) error {
	ss := s.summaries[series]
	if ss == nil {
		return nil
	}
	for c := ss.head; c != nil; c = c.older {
		if c.first.lsn > through || c.maxt < mint || c.mint > maxt {
			continue
		}
		err := c.each(func(k headKey) error {
			if k.time >= mint && k.time <= maxt && k.lsn <= through {
				return visit(k.time, k.lsn)
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) freeze(c *headChunk) {
	s.active.remove(c)
	if c.bornPrev == nil {
		s.oldest = c.bornNext
	} else {
		c.bornPrev.bornNext = c.bornNext
	}
	if c.bornNext == nil {
		s.youngest = c.bornPrev
	} else {
		c.bornNext.bornPrev = c.bornPrev
	}
	c.bornPrev, c.bornNext = nil, nil
	c.frozen = true
	s.ready.add(c)
	s.activeBytes -= c.charge
	s.frozenBytes += c.charge
}

func (s *Store) addHead(ss *seriesSummary, k headKey, w int64, encoded int) {
	c := ss.head
	if c == nil || c.frozen || c.window != w || (c.count != 0 && encoded >= headChunkPayload) {
		if c != nil && !c.frozen {
			s.freeze(c)
		}
		c = &headChunk{owner: ss, older: ss.head, first: k, window: w, mint: k.time, maxt: k.time, bornPrev: s.youngest}
		if ss.head != nil {
			ss.head.newer = c
		}
		ss.head = c
		if s.youngest != nil {
			s.youngest.bornNext = c
		} else {
			s.oldest = c
		}
		s.youngest = c
	} else {
		s.active.remove(c)
		if c.count&(c.count-1) == 0 {
			c.page = &headPage{prev: c.page, keys: make([]headKey, 0, c.count)}
		}
		c.page.keys = append(c.page.keys, k)
		c.mint, c.maxt = min(c.mint, k.time), max(c.maxt, k.time)
	}
	s.active.add(c)
	charge := headGrowth(c.count)
	c.charge += charge
	s.activeBytes += charge
	c.count++
	c.encoded += encoded
	if c.count == headChunkRows || c.encoded >= headChunkPayload || w < s.window {
		s.freeze(c)
	}
}

type headCursor struct {
	window         int64
	count, encoded int
}

// Count the pages and chunk headers this commit would allocate. This also
// accounts for repeated writes to one series within a single WAL group.
func (s *Store) fittingRows(rows []Record) int {
	left := s.opts.HeadBytes - s.workBytes - s.activeBytes - s.frozenBytes
	// A new chunk and a 32-key page are the two largest allocations.
	// Most groups fit even this upper bound and need no simulation.
	if len(rows) <= left/max(headGrowth(0), headGrowth(headChunkRows/2)) {
		return len(rows)
	}
	cursors := make(map[uint64]headCursor, len(rows))
	window := s.window
	if !s.haveWindow {
		window = geoWindow(rows[0].Time)
	}
	for i, r := range rows {
		w := geoWindow(r.Time)
		c, ok := cursors[r.SeriesID]
		if !ok {
			if ss := s.summaries[r.Series]; ss != nil && ss.head != nil && !ss.head.frozen {
				h := ss.head
				c = headCursor{h.window, h.count, h.encoded}
			}
		}
		sz := recordPayloadSize(r)
		if c.window != w || w < window || sz >= headChunkPayload {
			c = headCursor{window: w}
		}
		left -= headGrowth(c.count)
		if left < 0 {
			return i
		}
		c.count++
		c.encoded += sz
		window = max(window, w)
		if c.count == headChunkRows || c.encoded >= headChunkPayload || w < window {
			c.count, c.encoded = 0, 0
		}
		cursors[r.SeriesID] = c
	}
	return len(rows)
}

func (s *Store) advanceWindow(w int64) {
	if !s.haveWindow {
		s.window, s.haveWindow = w, true
		return
	}
	if w <= s.window {
		return
	}
	s.window = w
	s.compact = true
	for c := s.active.first; c != nil; {
		next := c.next
		if c.window < w {
			s.freeze(c)
		}
		c = next
	}
}

type maintenanceResult struct {
	compacted bool
	err       error
}

// The commit loop owns all queues. Only immutable chunks cross into the
// background worker. Disk publication precedes eviction from the Head.
func (s *Store) startWork() {
	if s.maintenance != nil || s.maintenanceFailed {
		return
	}
	used := s.workBytes + s.activeBytes + s.frozenBytes
	high := s.opts.HeadBytes - s.opts.HeadBytes/4
	reclaim := used >= high || s.pressure
	if reclaim {
		s.indexMu.Lock()
		if c := s.oldest; c != nil {
			s.freeze(c)
		}
		for s.active.first != nil && s.activeBytes+s.workBytes > s.opts.HeadBytes/5*3 {
			s.freeze(s.active.first)
		}
		s.indexMu.Unlock()
	}
	s.pressure = false
	if s.ready.length == 0 && !s.compact {
		s.reportHead()
		return
	}
	window := s.window
	s.maintenance = make(chan maintenanceResult, 1)
	ch := s.maintenance
	if s.ready.length == 0 || s.compact && s.preferCompact && !reclaim {
		s.preferCompact = false
		s.compact = false
		go func() {
			did, err := s.storage.compactWindow(window)
			ch <- maintenanceResult{did, err}
		}()
		return
	}
	// A batch shares one disk sync across series, with a bounded number of
	// chunks per publication even if all hot series freeze simultaneously.
	count := min(4096, s.ready.length)
	s.flushing = make([]*headChunk, 0, count)
	for range count {
		c := s.ready.first
		s.ready.remove(c)
		s.flushing = append(s.flushing, c)
		if c.window < window {
			s.compact = true
		}
	}
	s.reportHead()
	go func(batch []*headChunk) {
		started := time.Now()
		chunks := make([]diskChunk, len(batch))
		for i, c := range batch {
			lsns := make([]uint64, 0, c.count)
			_ = c.each(func(k headKey) error { lsns = append(lsns, k.lsn); return nil })
			chunks[i] = diskChunk{Window: c.window, LSNs: lsns}
		}
		err := s.storage.flushChunks(chunks, window)
		if s.metrics != nil {
			s.metrics.checkpoint.Observe(time.Since(started).Seconds())
		}
		ch <- maintenanceResult{err: err}
	}(s.flushing)
}

func (s *Store) finishWork(result maintenanceResult) {
	s.maintenance = nil
	if result.err != nil {
		s.maintenanceFailed = true
		s.fail(result.err)
		return
	}
	s.indexMu.Lock()
	for _, c := range s.flushing {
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
	s.sealed = s.storage.sealedLSN()
	s.indexMu.Unlock()
	if s.metrics != nil {
		s.metrics.flushed.Add(float64(len(s.flushing)))
		if result.compacted {
			s.metrics.compacted.Inc()
		}
		s.metrics.windowsPending.Set(float64(s.storage.pendingWindows(s.window)))
	}
	s.preferCompact = len(s.flushing) > 0
	s.flushing = nil
	s.compact = s.compact || result.compacted
	s.reportHead()
}

func (s *Store) reportHead() {
	if s.metrics == nil {
		return
	}
	s.metrics.active.Set(float64(s.activeBytes))
	s.metrics.frozen.Set(float64(s.frozenBytes))
	s.metrics.pending.Set(float64(s.ready.length + len(s.flushing) + s.directPending))
	used := s.workBytes + s.activeBytes + s.frozenBytes
	if used > s.highWater {
		s.highWater = used
		s.metrics.highWater.Set(float64(used))
	}
}
