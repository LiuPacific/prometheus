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

// residentRow is an immutable observation with its assigned publication sequence.
type residentRow struct {
	lsn    uint64
	record Record
}

// Account for the resident map entry and its allocator overhead. Labels are
// interned at publication and accounted in the series dictionary.
func residentCharge(r Record) int {
	return int(unsafe.Sizeof(r)) + 40 + len(r.Body) + len(r.CRS) + r.nativeBytes()
}

func (s *Store) residentRecord(lsn uint64) (Record, bool) {
	s.indexMu.RLock()
	defer s.indexMu.RUnlock()
	if row, ok := s.resident[lsn]; ok {
		return row, true
	}
	for _, part := range s.parts {
		if i, ok := part.part.findLSN(lsn); ok {
			return part.part.record(i), true
		}
	}
	return Record{}, false
}

type rowPin struct {
	readers int
	retired int
}

// A query may keep using an immutable row while its page moves to disk. Its
// payload stays charged to the Head until the last local reader releases it.
func (s *Store) pinResident(n uint64) (Record, func(), bool) {
	s.indexMu.Lock()
	r, ok := s.resident[n]
	if !ok {
		return s.pinMemoryPart(n) // Releases indexMu on both paths.
	}
	if ss := s.summaries[r.Series]; ss != nil && ss.latestLSN == n {
		ss.lastRead = n
	}
	if s.pinned == nil {
		s.pinned = make(map[uint64]*rowPin)
	}
	pin := s.pinned[n]
	if pin == nil {
		pin = &rowPin{}
		s.pinned[n] = pin
	}
	pin.readers++
	s.indexMu.Unlock()
	return r, func() {
		s.indexMu.Lock()
		defer s.indexMu.Unlock()
		pin.readers--
		if pin.readers == 0 {
			delete(s.pinned, n)
			if pin.retired != 0 {
				s.retiredBytes.Add(-int64(pin.retired))
				s.signal()
			}
		}
	}, true
}

func (s *Store) latestCandidate(series string, at int64, through uint64) (blockKey, bool) {
	s.indexMu.RLock()
	defer s.indexMu.RUnlock()
	ss := s.summaries[series]
	if ss == nil || ss.latestLSN > through || ss.maxTime > at {
		return blockKey{}, false
	}
	return blockKey{time: ss.maxTime, lsn: ss.latestLSN}, true
}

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
	readyAt                      time.Time
	owner                        *seriesSummary
	older, newer                 *headChunk // Same series, including frozen chunks.
	prev, next                   *headChunk // Active LRU or ready queue.
	bornPrev, bornNext           *headChunk // Active chunks in first-LSN order.
	unflushedPrev, unflushedNext *headChunk // All unpersisted chunks in creation order.
	page                         *headPage
	first                        headKey
	window, mint, maxt           int64
	count, encoded, charge       int
	frozen                       bool
	born                         time.Time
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
	for _, part := range s.parts {
		if err := part.part.visitSeries(series, mint, maxt, through, visit); err != nil {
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
	c.readyAt = time.Now()
	if s.ready.length == 0 {
		s.readySince = c.readyAt
	}
	s.ready.add(c)
	s.readyRows += c.count
	s.readyBytes += c.charge
	s.activeBytes -= c.charge
	s.frozenBytes += c.charge
}

func (s *Store) addHead(ss *seriesSummary, k headKey, w int64, encoded, resident int) {
	c := ss.head
	if c == nil || c.frozen || c.window != w || (c.count != 0 && encoded >= headChunkPayload) {
		if c != nil && !c.frozen {
			s.freeze(c)
		}
		c = &headChunk{born: time.Now(), owner: ss, older: ss.head, first: k, window: w, mint: k.time, maxt: k.time, bornPrev: s.youngest}
		if s.metrics != nil {
			c.unflushedPrev = s.newestUnflushed
			if s.newestUnflushed == nil {
				s.oldestUnflushed = c
			} else {
				s.newestUnflushed.unflushedNext = c
			}
			s.newestUnflushed = c
		}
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
	charge := headGrowth(c.count) + resident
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
	left := s.opts.HeadBytes - s.usedHeadBytes()
	// A new chunk and a 32-key page are the two largest allocations.
	// Most groups fit even this upper bound and need no simulation.
	worst := max(headGrowth(0), headGrowth(headChunkRows/2))
	upper := 0
	for _, r := range rows {
		upper += residentCharge(r) + worst
		if upper > left {
			break
		}
	}
	if upper <= left {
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
		left -= headGrowth(c.count) + residentCharge(r)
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

// Freeze the oldest active pages up to the cutoff; shutdown includes every page.
func (s *Store) freezeThrough(cutoff time.Time) {
	s.indexMu.Lock()
	defer s.indexMu.Unlock()
	for s.oldest != nil && (cutoff.IsZero() || !s.oldest.born.After(cutoff)) {
		s.freeze(s.oldest)
	}
}

// Only the latest native observation that was actually read qualifies for
// retention after a successful flush. The writer evicts it on replacement
// or pressure. Large scans can use their disk locator immediately.
func (s *Store) keepHot(n uint64) bool {
	r := s.resident[n]
	if r.native == nil {
		return false
	}
	charge := residentCharge(r) + 32
	limit := s.opts.HeadBytes / 32
	if charge > limit {
		return false
	}
	if s.hot == nil {
		s.hot = make(map[uint64]int)
	}
	if charge > limit-s.hotBytes {
		for old := range s.hot {
			s.dropHot(old)
		}
	}
	s.hot[n] = charge
	s.hotBytes += charge
	return true
}

func (s *Store) dropHot(n uint64) {
	charge, ok := s.hot[n]
	if !ok {
		return
	}
	delete(s.hot, n)
	s.hotBytes -= charge
	s.evictResident(n)
}

func (s *Store) evictResident(n uint64) {
	if pin := s.pinned[n]; pin != nil {
		pin.retired = residentCharge(s.resident[n])
		s.retiredBytes.Add(int64(pin.retired))
	}
	delete(s.resident, n)
}
