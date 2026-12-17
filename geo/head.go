// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"time"
	"unsafe"
)

// residentRow is an immutable observation with its assigned publication sequence.
type residentRow struct {
	lsn    uint64
	record Record
}

// A location is part of a shared append page. The coordinator owns links
// while in Head.
// A builder reads the immutable value, never the links or the summary.
type headRow struct {
	value        memoryPartRow
	older, newer *headRow
}

// The directory has one entry per group of LSNs, including groups spanning
// several writes. No individual observation needs a resident hash entry.
const locationRows = 256

type headPage struct {
	rows                         []headRow
	first                        uint64
	window                       int64
	born, readyAt                time.Time
	prev, next                   *headPage
	prevLSN, nextLSN             *headPage
	unflushedPrev, unflushedNext *headPage
	buffer                       *writeBuffer
	charge, payload, logical     int
	stage                        stage
	nextBuffer                   *headPage
}

// A shared buffer owns consecutive pages for one routing class. Sealing a
// buffer and changing index pages are independent operations.
type writeBuffer struct {
	first, last         *headPage
	born                time.Time
	bytes, rows, target int
}

type pageList struct {
	first, last *headPage
	length      int
}

func (l *pageList) add(c *headPage) {
	c.prev, c.next = l.last, nil
	if l.last == nil {
		l.first = c
	} else {
		l.last.next = c
	}
	l.last = c
	l.length++
}

func (l *pageList) remove(c *headPage) {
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

const (
	headBaseBytes = int(unsafe.Sizeof(headPage{})) + int(unsafe.Sizeof(writeBuffer{})) + 64
	headRowBytes  = int(unsafe.Sizeof(headRow{}))
)

func (s *Store) headRecord(n uint64) (Record, *memoryPage, bool) {
	if row := s.headRow(n); row != nil {
		return row.borrowed(), row.page, true
	}
	return Record{}, nil, false
}

func (s *Store) headRow(n uint64) *memoryPartRow {
	for c := s.locations[n/locationRows]; c != nil; c = c.prevLSN {
		if i := n - c.first; i < uint64(len(c.rows)) {
			return &c.rows[i].value
		}
	}
	return nil
}

func (s *Store) residentRecord(n uint64) (Record, bool) {
	s.indexMu.RLock()
	defer s.indexMu.RUnlock()
	if row := s.residentRow(n); row != nil {
		return row.borrowed(), true
	}
	return Record{}, false
}

// Borrow a row only under indexMu. Recent arrivals tend to be in the
// last part, particularly while an online index follows publication.
func (s *Store) residentRow(n uint64) *memoryPartRow {
	if row := s.headRow(n); row != nil {
		return row
	}
	for j := len(s.parts) - 1; j >= 0; j-- {
		p := s.parts[j].part
		if i, ok := p.findLSN(n); ok {
			return &p.rows[i]
		}
	}
	return nil
}

func (s *Store) latestCandidate(series string, at int64, through uint64) (blockKey, bool) {
	s.indexMu.RLock()
	defer s.indexMu.RUnlock()
	ss := s.summaries[series]
	if ss == nil || ss.id > through {
		return blockKey{}, false
	}
	if ss.latestLSN <= through && ss.maxTime <= at {
		return blockKey{time: ss.maxTime, lsn: ss.latestLSN}, true
	}
	return blockKey{}, false
}

// Readers hold indexMu while collecting keys. Only entries from the requested
// series are traversed, even in a mixed-schema buffer.
func (s *Store) visitHeadRows(series string, mint, maxt int64, through uint64, visit func(int64, uint64) error) error {
	return s.visitResident(series, mint, maxt, through, nil, visit)
}

func (s *Store) visitResident(series string, mint, maxt int64, through uint64, probes *partProbes, visit func(int64, uint64) error) error {
	ss := s.summaries[series]
	if ss == nil {
		return nil
	}
	for h := ss.head; h != nil; h = h.older {
		r := &h.value
		if r.time >= mint && r.time <= maxt && r.sequence <= through {
			if err := visit(r.time, r.sequence); err != nil {
				return err
			}
		}
	}
	for _, part := range s.parts {
		if b := part.part.bounds; b.first != 0 && (b.first > through || b.maxt < mint || b.mint > maxt) {
			if probes != nil {
				probes.skipped++
			}
			continue
		}
		if probes != nil {
			probes.visit(part)
		}
		if err := part.part.visitSeries(series, mint, maxt, through, visit); err != nil {
			return err
		}
	}
	return nil
}

// A page ends at a location boundary, a window switch or the end of the
// accepted prefix. The same walk is used for admission and construction.
func pageLength(first uint64, rows []Record) int {
	n := min(len(rows), locationRows-int(first%locationRows))
	w := geoWindow(rows[0].Time)
	for i := 1; i < n; i++ {
		if geoWindow(rows[i].Time) != w {
			return i
		}
	}
	return n
}

// Prepare the immutable read source before entering the publication lock.
func preparePages(first uint64, rows []Record, items []*item) []*headPage {
	pages := make([]*headPage, 0, 1+len(rows)/locationRows)
	for len(rows) > 0 {
		n := pageLength(first, rows)
		c := &headPage{first: first, window: geoWindow(rows[0].Time), rows: make([]headRow, n), charge: headBaseBytes}
		var prev *memoryPage
		for j, r := range rows[:n] {
			// Both slices follow admission order. Only new observations
			// have a prepared location and a future LSN.
			for !items[0].fresh {
				items = items[1:]
			}
			if ss := items[0].summary; ss != nil {
				c.rows[j].value.index = &ss.seriesIndex
			}
			items = items[1:]
			v := &c.rows[j].value
			v.time, v.crs, v.sequence = r.Time, r.CRS, first+uint64(j)
			page := r.page
			if r.pointStorage() != nil {
				v.slot, v.wireFields = r.native.pointSlot, r.native.wireFieldsBytes
			}
			v.payload = recordPayloadSize(r)
			c.logical += v.payload
			v.page = page
			if page != prev {
				c.payload += page.bytes
				prev = page
			}
			c.charge += headRowBytes
		}
		pages = append(pages, c)
		first += uint64(n)
		rows = rows[n:]
	}
	return pages
}

func (s *Store) attachPage(c *headPage, now time.Time, rows []Record) {
	s.advanceWindow(c.window)
	b := &s.currentBuffer
	if c.window < s.window {
		b = s.lateBuffers[c.window]
		if b == nil {
			b = &writeBuffer{}
			s.lateBuffers[c.window] = b
		}
	}
	if b.rows != 0 && b.bytes+c.charge+c.payload > b.target {
		s.seal(b, "capacity")
	}
	c.born, c.buffer, c.stage = now, b, activeStage
	if c.window < s.window {
		s.lateBuffers[c.window] = b
	}
	if b.rows == 0 {
		b.target = s.opts.ActiveBufferBytes
		b.born = now
		b.first = c
	} else {
		b.last.nextBuffer = c
	}
	b.last = c
	b.rows += len(c.rows)
	b.bytes += c.charge + c.payload
	slot := c.first / locationRows
	c.prevLSN = s.locations[slot]
	if c.prevLSN != nil {
		c.prevLSN.nextLSN = c
	}
	s.locations[slot] = c
	c.unflushedPrev = s.newestUnflushed
	if s.newestUnflushed == nil {
		s.oldestUnflushed = c
	} else {
		s.newestUnflushed.unflushedNext = c
	}
	s.newestUnflushed = c
	s.active.add(c)
	s.activeRows += len(c.rows)
	for j := range c.rows {
		e := &c.rows[j]
		v := &e.value
		ss := v.index
		if ss == nil {
			ss = &s.updateSummary(v.sequence, rows[j]).seriesIndex
			v.index = ss
		} else {
			ss.observe(v.time, v.sequence)
		}
		e.older = ss.head
		if e.older != nil {
			e.older.newer = e
		}
		ss.head = e
		if len(s.history.keys) > 0 {
			s.noteHistoricalCommit(Record{SeriesID: ss.id, Time: v.time}, v.sequence)
		}
	}
	s.last = c.first + uint64(len(c.rows)) - 1
	if b.bytes >= b.target {
		s.seal(b, "capacity")
	}
}

// Each locator page owns a reference per run, not a bitmap or map per row.
func (c *headPage) reference(b *ledger, add, drop stage) {
	var previous *memoryPage
	for j := range c.rows {
		pg := c.rows[j].value.page
		if pg == previous {
			continue
		}
		previous = pg
		if add != noStage {
			pg.share.add(b, add, pg.bytes, 1)
		}
		if drop != noStage {
			pg.share.drop(b, drop, pg.bytes, 1)
		}
	}
}

// A sealed page that cannot enter F stays charged to A. It is already
// eligible for a build or disk flush directly from the sealed source.
func (s *Store) freezePage(c *headPage) {
	if c.stage != activeStage {
		return
	}
	b := s.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	before := b.free()
	base := b.accounts[frozenStage].held
	c.reference(b, frozenStage, noStage)
	if !b.allow(frozenStage, base, b.accounts[frozenStage].held-base+c.charge, false) {
		c.reference(b, noStage, frozenStage)
		return
	}
	c.reference(b, noStage, activeStage)
	b.private(activeStage, -c.charge)
	b.private(frozenStage, c.charge)
	if b.free() < min(0, before) {
		b.private(frozenStage, -c.charge)
		b.private(activeStage, c.charge)
		c.reference(b, activeStage, frozenStage)
		return
	}
	b.commit(activeStage, frozenStage)
	c.stage = frozenStage
	s.activeRows -= len(c.rows)
	s.frozenRows += len(c.rows)
}

func (s *Store) seal(buf *writeBuffer, reason string) {
	if buf.rows == 0 {
		return
	}
	now := time.Now()
	if buf != &s.currentBuffer {
		delete(s.lateBuffers, buf.first.window)
	}
	if s.metrics != nil {
		s.metrics.observeFreeze(reason, buf.bytes, buf.rows, now.Sub(buf.born))
	}
	for c := buf.first; c != nil; {
		next := c.nextBuffer
		s.active.remove(c)
		c.readyAt, c.buffer, c.nextBuffer = now, nil, nil
		if s.ready.length == 0 {
			s.readySince = now
		}
		s.ready.add(c)
		s.readyRows += len(c.rows)
		s.readyBytes += c.charge + c.payload
		s.freezePage(c)
		c = next
	}
	*buf = writeBuffer{}
}

func (s *Store) advanceWindow(w int64) {
	if !s.haveWindow {
		s.window, s.haveWindow = w, true
		return
	}
	if w <= s.window {
		return
	}
	s.seal(&s.currentBuffer, "window")
	s.window = w
	s.compact = true
}

func (s *Store) freezeThrough(cutoff time.Time) {
	// Only the coordinator changes the active list. A timer with no
	// eligible page must not queue behind readers or block new snapshots.
	if first := s.active.first; first == nil || (!cutoff.IsZero() && first.born.After(cutoff)) {
		return
	}
	s.indexMu.Lock()
	defer s.indexMu.Unlock()
	for c := s.active.first; c != nil && (cutoff.IsZero() || !c.born.After(cutoff)); c = s.active.first {
		reason := "age"
		if cutoff.IsZero() {
			reason = "drain"
			if s.draining {
				reason = "close"
			}
		}
		s.seal(c.buffer, reason)
	}
}

func (s *Store) removeHeadPages(pages []*headPage) {
	for _, c := range pages {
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
		if c.nextLSN == nil {
			if c.prevLSN == nil {
				delete(s.locations, c.first/locationRows)
			} else {
				s.locations[c.first/locationRows] = c.prevLSN
			}
		} else {
			c.nextLSN.prevLSN = c.prevLSN
		}
		if c.prevLSN != nil {
			c.prevLSN.nextLSN = c.nextLSN
		}
		for j := range c.rows {
			e := &c.rows[j]
			e.unlink()
		}
		if c.stage == activeStage {
			s.activeRows -= len(c.rows)
		} else {
			s.frozenRows -= len(c.rows)
		}
		b := s.budget
		b.private(c.stage, -c.charge)
		c.reference(b, noStage, c.stage)
		c.stage = noStage
	}
}

func (e *headRow) unlink() {
	if e.newer == nil {
		e.value.index.head = e.older
	} else {
		e.newer.older = e.older
	}
	if e.older != nil {
		e.older.newer = e.newer
	}
}
