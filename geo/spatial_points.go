// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"math"
	"sort"
	"time"
	"unsafe"

	"github.com/prometheus/prometheus/model/labels"
)

// Each latest Point occupies one cell. Keys stay in label order while
// vehicles move between cells in constant time. Links use 1-based slots.
// A query copies version keys and marks only cells overlapping its region.
// It never follows a mutable link after releasing the directory lock.
type pointDirectory struct {
	grid            spatialGrid
	heads           []uint32
	links           []pointLink
	keys            []pointChoice
	labelBytes      int
	orderedBy       string
	firstID, lastID uint64
	byID            []*spatialSeries
	bytes           int
}

type pointLink struct {
	prev, next, cell uint32
}

type pointChoice struct {
	summary *seriesSummary
	time    int64
	lsn     uint64
	check   bool
}

const pointChoiceBytes = int(unsafe.Sizeof(pointChoice{}))

func (x *spatialIndex) buildPoints() {
	if x.kind != pointBody || x.scope != "latest" || len(x.ordered) < minGridMembers || uint64(len(x.ordered)) >= math.MaxUint32 {
		return
	}
	n := len(x.ordered)
	lo, hi := x.ordered[0].summary.id, x.ordered[0].summary.id
	box := spatialBox{math.Inf(1), math.Inf(1), math.Inf(-1), math.Inf(-1)}
	for _, s := range x.ordered {
		p := s.latest.box
		lo, hi = min(lo, s.summary.id), max(hi, s.summary.id)
		box.x0, box.y0 = min(box.x0, p.x0), min(box.y0, p.y0)
		box.x1, box.y1 = max(box.x1, p.x1), max(box.y1, p.y1)
	}
	grid := newSpatialGrid(box, n)
	count := grid.side * grid.side
	size := 4*count + n*(pointChoiceBytes+int(unsafe.Sizeof(pointLink{})))
	if x.points != nil {
		x.release(x.points.bytes)
		x.points = nil
	}
	if !x.reserve(size) {
		// The per-version envelopes remain usable without this accelerator.
		return
	}
	d := &pointDirectory{grid: grid, keys: make([]pointChoice, n), links: make([]pointLink, n), heads: make([]uint32, count), bytes: size}
	d.firstID, d.lastID = lo, hi
	// Fresh series IDs are often dense. A sparse metric keeps using
	// its map, never a slice indexed by the whole store's LSN span.
	if span := hi - lo + 1; span > 0 && span <= uint64(n)*2 {
		cost := int(span) * int(unsafe.Sizeof((*spatialSeries)(nil)))
		if x.reserve(cost) {
			d.bytes += cost
			d.byID = make([]*spatialSeries, span)
		}
	}
	// A leading equality such as fleet="north" can seek a contiguous
	// interval. Prove monotonicity against every actual key (identity
	// declarations need not describe older retained label sets).
	x.ordered[0].summary.parsedLabels.Load().Range(func(l labels.Label) {
		if l.Name != labels.MetricName && d.orderedBy == "" {
			d.orderedBy = l.Name
		}
	})
	var prev string
	for i, s := range x.ordered {
		if d.orderedBy != "" {
			value := s.summary.parsedLabels.Load().Get(d.orderedBy)
			if value < prev {
				d.orderedBy = ""
			}
			prev = value
		}
		s.slot = uint32(i + 1)
		d.labelBytes += len(s.summary.name)
		if d.byID != nil {
			d.byID[s.summary.id-lo] = s
		}
		d.place(s)
	}
	x.points = d
}

func (d *pointDirectory) place(s *spatialSeries) {
	id := s.slot
	r := &s.latest
	k := &d.keys[id-1]
	link := &d.links[id-1]
	cell := uint32(d.grid.bucket(r.box.x0, r.box.y0))
	moved := k.summary == nil || cell != link.cell
	if k.summary != nil && moved {
		if link.prev == 0 {
			d.heads[link.cell] = link.next
		} else {
			d.links[link.prev-1].next = link.next
		}
		if link.next != 0 {
			d.links[link.next-1].prev = link.prev
		}
	}
	if moved {
		*link = pointLink{cell: cell, next: d.heads[cell]}
		if link.next != 0 {
			d.links[link.next-1].prev = id
		}
		d.heads[cell] = id
	}
	*k = pointChoice{summary: s.summary, time: r.time, lsn: r.lsn, check: r.conflict}
}

// selection returns only identities proven to match. Other predicates,
// literal sets and missing keys retain the ordinary matcher path.
func (d *pointDirectory) selection(matchers []*labels.Matcher) (first, end, size int) {
	var value string
	for _, m := range matchers {
		if m.Name == labels.MetricName {
			continue // Already matched by Query.bind.
		}
		if m.Type != labels.MatchEqual || m.Name != d.orderedBy || m.Value == "" || value != "" {
			return 0, 0, 0
		}
		value = m.Value
	}
	if value == "" {
		return 0, len(d.keys), d.labelBytes
	}
	key := func(i int) string { return d.keys[i].summary.parsedLabels.Load().Get(d.orderedBy) }
	first = sort.Search(len(d.keys), func(i int) bool { return key(i) >= value })
	end = sort.Search(len(d.keys), func(i int) bool { return key(i) > value })
	for _, k := range d.keys[first:end] {
		size += len(k.summary.name)
	}
	return first, end, size
}

func (d *pointDirectory) mark(it *ObservationIterator, first int) error {
	g, b := d.grid, it.region
	// A query spanning the grid cannot discard any cell. Retain the
	// ordered keys, but let ordinary selection reuse cached series pages.
	// Moving beyond the initial bounds is safe: every point is tested.
	if b.covers(g.box) && len(it.points) >= minGridMembers {
		it.broad = true
		return it.ctx.Err()
	}
	if len(it.points) < minGridMembers {
		for i := range it.points {
			it.points[i].check = true
		}
		return it.ctx.Err()
	}
	x0, x1 := g.cell(b.x0, g.box.x0, g.xScale), g.cell(b.x1, g.box.x0, g.xScale)
	y0, y1 := g.cell(b.y0, g.box.y0, g.yScale), g.cell(b.y1, g.box.y0, g.yScale)
	// Points outside the original grid clamp to a boundary cell. Query
	// bounds clamp identically, so movement cannot produce a false miss.
	for y := y0; y <= y1; y++ {
		if err := it.ctx.Err(); err != nil {
			return err
		}
		for x := x0; x <= x1; x++ {
			for id := d.heads[y*g.side+x]; id != 0; id = d.links[id-1].next {
				if i := int(id-1) - first; i >= 0 && i < len(it.points) {
					it.points[i].check = true
				}
			}
		}
	}
	return nil
}

// Freeze temporal keys in label order before releasing the grid lock.
func (it *ObservationIterator) selectPoints(matchers []*labels.Matcher) (bool, error) {
	x := it.index
	if x == nil || x.kind != pointBody || x.scope != "latest" {
		return false, nil
	}
	q := it.query
	s := q.view.s
	x.mu.RLock()
	defer x.mu.RUnlock()
	if !x.built || x.moving || x.invalid.Load() {
		return false, nil
	}
	d := x.points
	if d == nil || len(d.keys) != len(x.ordered) || d.lastID > q.view.lsn {
		return false, nil
	}
	// Even when some positions are pending, the set of identities may
	// already be complete. Only the changed versions require a lookup.
	behind := x.through < q.view.lsn
	if behind {
		s.indexMu.RLock()
		defer s.indexMu.RUnlock()
		if s.newestSeries > x.through {
			return false, nil
		}
	}
	first, end, bytes := d.selection(matchers)
	n := end - first
	if n == 0 {
		return false, nil
	}
	if err := spend(&q.left.MaxSeries, uint64(n), "series"); err != nil {
		return true, err
	}
	if err := spend(&q.left.MaxBytes, uint64(bytes), "series index bytes"); err != nil {
		return true, err
	}
	if err := q.ReserveBytes(n * pointChoiceBytes); err != nil {
		return true, err
	}
	it.indexBytes = n * pointChoiceBytes
	it.points = make([]pointChoice, n)
	copy(it.points, d.keys[first:end])
	if behind {
		for i := range it.points {
			k := &it.points[i]
			if k.summary.latestLSN != k.lsn {
				k.check = true
				k.lsn = k.summary.latestLSN
			}
		}
	}
	it.candidates.count = n
	it.ordered = true
	it.pointAge = it.maxAgeMS
	if it.pointAge < 0 {
		it.pointAge = time.Duration(*it.chosen[x.name].MaxAge).Milliseconds()
	}
	return true, d.mark(it, first)
}

func (it *ObservationIterator) readPoint(k pointChoice) error {
	ss := k.summary
	ls := *ss.parsedLabels.Load()
	it.current.Labels = ls
	q := it.query
	if it.broad || k.check || k.lsn > q.view.lsn || k.time > it.atMS {
		return it.readCandidate(observationCandidate{id: ss.id, latest: k.lsn, name: ss.name, labels: ls})
	}
	if err := spend(&q.left.MaxObservations, 1, "observation candidates"); err != nil {
		return err
	}
	if err := spend(&q.left.MaxBytes, spatialPointWidth, "spatial index bytes"); err != nil {
		return err
	}
	it.pointUses++
	it.current.Time = k.time
	if it.atMS >= math.MinInt64+it.pointAge && k.time < it.atMS-it.pointAge {
		it.current.Status = "stale"
		return nil
	}
	it.current.CRS, it.current.Type = it.index.schema.DefaultCRS, "Point"
	it.elided = true
	return nil
}

// Move an existing run in place. A short shared lease on the published
// dictionary replaces a lock, pin and materialized record per Point. Take
// locks in the same order as selectPoints. Never perform I/O or allocate
// row buffers under the lease. Any gap uses the general builder.
func (x *spatialIndex) movePoints(n, end uint64) uint64 {
	if x.ctx.Err() != nil || x.invalid.Load() || x.yield.Load() {
		return n
	}
	d, store := x.points, x.store
	x.mu.Lock()
	defer x.mu.Unlock()
	store.indexMu.RLock()
	defer store.indexMu.RUnlock()
	var last *memoryPage
	var conflict bool
	for stop := min(end, n+255); n <= stop; n++ {
		row := store.residentRow(n)
		if row == nil || len(row.page.x) == 0 {
			break
		}
		offset := row.index.id - d.firstID
		if offset >= uint64(len(d.byID)) {
			break
		}
		s := d.byID[offset]
		if s == nil {
			break
		}
		r := &s.latest
		if row.time <= r.time {
			continue
		}
		page := row.page
		if page != last {
			last = page
			conflict = columnsConflict(page.observation, x.schema.ObservationAttributes, true) ||
				columnsConflict(page.point, x.schema.PointAttributes, false)
		}
		a, b := page.x[row.slot], page.y[row.slot]
		r.time, r.lsn, r.box, r.conflict = row.time, n, spatialBox{a, b, a, b}, conflict || row.crs != x.schema.DefaultCRS
		d.place(s)
	}
	return n
}

// Treat a whole page with an incompatible attribute as inconclusive. The
// ordinary path checks the actual sparse values before reporting an error.
func columnsConflict(cols []memoryAttributeColumn, fields map[string]string, obs bool) bool {
	for i := range cols {
		c := &cols[i]
		a := [1]nativeAttr{{name: c.name, isText: c.isText}}
		if validateNativeAttrs(a[:], fields, obs) != nil {
			return true
		}
	}
	return false
}
