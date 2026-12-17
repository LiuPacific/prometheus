// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"errors"
	"math"
	"slices"
	"unsafe"

	"github.com/prometheus/prometheus/model/labels"
)

// A catch-up pass borrows at most one mapped part and one decoded page.
// A part is looked up only after a resident miss. The handoff installs
// its readable disk generation before allowing the resident miss.
type spatialReader struct {
	index   *spatialIndex
	now     int64
	chunk   *mappedChunk
	unpin   func()
	page    *columnReadPage
	scratch int
}

func (r *spatialReader) closePart() {
	if r.chunk != nil {
		r.chunk.close()
		r.chunk = nil
		r.unpin()
	}
}

func (r *spatialReader) close() {
	r.closePart()
	r.page = nil
	r.index.release(r.scratch)
}

func (r *spatialReader) workspace(n int) error {
	if n > r.scratch {
		if !r.index.reserve(n - r.scratch) {
			return errSpatialBudget
		}
		r.scratch = n
	}
	return nil
}

// A latest-only rebuild can skip the entire superseded history. Capture
// the dictionary and cut at the same instant, then read in physical order.
func (r *spatialReader) latest(through *uint64) error {
	s := r.index.store
	s.indexMu.RLock()
	n := len(s.summaries)
	if !r.index.reserve(8 * n) {
		s.indexMu.RUnlock()
		return errSpatialBudget
	}
	defer r.index.release(8 * n)
	keys := make([]uint64, 0, n)
	*through = s.last
	for _, ss := range s.summaries {
		if ls := ss.parsedLabels.Load(); ls != nil && ls.Get(labels.MetricName) != r.index.name {
			continue
		}
		keys = append(keys, ss.latestLSN)
	}
	s.indexMu.RUnlock()
	slices.Sort(keys)
	for _, n := range keys {
		if err := r.add(n); err != nil {
			return err
		}
	}
	return nil
}

// Directory entries borrow only immutable identity data. All updates to
// the index come from the same worker, so it can read its map lock-free.
func (r *spatialReader) series(id uint64, name string) (*spatialSeries, error) {
	x := r.index
	if s := x.series[id]; s != nil {
		return s, nil
	}
	store := x.store
	store.indexMu.RLock()
	ss := store.summaries[name]
	store.indexMu.RUnlock()
	if ss == nil || ss.id != id {
		return nil, errSpatialRead
	}
	ls := ss.parsedLabels.Load()
	if ls == nil {
		if !x.reserve(96 + 2*len(name)) {
			return nil, errSpatialBudget
		}
		var err error
		ls, err = ss.decodeLabels()
		x.release(96 + 2*len(name))
		if err != nil {
			return nil, err
		}
	}
	if ls.Get(labels.MetricName) != x.name {
		return nil, nil
	}
	if len(x.series) == x.slots {
		if !x.reserve(spatialSeriesBytes) {
			return nil, errSpatialBudget
		}
		x.slots++
	}
	s := &spatialSeries{summary: ss}
	x.mu.Lock()
	x.series[id] = s
	x.ordered = append(x.ordered, s)
	x.mu.Unlock()
	return s, nil
}

// Keep only a time and an LSN for observations that have yet to enter
// the sliding window. A clock tick will read them from the original store.
func (r *spatialReader) target(id uint64, name string, t int64, n uint64) (*spatialSeries, error) {
	x := r.index
	if x.window > 0 && t < windowStart(r.now, x.window) {
		return nil, nil
	}
	s, err := r.series(id, name)
	if s == nil || err != nil {
		return nil, err
	}
	switch x.scope {
	case "latest":
		if s.latest.lsn != 0 && t <= s.latest.time {
			return nil, nil
		}
	case "window":
		if t > r.now {
			x.mu.Lock()
			defer x.mu.Unlock()
			f, err := growSpatial(x, x.future, int(unsafe.Sizeof(spatialFuture{})))
			if err != nil {
				return nil, err
			}
			x.future = append(f, spatialFuture{t, n})
			x.next = min(x.next, t)
			return nil, nil
		}
	}
	return s, nil
}

func (r *spatialReader) add(n uint64) error {
	x := r.index
	if err := x.ctx.Err(); err != nil {
		return err
	}
	if x.yield.Load() {
		return errSpatialBudget
	}
	if x.invalid.Load() {
		return errSpatialRead
	}
	if v := r.chunk; v != nil && v.p.Min <= n && v.p.Max >= n {
		if i := v.find(n); i >= 0 {
			return r.disk(i, n)
		}
	}
	s := x.store
	s.indexMu.RLock()
	hot := s.residentRow(n)
	if hot == nil {
		s.indexMu.RUnlock()
		return r.open(n)
	}
	page := hot.page
	if len(page.x) != 0 {
		// Never allocate or pin a complete observation for scalar values.
		id, name, t := hot.index.id, hot.index.name, hot.time
		slot := hot.slot
		row := x.pointEntry(t, n, hot.crs, page.x[slot], page.y[slot],
			attributeView{columns: page.observation, slot: slot},
			attributeView{columns: page.point, slot: slot})
		s.indexMu.RUnlock()
		series, err := r.target(id, name, t, n)
		if err != nil || series == nil {
			return err
		}
		return x.install(series, row)
	}
	rec := hot.borrowed()
	b := s.budget
	b.mu.Lock()
	pinned := b.pinReadPage(page)
	b.mu.Unlock()
	if !pinned {
		if err := r.workspace(copySize(rec, nil) + int(unsafe.Sizeof(columnReadPage{}))); err != nil {
			s.indexMu.RUnlock()
			return err
		}
		rec = ownedRecord(rec, nil)
	}
	s.indexMu.RUnlock()
	if pinned {
		defer s.unpinReadPage(page)
	}
	series, err := r.target(rec.SeriesID, rec.Series, rec.Time, n)
	if err != nil || series == nil {
		return err
	}
	return x.addGeometry(series, rec, n)
}

func (r *spatialReader) open(n uint64) error {
	r.closePart()
	x := r.index
	d := x.store.storage
	m, unpin := d.pinReadable()
	for p, err := range m.coveringLSN(x.ctx, n) {
		if err != nil {
			unpin()
			return err
		}
		v, err := mapQueryChunk(d.partDir(p), p, &d.mappings)
		if err != nil {
			unpin()
			return err
		}
		i := v.find(n)
		if i < 0 {
			v.close()
			continue
		}
		r.chunk, r.unpin = v, unpin
		return r.disk(i, n)
	}
	unpin()
	return errSpatialRead
}

func (r *spatialReader) disk(i int, n uint64) error {
	v, x := r.chunk, r.index
	row, err := v.nativeRow(i, true)
	if err != nil {
		return err
	}
	s, err := r.target(row.id, borrowedHistoryText(row.series), row.time, n)
	if err != nil || s == nil {
		return err
	}
	ref := row.column
	raw, err := v.columnPage(ref.diskPageRef, true)
	if err != nil {
		return err
	}
	if pagedColumnScan(raw) {
		return r.paged(s, row, n, raw)
	}
	if v.columns.rows == nil {
		l := DefaultQueryLimits()
		l.MaxBytes = max(256<<10, len(raw)*4)
		if err := r.workspace(l.MaxBytes + int(unsafe.Sizeof(columnReadPage{}))); err != nil {
			return err
		}
		if r.page == nil {
			r.page = new(columnReadPage)
		}
		v.columns.rows, err = r.page.decode(raw, l)
		if err != nil {
			return err
		}
	}
	if len(v.columns.rows) != int(ref.count) || int(ref.index) >= len(v.columns.rows) {
		return errNativePart
	}
	rec := v.columns.rows[ref.index]
	if err := checkColumnRecord(row, rec); err != nil {
		return err
	}
	return x.addGeometry(s, rec, n)
}

// The encoded size of a compressed scan is a poor bound on decoded
// memory. Project just the axes. Reuse the decoder budget after each
// physical page and pay for exactly one pair of axes across the scan.
func (r *spatialReader) paged(s *spatialSeries, row nativePartRow, n uint64, raw []byte) error {
	x := r.index
	entry := spatialRow{time: row.time, lsn: n}
	if row.kind != x.kind {
		entry.conflict = true
		return x.install(s, entry)
	}
	const page = 256 << 10
	q := NewQuery(View{}, nil, QueryLimits{MaxBytes: page, MaxMembers: math.MaxInt})
	q.projection = &columnProjection{xy: true, schema: x.schema}
	q.left.MaxBytes = math.MaxInt
	if err := r.workspace(page + int(unsafe.Sizeof(columnReadPage{}))); err != nil {
		return err
	}
	var cols memberColumns
	err := walkColumnScan(raw, row, q, false, func(lo, total int, piece Record) error {
		if err := x.ctx.Err(); err != nil {
			return err
		}
		if lo == 0 {
			entry.conflict = piece.CRS != x.schema.DefaultCRS
			entry.count = uint32(total)
			if err := r.workspace(page + int(unsafe.Sizeof(columnReadPage{})) + total*16); err != nil {
				return err
			}
			cols.x, cols.y = make([]float64, total), make([]float64, total)
		}
		copy(cols.x[lo:], piece.native.columns.x)
		copy(cols.y[lo:], piece.native.columns.y)
		q.readBuffers, q.memoryLeft = 0, page
		return nil
	})
	if errors.Is(err, ErrQuery) {
		entry.conflict = true
	} else if err != nil {
		return err
	}
	return x.addColumns(s, entry, &cols)
}

func (x *spatialIndex) point(r Record, n uint64) spatialRow {
	o := r.native
	obs, point := attributeView{attrs: o.attrs}, attributeView{attrs: o.point.attrs}
	a, b := o.point.x, o.point.y
	if p := o.pointPage; p != nil {
		a, b = p.x[o.pointSlot], p.y[o.pointSlot]
		obs = attributeView{columns: p.observation, slot: o.pointSlot}
		point = attributeView{columns: p.point, slot: o.pointSlot}
	}
	return x.pointEntry(r.Time, n, r.CRS, a, b, obs, point)
}

func (x *spatialIndex) pointEntry(t int64, n uint64, crs string, a, b float64, obs, point attributeView) spatialRow {
	bad := x.kind != pointBody || crs != x.schema.DefaultCRS ||
		obs.validate(x.schema.ObservationAttributes, true) != nil ||
		point.validate(x.schema.PointAttributes, false) != nil
	return spatialRow{time: t, lsn: n, box: spatialBox{a, b, a, b}, count: 1, conflict: bad}
}

func (x *spatialIndex) addGeometry(s *spatialSeries, r Record, n uint64) error {
	c := r.native.columns
	// Single-row writes can keep a scalar Point in the same Head slot
	// that holds a scan. Only column-backed observations have member axes.
	if c == nil {
		return x.install(s, x.point(r, n))
	}
	if len(c.x) != len(c.y) || c.len() != len(c.x) {
		return errors.New("incomplete Geo spatial columns")
	}
	row := spatialRow{time: r.Time, lsn: n, count: uint32(c.len())}
	row.conflict = r.native.bodyKind() != x.kind || r.CRS != x.schema.DefaultCRS ||
		validateNativeAttrs(r.native.attrs, x.schema.ObservationAttributes, true) != nil || c.validate(x.schema.PointAttributes) != nil
	return x.addColumns(s, row, c)
}

func (x *spatialIndex) addColumns(s *spatialSeries, row spatialRow, c *memberColumns) error {
	if !row.conflict {
		var err error
		row.box, err = columnBounds(x.ctx, c)
		if err != nil {
			return err
		}
		if x.kind == scanBody && c.len() >= minGridMembers {
			grid := newSpatialGrid(row.box, c.len())
			words := grid.words(c.len())
			if !x.reserve(4 * words) {
				return errSpatialBudget
			}
			row.grid = make([]uint32, words)
			if err := grid.fill(x.ctx, c, row.grid); err != nil {
				return err
			}
		}
	}
	return x.install(s, row)
}
