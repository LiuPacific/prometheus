// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/prometheus/prometheus/model/labels"
)

// ObservationView is read-only. It and its labels are borrowed until the
// observation iterator's next Next or Close. Copy data that must outlive it.
// Status is empty for an observation, "missing" for an absent one, and "stale"
// for an expired one. Time is the observation time for valid and stale rows.
type ObservationView struct {
	Labels labels.Labels
	Time   int64
	Type   string
	CRS    string
	Status string

	attributeView
	points  []nativePoint
	page    *memoryPage
	columns *memberColumns
}

// Points iterates the original members in their stored order.
func (v ObservationView) Points() PointCursor {
	return PointCursor{points: v.points, columns: v.columns, page: v.page, slot: v.slot}
}

// PointCursor visits the borrowed members of a single observation.
type PointCursor struct {
	page    *memoryPage
	slot    uint32
	columns *memberColumns
	points  []nativePoint
	index   int
}

// Next advances to the next member.
func (c *PointCursor) Next() bool {
	length := len(c.points)
	switch {
	case c.page != nil:
		length = 1
	case c.columns != nil:
		length = c.columns.len()
	}
	if c.index >= length {
		return false
	}
	c.index++
	return true
}

// At returns the current member. It is valid after Next returns true.
func (c *PointCursor) At() PointView {
	if p := c.page; p != nil {
		return PointView{X: p.x[c.slot], Y: p.y[c.slot], attributeView: attributeView{columns: p.point, slot: c.slot}}
	}
	if c.columns != nil {
		i := c.index - 1
		p := PointView{attributeView: attributeView{columns: c.columns.attrs, slot: uint32(i)}}
		if len(c.columns.x) > 0 {
			p.X, p.Y = c.columns.x[i], c.columns.y[i]
		}
		return p
	}
	p := &c.points[c.index-1]
	return PointView{X: p.x, Y: p.y, attributeView: attributeView{attrs: p.attrs}}
}

// PointView exposes read-only member coordinates and attributes. It is valid
// until the next PointCursor.Next or the outer iterator's next Next or Close.
type PointView struct {
	X, Y float64
	attributeView
}

// Attribute access on observation and point views preserves missing values.
type attributeView struct {
	attrs   []nativeAttr
	columns []memoryAttributeColumn
	slot    uint32
}

func (v attributeView) lookup(name string) (nativeAttr, bool) {
	if v.columns != nil {
		i, ok := slices.BinarySearchFunc(v.columns, name, func(c memoryAttributeColumn, n string) int { return strings.Compare(c.name, n) })
		if !ok {
			return nativeAttr{}, false
		}
		for ; i < len(v.columns) && v.columns[i].name == name; i++ {
			if a, ok := v.columns[i].at(v.slot); ok {
				return a, true
			}
		}
		return nativeAttr{}, false
	}
	a, ok := findNativeAttr(v.attrs, name)
	if !ok {
		return nativeAttr{}, false
	}
	return *a, true
}

func (v attributeView) validate(fields map[string]string, obs bool) error {
	for i := range v.columns {
		c := &v.columns[i]
		if _, ok := c.lookup(v.slot); ok {
			a := [1]nativeAttr{{name: c.name, isText: c.isText}}
			if err := validateNativeAttrs(a[:], fields, obs); err != nil {
				return err
			}
		}
	}
	return validateNativeAttrs(v.attrs, fields, obs)
}

func (v attributeView) visit(yield func(nativeAttr)) {
	for _, a := range v.attrs {
		yield(a)
	}
	for i := range v.columns {
		if a, ok := v.columns[i].at(v.slot); ok {
			yield(a)
		}
	}
}

// Number reads a numeric attribute and reports whether it exists with that type.
func (v attributeView) Number(name string) (float64, bool) {
	a, ok := v.lookup(name)
	if !ok || a.isText {
		return 0, false
	}
	return math.Float64frombits(a.bits), true
}

// Text reads a string attribute and reports whether it exists with that type.
func (v attributeView) Text(name string) (string, bool) {
	a, ok := v.lookup(name)
	if !ok || !a.isText {
		return "", false
	}
	return a.text, true
}

type observationCandidate struct {
	name   string
	labels labels.Labels
}

// ObservationIterator selects the latest visible observation per matching series.
// Use it sequentially with its Query, and Close it when abandoning iteration.
type ObservationIterator struct {
	projection *columnProjection
	query      *Query
	ctx        context.Context
	chosen     map[string]MetricSchema
	atMS       int64
	maxAgeMS   int64 // Negative selects the metric's configured age.
	candidates []observationCandidate
	indexBytes int
	current    ObservationView
	unpin      func()
	rowBytes   int
	closed     bool
	err        error
}

// Select binds the selector and prepares candidates on this query's snapshot.
// It reads no observation bodies. The caller must Close a successful iterator.
func (q *Query) Select(ctx context.Context, matchers []*labels.Matcher, atMS int64, maxAgeMS *int64) (*ObservationIterator, error) {
	chosen, err := q.Bind(matchers, maxAgeMS)
	if err != nil {
		return nil, err
	}
	return q.selectBound(ctx, matchers, atMS, maxAgeMS, chosen)
}

func (q *Query) selectBound(ctx context.Context, matchers []*labels.Matcher, atMS int64, maxAgeMS *int64, chosen map[string]MetricSchema) (*ObservationIterator, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	it := &ObservationIterator{query: q, ctx: ctx, chosen: chosen, atMS: atMS, maxAgeMS: -1}
	if maxAgeMS != nil {
		it.maxAgeMS = *maxAgeMS
	}
	if len(chosen) == 0 {
		return it, nil
	}
	s := q.view.s
	if s == nil {
		return nil, fmt.Errorf("%w: GeoStore is unavailable", ErrQuery)
	}
	if err := it.selectSeries(s, matchers); err != nil {
		it.Close()
		return nil, err
	}
	slices.SortFunc(it.candidates, func(a, b observationCandidate) int { return labels.Compare(a.labels, b.labels) })
	if err := ctx.Err(); err != nil {
		it.Close()
		return nil, err
	}
	return it, nil
}

func (it *ObservationIterator) selectSeries(s *Store, matchers []*labels.Matcher) error {
	s.filesMu.RLock()
	defer s.filesMu.RUnlock()
	if s.closed {
		return errClosed
	}
	q := it.query
	err := q.view.visitMatchingSeries(it.ctx, matchers, func(name string, summary *seriesSummary) error {
		if err := spend(&q.left.MaxBytes, uint64(len(name)), "series index bytes"); err != nil {
			return err
		}
		cached := summary.parsedLabels.Load()
		if cached == nil {
			temporary := 96 + len(name)*2
			if err := q.ReserveBytes(temporary); err != nil {
				return err
			}
			defer q.ReleaseBytes(temporary)
			var parsed labels.Labels
			if err := json.Unmarshal([]byte(name), &parsed); err != nil {
				return err
			}
			summary.parsedLabels.CompareAndSwap(nil, &parsed)
			cached = summary.parsedLabels.Load()
		}
		ls := *cached
		if _, ok := it.chosen[ls.Get(labels.MetricName)]; !ok || !matchesSeries(ls, matchers) {
			return nil
		}
		if err := spend(&q.left.MaxSeries, 1, "series"); err != nil {
			return err
		}
		// Summary keys are unique and cached labels are immutable. The reservation
		// covers the growing candidate slice; sorting runs in place.
		return it.addCandidate(name, ls, 96+len(name))
	})
	if err == nil && len(it.candidates) == 0 {
		if ls, ok := expectedKey(it.chosen, matchers); ok {
			// An empty internal series name represents a key that never reported.
			err = it.addCandidate("", ls, 96+labelContentBytes(ls))
		}
	}
	return err
}

func (it *ObservationIterator) addCandidate(name string, ls labels.Labels, bytes int) error {
	if err := it.query.ReserveBytes(bytes); err != nil {
		return err
	}
	it.indexBytes += bytes
	it.candidates = append(it.candidates, observationCandidate{name: name, labels: ls})
	return nil
}

// Next advances to a valid observation or a diagnostic row. It releases the
// preceding view, including its storage pin and any decode buffers.
func (it *ObservationIterator) Next() bool {
	if it.closed {
		return false
	}
	it.releaseRow()
	if it.err = it.ctx.Err(); it.err != nil || len(it.candidates) == 0 {
		it.Close()
		return false
	}
	c := it.candidates[0]
	it.candidates = it.candidates[1:]
	it.current.Labels = c.labels
	if it.err = it.readCandidate(c); it.err != nil {
		it.Close()
		return false
	}
	return true
}

func (it *ObservationIterator) readCandidate(c observationCandidate) error {
	q := it.query
	// The decoders reserve via Query. Transfer only this call's reservations to
	// the row before returning, including on an error partway through decoding.
	before := q.readBuffers
	defer func() {
		it.rowBytes = q.readBuffers - before
		q.readBuffers = before
	}()
	schema := it.chosen[c.labels.Get(labels.MetricName)]
	record, err := it.loadCandidate(c, schema)
	if err != nil || it.current.Status != "" {
		return err
	}
	if it.unpin != nil {
		if err := spend(&q.left.MaxBytes, uint64(record.wireBodySize()), "hot observation bytes"); err != nil {
			return err
		}
		err = spend(&q.left.MaxMembers, uint64(record.native.memberCount()), "members")
		if err != nil {
			return err
		}
	}
	if record.Series != c.name || record.Time != it.current.Time {
		return fmt.Errorf("%w: index mismatch for %s", ErrQuery, c.labels)
	}
	o := record.native
	it.current.attrs = o.attrs
	if page := o.pointPage; page != nil {
		it.current.page = page
		it.current.attributeView = attributeView{columns: page.observation, slot: o.pointSlot}
	}
	if err := it.current.validate(schema.ObservationAttributes, true); err != nil {
		return fmt.Errorf("%w: %s at %d: %w", ErrQuery, c.labels, record.Time, err)
	}
	if o.scan != (schema.Geometry == "multipoint") {
		return fmt.Errorf("%w: %s at %d: observation shape conflicts with declared %s", ErrQuery, c.labels, record.Time, schema.Geometry)
	}
	it.current.Type = "Point"
	if o.scan {
		it.current.Type = "MultiPoint"
	}
	it.current.CRS = record.CRS
	if o.columns != nil {
		it.current.columns = o.columns
	} else if o.pointPage == nil {
		it.current.points = o.points()
	}
	return it.ctx.Err()
}

// Load the record under the close lock. After this call the iterator either
// holds a resident pin or owns the decoded columns.
func (it *ObservationIterator) loadCandidate(c observationCandidate, schema MetricSchema) (Record, error) {
	q := it.query
	s := q.view.s
	s.filesMu.RLock()
	defer s.filesMu.RUnlock()
	if s.closed {
		return Record{}, errClosed
	}
	if c.name == "" {
		it.current.Status = "missing"
		return Record{}, nil
	}
	if it.projection != nil {
		it.projection.schema = schema
		q.projection = it.projection
		defer func() { q.projection = nil }()
	}
	key, err := q.latest(it.ctx, c.name, it.atMS)
	if err != nil {
		return Record{}, err
	}
	if key.lsn == 0 {
		it.current.Status = "missing"
		return Record{}, nil
	}
	it.current.Time = key.time
	age := it.maxAgeMS
	if age < 0 {
		age = time.Duration(*schema.MaxAge).Milliseconds()
	}
	if it.atMS >= math.MinInt64+age && key.time < it.atMS-age {
		it.current.Status = "stale"
		return Record{}, nil
	}
	if key.exact.native != nil {
		return key.exact, nil
	}
	record, release, hot, err := s.borrowResident(key.lsn, q, it.projection)
	if err != nil {
		return Record{}, err
	}
	if !hot {
		return q.readArchived(it.ctx, c.name, key.lsn, nil)
	}
	it.unpin = release
	return record, nil
}

func (q *Query) readArchived(ctx context.Context, series string, n uint64, source *mappedChunk) (Record, error) {
	s := q.view.s
	before := q.columnStats
	// Enable cache admission only for a query under its file lease.
	// Recovery, validation and historical comparisons also use column readers.
	q.archiveSeries = series
	record, _, err := s.log.readQueryRecord(ctx, n, q, source)
	q.archiveSeries = ""
	if err == nil && s.budget != nil {
		if source != nil {
			s.budget.recent.reads[2].Add(1)
		} else {
			s.budget.recent.reads[3].Add(1)
		}
	}
	if m := s.metrics; m != nil && before != q.columnStats {
		m.decodedColumns.Add(float64(q.columnStats.columns - before.columns))
		m.decodedColumnBytes.Add(float64(q.columnStats.bytes - before.bytes))
		m.decodedColumnValues.Add(float64(q.columnStats.values - before.values))
		m.skippedColumns.Add(float64(q.columnStats.skipped - before.skipped))
	}
	return record, err
}

// At borrows the observation or diagnostic reached by the last successful Next.
func (it *ObservationIterator) At() ObservationView { return it.current }

// Err reports a failure that stopped iteration.
func (it *ObservationIterator) Err() error { return it.err }

func (it *ObservationIterator) releaseRow() {
	it.current = ObservationView{}
	if it.unpin != nil {
		it.unpin()
		it.unpin = nil
	}
	if it.rowBytes != 0 {
		it.query.ReleaseBytes(it.rowBytes)
		it.rowBytes = 0
	}
}

// Close releases the current row and candidate reservations. It is idempotent.
func (it *ObservationIterator) Close() {
	if it.closed {
		return
	}
	it.closed = true
	it.releaseRow()
	it.candidates = nil
	it.query.ReleaseBytes(it.indexBytes)
	it.indexBytes = 0
}
