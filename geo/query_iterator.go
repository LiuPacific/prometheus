// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/prometheus/prometheus/model/labels"
)

// ObservationView, including its Labels, is read-only and borrowed until the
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
	points []nativePoint
}

// Points iterates the original members in their stored order.
func (v ObservationView) Points() PointCursor { return PointCursor{points: v.points} }

// PointCursor visits the borrowed members of a single observation.
type PointCursor struct {
	points []nativePoint
	index  int
}

// Next advances to the next member.
func (c *PointCursor) Next() bool {
	if c.index >= len(c.points) {
		return false
	}
	c.index++
	return true
}

// At returns the current member. It is valid after Next returns true.
func (c *PointCursor) At() PointView {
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
	attrs []nativeAttr
}

// Number reads a numeric attribute and reports whether it exists with that type.
func (v attributeView) Number(name string) (float64, bool) {
	a, ok := findNativeAttr(v.attrs, name)
	if !ok || a.isText {
		return 0, false
	}
	return math.Float64frombits(a.bits), true
}

// Text reads a string attribute and reports whether it exists with that type.
func (v attributeView) Text(name string) (string, bool) {
	a, ok := findNativeAttr(v.attrs, name)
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
	err := q.view.visitSeriesSummaries(it.ctx, func(name string, summary *seriesSummary) error {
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
		if record.native != nil {
			err = spend(&q.left.MaxMembers, uint64(len(record.native.points())), "members")
		} else {
			_, err = q.wireMemberCount(it.ctx, record.Body)
		}
		if err != nil {
			return err
		}
	}
	if record.Series != c.name || record.Time != it.current.Time {
		return fmt.Errorf("%w: index mismatch for %s", ErrQuery, c.labels)
	}
	o := record.native
	if o == nil {
		parseBudget := func(n int) error {
			if err := it.ctx.Err(); err != nil {
				return err
			}
			if n < 0 {
				q.readBuffers += n
				q.ReleaseBytes(-n)
				return nil
			}
			return q.reserveRead(uint64(n))
		}
		_, o, err = parseNativeBudget(record.Body, math.MaxInt, nil, parseBudget)
		if err != nil {
			return fmt.Errorf("%w: %s at %d: %w", ErrQuery, c.labels, record.Time, err)
		}
	}
	if err := validateNativeAttrs(o.attrs, schema.ObservationAttributes, true); err != nil {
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
	it.current.attrs = o.attrs
	it.current.points = o.points()
	return it.ctx.Err()
}

// Load the record under the close lock. After this call the iterator either
// holds a resident pin or owns the decoded record or legacy wire body.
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
	key, ok, err := q.latest(it.ctx, c.name, it.atMS)
	if err != nil {
		return Record{}, err
	}
	if !ok {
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
	record, release, hot := s.pinResident(key.lsn)
	if !hot {
		record, _, err = s.log.readQueryRecord(it.ctx, key.lsn, q)
		return record, err
	}
	it.unpin = release
	return record, nil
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
