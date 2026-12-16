// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"unicode/utf8"
	"unsafe"

	"github.com/prometheus/prometheus/model/labels"
)

// LookupJSON evaluates an unfiltered selector against this snapshot.
// It accepts ordinary matchers, including regular expressions. Release
// the encoded result before passing the buffer to another lookup.
func (q *Query) LookupJSON(ctx context.Context, matchers []*labels.Matcher, atMS int64, maxAgeMS *int64, buf *LookupBuffer) (*EncodedResult, error) {
	const scratch = int(unsafe.Sizeof(*buf)) - len(buf.first)
	if err := q.ReserveBytes(scratch); err != nil {
		return nil, err
	}
	defer q.ReleaseBytes(scratch)
	if buf == nil {
		buf = new(LookupBuffer)
	}
	defer buf.reset()
	stage, err := q.prepareSelection(ctx, matchers, atMS, maxAgeMS, nil, nil, &buf.selection)
	if err != nil {
		return nil, err
	}
	stage.iterator.lookup = buf
	return stage.GeometryJSON()
}

// GeometryJSON serializes an unfiltered instant selection directly from
// borrowed views. Each row is validated before it is released. Until the
// entire response succeeds, even the first page is private.
func (p *PreparedSelection) GeometryJSON() (_ *EncodedResult, retErr error) {
	if p.iterator == nil || len(p.plan.members) != 0 {
		return nil, fmt.Errorf("%w: expected an open, unfiltered selection", ErrQuery)
	}
	defer func() { p.finish(retErr) }()
	rows, diag := &jsonPages{}, &jsonPages{}
	rows.q, diag.q = p.query, p.query
	defer func() {
		diag.Release()
		if retErr != nil {
			rows.Release()
		}
	}()
	if buf := p.iterator.lookup; buf != nil {
		if err := p.query.ReserveBytes(len(buf.first)); err != nil {
			return nil, err
		}
		rows.first.data, rows.tail, rows.held = buf.first[:0], &rows.first, len(buf.first)
	}
	rows.raw(`{"status":"success","data":{"observations":[`)
	var observed, diagnosed bool
	for p.iterator.Next() {
		v := p.iterator.At()
		if v.Status != "" {
			if diagnosed {
				diag.raw(",")
			}
			diagnosed = true
			diag.key(v.Labels)
			diag.raw(`,"code":`)
			diag.text(v.Status)
			if v.Status == "stale" {
				diag.raw(`,"observation_ms":`)
				diag.integer(v.Time)
			}
			diag.raw("}")
			if diag.err != nil {
				return nil, diag.err
			}
			continue
		}
		if observed {
			rows.raw(",")
		}
		observed = true
		if err := p.encodeObservation(rows, v); err != nil {
			return nil, err
		}
	}
	if err := p.iterator.Err(); err != nil {
		return nil, err
	}
	if err := p.ctx.Err(); err != nil {
		return nil, err
	}
	rows.raw(`],"diagnostics":[`)
	if rows.err != nil {
		return nil, rows.err
	}
	if diagnosed {
		// Join the two lists in wire order. Transfer ownership, including
		// the current (not yet closed) page, without copying the body.
		rows.size += len(rows.tail.data) + diag.size
		rows.tail.next, rows.tail = &diag.first, diag.tail
		rows.held += diag.held
		diag.q = nil
	}
	rows.raw(`],"evaluation_ms":`)
	rows.integer(p.iterator.atMS)
	rows.raw("}}")
	if rows.err != nil {
		return nil, rows.err
	}
	rows.size += len(rows.tail.data)
	if rows.size > DefaultQueryLimits().MaxBytes {
		return nil, ErrQueryLimit
	}
	return &rows.EncodedResult, nil
}

func (p *PreparedSelection) encodeObservation(w *jsonPages, v ObservationView) error {
	w.key(v.Labels)
	w.raw(`,"observation_ms":`)
	w.integer(v.Time)
	w.raw(`,"geometry":`)
	w.text(v.Type)
	w.raw(`,"crs":`)
	w.text(v.CRS)
	w.attrs(v.attributeView)
	if c, ok := v.Coordinates(); ok {
		if err := spend(&p.query.left.MaxResults, uint64(c.columns.len()+1), "geometry vertices and row"); err != nil {
			return err
		}
		if buf := p.iterator.lookup; buf != nil && c.columns.len() >= 1024 && w.tail == &w.first && cap(w.tail.data) == len(buf.first) {
			// Coalesce a large row into one write. Retain at most one
			// block per bounded lookup workspace, and fall back to the
			// regular pages when the request cannot fund it.
			const size = 64 << 10
			if w.q.ReserveBytes(size) == nil {
				if buf.jsonBlock == nil {
					buf.jsonBlock = make([]byte, 0, size)
				}
				w.tail.data = append(buf.jsonBlock[:0], w.tail.data...)
				w.held += size
			}
		}
		w.raw(`,"coordinates":`)
		if _, err := c.encode(p.ctx, w); err != nil {
			return err
		}
		w.raw("}")
		return w.err
	}
	w.raw(`,"points":[`)
	if v.columns != nil {
		if err := v.columns.validate(p.schemas[v.Labels.Get(labels.MetricName)].PointAttributes); err != nil {
			return fmt.Errorf("%w: %s at %d: %w", ErrQuery, v.Labels, v.Time, err)
		}
	}
	points := v.Points()
	for points.Next() {
		if points.index%256 == 1 {
			if err := p.ctx.Err(); err != nil {
				return err
			}
		}
		point := points.At()
		if v.columns == nil {
			if err := point.validate(p.schemas[v.Labels.Get(labels.MetricName)].PointAttributes, false); err != nil {
				return fmt.Errorf("%w: %s at %d: %w", ErrQuery, v.Labels, v.Time, err)
			}
		}
		if err := spend(&p.query.left.MaxResults, 1, "geometry members"); err != nil {
			return err
		}
		if points.index > 1 {
			w.raw(",")
		}
		w.raw(`{"x":`)
		w.number(point.X)
		w.raw(`,"y":`)
		w.number(point.Y)
		w.attrs(point.attributeView)
		w.raw("}")
		if w.err != nil {
			return w.err
		}
	}
	w.raw("]}")
	if w.err != nil {
		return w.err
	}
	return spend(&p.query.left.MaxResults, 1, "geometry rows")
}

// size counts closed pages until the last page has been filled. The
// maximum escaped size is checked before each bounded append.
type jsonPages struct {
	EncodedResult
	err error
}

func (w *jsonPages) room(n int) bool {
	if w.err != nil {
		return false
	}
	if w.tail != nil && n <= cap(w.tail.data)-len(w.tail.data) {
		return true
	}
	return w.next(n)
}

func (w *jsonPages) next(n int) bool {
	page := resultPageBytes
	if w.tail != nil {
		w.size += len(w.tail.data)
	} else if n <= 1024 {
		page = 1024
	}
	if w.size >= DefaultQueryLimits().MaxBytes || n > page {
		w.err = ErrQueryLimit
		return false
	}
	w.err = w.addPage(page)
	return w.err == nil
}

func (w *jsonPages) raw(literal string) {
	if w.room(len(literal)) {
		w.tail.data = append(w.tail.data, literal...)
	}
}

func (w *jsonPages) text(s string) {
	if len(s) <= 1024 {
		if w.room(2 + 6*len(s)) {
			w.tail.data = appendJSONText(w.tail.data, columnStringBytes(s))
		}
		return
	}
	// Never allocate or resize an output page to match a long string.
	// Each chunk is a whole UTF-8 prefix. Share the surrounding quotes.
	w.raw(`"`)
	for s != "" {
		end := min(len(s), 1024)
		for end < len(s) && end > 0 && !utf8.RuneStart(s[end]) {
			end--
		}
		if end == 0 {
			end = min(len(s), 1024)
		}
		if !w.room(6*end + 2) {
			return
		}
		b, _ := json.Marshal(s[:end])
		w.tail.data = append(w.tail.data, b[1:len(b)-1]...)
		s = s[end:]
	}
	w.raw(`"`)
}

func (w *jsonPages) key(ls labels.Labels) {
	w.raw(`{"labels":{`)
	first := true
	ls.Range(func(l labels.Label) {
		if !first {
			w.raw(",")
		}
		first = false
		w.text(l.Name)
		w.raw(":")
		w.text(l.Value)
	})
	w.raw("}")
}

func (w *jsonPages) attrs(src attributeView) {
	var started bool
	src.visit(func(a nativeAttr) {
		if !started {
			w.raw(`,"attrs":{`)
			started = true
		} else {
			w.raw(",")
		}
		w.text(a.name)
		w.raw(":")
		if a.isText {
			w.text(a.text)
		} else {
			w.number(math.Float64frombits(a.bits))
		}
	})
	if started {
		w.raw("}")
	}
}

func (w *jsonPages) integer(n int64) {
	if w.room(20) {
		w.tail.data = strconv.AppendInt(w.tail.data, n, 10)
	}
}

func (w *jsonPages) number(x float64) {
	if w.room(32) {
		w.tail.data = appendJSONNumber(w.tail.data, x)
	}
}
