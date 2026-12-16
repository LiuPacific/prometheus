// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"fmt"
	"math"
	"slices"
	"unsafe"

	readv1 "github.com/prometheus/prometheus/geo/readpb/v1"
	"github.com/prometheus/prometheus/model/labels"
)

// LookupBuffer holds one selector, a small Point row, an optional block
// of scan values and the first result page. Its zero value is ready for
// use. Only sequential lookups may share the buffer, and only after the
// preceding result has been released.
type LookupBuffer struct {
	selection selectionBuffer
	filter    [1]compiledPredicate
	point     seriesPointBuffer
	scan      *seriesScanBuffer
	// Optional per-reader workspace. One shape value block per axis and
	// one output block at most, independent of the largest input shape.
	axis      []float64
	jsonBlock []byte
	first     [8 << 10]byte
}

func (buf *LookupBuffer) reset() {
	// No schema, data pointers or old snapshot may survive the turn.
	buf.selection = selectionBuffer{}
	clear(buf.filter[:])
	buf.point = seriesPointBuffer{}
	if buf.scan != nil {
		buf.scan.release()
	}
}

// Lookup performs a finite set of literal label lookups against this
// snapshot. Each step uses the same selector, schema, projection and limits.
// A nil buffer allocates a private one. Release the result after writing.
func (q *Query) Lookup(ctx context.Context, req *readv1.LookupRequest, maxSamples int, buf *LookupBuffer) (_ *EncodedResult, retErr error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if req == nil || req.Metric == "" || req.Label == "" || req.Label == labels.MetricName ||
		len(req.Values) == 0 || len(req.Values) > 4096 || slices.Contains(req.Values, "") {
		return nil, fmt.Errorf("%w: expected one metric, a label and 1 to 4096 nonempty literal values", ErrInvalidArgument)
	}
	if schemaKind(q.schemas[req.Metric].Geometry) > scanBody {
		return nil, fmt.Errorf("%w: Lookup v1 only supports Point and MultiPoint, use JSON for lines and areas", ErrInvalidArgument)
	}
	steps := int(max(req.Steps, 1))
	if steps > 11001 || steps == 1 && req.StepMs != 0 || steps > 1 &&
		(req.StepMs <= 0 || req.StepMs > math.MaxInt64/int64(steps-1) || req.StartMs > math.MaxInt64-int64(steps-1)*req.StepMs) {
		return nil, fmt.Errorf("%w: invalid lookup interval", ErrInvalidArgument)
	}
	workspace := int(unsafe.Sizeof(*buf)) - len(buf.first) + 1024 + lookupRowScratch + 32*len(req.Values)
	if err := q.ReserveBytes(workspace); err != nil {
		return nil, err
	}
	defer q.ReleaseBytes(workspace)
	if buf == nil {
		buf = new(LookupBuffer)
	}
	defer buf.reset()
	metric := labels.Matcher{Type: labels.MatchEqual, Name: labels.MetricName, Value: req.Metric}
	key := labels.Matcher{Type: labels.MatchEqual, Name: req.Label, Value: req.Values[0]}
	matchers := []*labels.Matcher{&metric, &key}
	var keys *literalSet
	if len(req.Values) > 1 {
		matchers = matchers[:1]
		var small [8]string
		values := append(small[:0], req.Values...)
		slices.Sort(values)
		keys = &literalSet{label: req.Label, values: slices.Compact(values)}
	}
	var predicates []Predicate
	if c := req.Count; c != nil {
		if c.Field != "" {
			predicates = []Predicate{{Op: "geo_attr_ge", Field: c.Field, Number: c.Ge}}
			buf.selection.filter = buf.filter[:]
		} else if c.Ge != 0 {
			return nil, fmt.Errorf("%w: threshold requires a numeric field", ErrInvalidArgument)
		}
	}
	p, err := q.prepareSelection(ctx, matchers, req.StartMs, req.MaxAgeMs, predicates, keys, &buf.selection)
	if err != nil {
		return nil, err
	}
	defer func() { p.finish(retErr) }()
	p.iterator.lookup = buf
	if req.Count != nil {
		p.projectColumns(nil)
	}
	if err := q.ReserveBytes(len(buf.first)); err != nil {
		return nil, err
	}
	out := &EncodedResult{q: q, held: len(buf.first)}
	out.first.data, out.tail = buf.first[:0], &out.first
	defer func() {
		if retErr != nil {
			out.Release()
		}
	}()
	it := p.iterator
	for step := range steps {
		it.atMS = req.StartMs + int64(step)*req.StepMs
		for i := range it.candidates.count {
			candidate := *it.candidates.at(i)
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			it.current.Labels = candidate.labels
			if err := it.readCandidate(candidate); err != nil {
				return nil, err
			}
			if req.Count != nil && it.current.Status == "" {
				if maxSamples <= 0 {
					return nil, fmt.Errorf("%w: count samples", ErrQueryLimit)
				}
				maxSamples--
			}
			if err := p.appendLookup(out, req.Count != nil); err != nil {
				return nil, err
			}
			it.releaseRow()
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (p *PreparedSelection) appendLookup(out *EncodedResult, count bool) error {
	v := p.iterator.At()
	row := lookupRow{observation: v, evaluation: p.iterator.atMS}
	switch {
	case v.Status != "":
		if err := spend(&p.query.left.MaxResults, 1, "diagnostics"); err != nil {
			return err
		}
		if v.Status == "stale" {
			row.kind = readv1.Row_STALE
		}
	case count:
		value, _, err := p.project(v, nil)
		if err != nil {
			return err
		}
		row.kind, row.count = readv1.Row_COUNT, uint64(value)
	default:
		schema := p.schemas[v.Labels.Get(labels.MetricName)]
		members := 1
		if m := v.columns; m != nil {
			if err := m.validate(schema.PointAttributes); err != nil {
				return fmt.Errorf("%w: %s at %d: %w", ErrQuery, v.Labels, v.Time, err)
			}
			row.kind, members = readv1.Row_MULTIPOINT, m.len()
		} else {
			points := v.Points()
			if !points.Next() {
				return fmt.Errorf("%w: missing Point member", ErrQuery)
			}
			row.point = points.At()
			if err := row.point.validate(schema.PointAttributes, false); err != nil {
				return fmt.Errorf("%w: %s at %d: %w", ErrQuery, v.Labels, v.Time, err)
			}
			row.kind = readv1.Row_POINT
		}
		if err := spend(&p.query.left.MaxResults, uint64(members)+1, "geometry rows and members"); err != nil {
			return err
		}
	}
	return row.appendTo(out)
}
