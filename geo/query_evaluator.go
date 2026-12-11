// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/prometheus/prometheus/model/labels"
)

// PreparedSelection binds a single Geo stage to one snapshot. Call Geometry or
// Projected once to consume its observations, or Close to abandon the stage.
type PreparedSelection struct {
	query    *Query
	ctx      context.Context
	schemas  map[string]MetricSchema
	plan     filterPlan
	iterator *ObservationIterator
	metrics  *storeMetrics
	before   QueryLimits
	start    time.Time
}

// PrepareSelection binds and validates predicates before preparing the storage
// selector. Observation bodies are first read by Geometry or Projected.
func (q *Query) PrepareSelection(ctx context.Context, matchers []*labels.Matcher, atMS int64, maxAgeMS *int64, predicates []Predicate) (*PreparedSelection, error) {
	chosen, err := q.Bind(matchers, maxAgeMS)
	if err != nil {
		return nil, err
	}
	stage := &PreparedSelection{query: q, ctx: ctx, schemas: chosen}
	stage.plan, err = q.prepareFilters(ctx, chosen, predicates)
	if err != nil {
		return nil, err
	}
	if len(chosen) != 0 && q.view.s != nil && q.view.s.metrics != nil {
		stage.metrics, stage.before, stage.start = q.view.s.metrics, q.left, time.Now()
	}
	stage.iterator, err = q.selectBound(ctx, matchers, atMS, maxAgeMS, chosen)
	if err != nil {
		stage.finish(err)
		return nil, err
	}
	return stage, nil
}

// Close releases the selector and compiled predicates. It is idempotent.
func (p *PreparedSelection) Close() {
	if p.iterator != nil {
		p.finish(p.ctx.Err())
	}
}

func (p *PreparedSelection) finish(err error) {
	if p.iterator != nil {
		p.iterator.Close()
		p.iterator = nil
	}
	p.query.ReleaseBytes(p.plan.held)
	p.plan = filterPlan{}
	if p.metrics != nil {
		p.metrics.observeQuery("latest", p.start, p.before, p.query.left, err)
	}
}

// Geometry returns owned rows and diagnostics, including fresh, empty scans.
// The caller releases the result after its last consumer.
func (p *PreparedSelection) Geometry() (_ *GeometryResult, retErr error) {
	if p.iterator == nil {
		return nil, fmt.Errorf("%w: selection already closed", ErrQuery)
	}
	defer func() { p.finish(retErr) }()
	g := p.query.geometry(p.schemas, nil)
	defer func() {
		if retErr != nil {
			g.Release()
		}
	}()
	for p.iterator.Next() {
		v := p.iterator.At()
		if err := g.reserve(32 + labelContentBytes(v.Labels)); err != nil {
			return nil, err
		}
		owned := v.Labels.Copy()
		if v.Status != "" {
			if err := g.reserve(80); err != nil {
				return nil, err
			}
			d := Diagnostic{Labels: owned, Code: v.Status}
			if v.Status == "stale" {
				t := v.Time
				d.ObservationTime = &t
			}
			g.Diagnostics = append(g.Diagnostics, d)
			continue
		}

		row := Observation{Labels: owned, Time: v.Time, CRS: v.CRS, Type: v.Type, Points: []QueryPoint{}}
		if err := g.reserve(materializedAttrBytes(v.attrs) + len(v.CRS)); err != nil {
			return nil, err
		}
		row.CRS = strings.Clone(v.CRS)
		row.Attrs = materializeAttrs(v.attrs)
		err := p.visitMatches(v, &row, func(point PointView) error {
			if err := g.reserve(64 + materializedAttrBytes(point.attrs)); err != nil {
				return err
			}
			row.Points = append(row.Points, QueryPoint{X: point.X, Y: point.Y, Attrs: materializeAttrs(point.attrs)})
			return nil
		})
		if err != nil {
			return nil, err
		}
		if err := g.finishRow(row, false); err != nil {
			return nil, err
		}
	}
	if err := p.iterator.Err(); err != nil {
		return nil, err
	}
	if err := p.ctx.Err(); err != nil {
		return nil, err
	}
	return g, nil
}

// Projected computes one count or numeric Point attribute per qualifying row.
// Nothing in the returned samples borrows a cursor. Release them with ReleaseSamples.
func (p *PreparedSelection) Projected(field *string, maxSamples int) (_ []Sample, retErr error) {
	if p.iterator == nil {
		return nil, fmt.Errorf("%w: selection already closed", ErrQuery)
	}
	defer func() { p.finish(retErr) }()
	if field != nil {
		if err := checkField(p.schemas, *field, "float64", true); err != nil {
			return nil, err
		}
	}
	out, err := p.query.newProjectionSamples(maxSamples, 0)
	if err != nil {
		return nil, err
	}
	defer func() { out.release(retErr) }()
	for p.iterator.Next() {
		v := p.iterator.At()
		if v.Status != "" {
			continue
		}
		row := Observation{Labels: v.Labels, Time: v.Time, CRS: v.CRS, Type: v.Type}
		var value float64
		emit := field == nil
		err := p.visitMatches(v, &row, func(point PointView) error {
			if field == nil {
				value++
			} else {
				value, emit = point.Number(*field)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		if err := spend(&p.query.left.MaxResults, 1, "geometry rows"); err != nil {
			return nil, err
		}
		if emit {
			if err := out.add(p.ctx, v.Labels, value); err != nil {
				return nil, err
			}
		}
	}
	if err := p.iterator.Err(); err != nil {
		return nil, err
	}
	if err := p.ctx.Err(); err != nil {
		return nil, err
	}
	return out.values, nil
}

// Visit each member once, validating even fields that the predicates omit.
// A matched point expires as soon as the evaluator advances the point cursor.
func (p *PreparedSelection) visitMatches(v ObservationView, row *Observation, match func(PointView) error) error {
	schema := p.schemas[v.Labels.Get(labels.MetricName)]
	if err := p.plan.checkScan(row); err != nil {
		return err
	}
	points := v.Points()
	for points.Next() {
		point := points.At()
		if err := validateNativeAttrs(point.attrs, schema.PointAttributes, false); err != nil {
			return fmt.Errorf("%w: %s at %d: %w", ErrQuery, v.Labels, v.Time, err)
		}
		ok, err := p.plan.matchesAttrs(p.ctx, p.query, row, QueryPoint{X: point.X, Y: point.Y}, point.attrs)
		if err != nil {
			return err
		}
		if ok {
			if err := spend(&p.query.left.MaxResults, 1, "geometry members"); err != nil {
				return err
			}
			if err := match(point); err != nil {
				return err
			}
		}
	}
	return nil
}
