// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/prometheus/prometheus/model/labels"
)

// PreparedSelection binds a single Geo stage to one snapshot. Call Geometry,
// Projected or CountBy once to consume it, or Close to abandon the stage.
type PreparedSelection struct {
	query    *Query
	ctx      context.Context
	schemas  map[string]MetricSchema
	plan     filterPlan
	columns  columnProjection
	iterator *ObservationIterator
	metrics  *storeMetrics
	before   QueryLimits
	probes   partProbes
	start    time.Time
}

// The bound iterator and the stage have the same lifetime. A framed
// reader may reuse this space only after finish has released the row.
type selectionBuffer struct {
	stage    PreparedSelection
	iterator ObservationIterator
	filter   []compiledPredicate
}

// PrepareSelection binds and validates predicates before preparing the storage
// selector. Observation bodies are first read by Geometry or Projected.
func (q *Query) PrepareSelection(ctx context.Context, matchers []*labels.Matcher, atMS int64, maxAgeMS *int64, predicates []Predicate) (*PreparedSelection, error) {
	return q.prepareSelection(ctx, matchers, atMS, maxAgeMS, predicates, nil, new(selectionBuffer))
}

func (q *Query) prepareSelection(ctx context.Context, matchers []*labels.Matcher, atMS int64, maxAgeMS *int64, predicates []Predicate, set *literalSet, buf *selectionBuffer) (*PreparedSelection, error) {
	chosen, err := q.bind(matchers, maxAgeMS, true)
	if err != nil {
		return nil, err
	}
	stage := &buf.stage
	*stage = PreparedSelection{query: q, ctx: ctx, schemas: chosen}
	if len(predicates) != 0 {
		stage.plan, err = q.prepareFilters(ctx, chosen, predicates, buf.filter)
		if err != nil {
			return nil, err
		}
	}
	if len(chosen) != 0 && q.view.s != nil && q.view.s.metrics != nil {
		stage.metrics, stage.before, stage.start = q.view.s.metrics, q.left, time.Now()
		stage.probes = q.probes
	}
	var region *polygon
	for _, filter := range stage.plan.members {
		if filter.polygon != nil {
			region = filter.polygon
			break
		}
	}
	stage.iterator, err = q.selectBound(ctx, matchers, atMS, maxAgeMS, chosen, set, region, &buf.iterator)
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
	if p.plan.held != 0 {
		p.query.ReleaseBytes(p.plan.held)
	}
	p.plan = filterPlan{}
	if p.metrics != nil {
		p.metrics.observeQuery(p.start, p.before, p.query.left, err)
		p.metrics.observeParts(p.probes, p.query.probes)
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
		if p.iterator.elided {
			// A suppressed Point has only immutable dictionary labels. It
			// cannot expose any borrowed observation attributes or columns.
			if err := g.finishRow(Observation{Type: "Point", Labels: v.Labels}, false); err != nil {
				return nil, err
			}
			continue
		}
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
		// A disk read already copied every selected string out of its
		// mapping/cache lease. Only a pinned row can still borrow storage.
		borrowed := p.iterator.unpin != nil
		rowAttrs, err := g.materializeAttrs(v.attributeView, len(v.CRS), borrowed)
		if err != nil {
			return nil, err
		}
		if borrowed {
			row.CRS = strings.Clone(v.CRS)
		}
		row.Attrs = rowAttrs
		if c, ok := v.Coordinates(); ok {
			if err := g.ownCoordinates(&row, c, borrowed); err != nil {
				return nil, err
			}
			continue
		}
		err = p.visitMatches(v, &row, func(point PointView) error {
			attrs, err := g.materializeAttrs(point.attributeView, 64, borrowed)
			if err != nil {
				return err
			}
			row.Points = append(row.Points, QueryPoint{X: point.X, Y: point.Y, Attrs: attrs})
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
	if err := requirePoints(p.schemas); err != nil {
		return nil, err
	}
	if field != nil {
		if err := checkField(p.schemas, *field, "float64", true); err != nil {
			return nil, err
		}
	}
	p.projectColumns(field)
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
		value, emit, err := p.project(v, field)
		if err != nil {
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

func (p *PreparedSelection) projectColumns(field *string) {
	projection := &p.columns
	if field != nil {
		projection.include(*field)
	}
	for _, filter := range p.plan.members {
		if filter.polygon != nil {
			projection.xy = true
		} else {
			projection.include(filter.Field)
		}
	}
	p.iterator.projection = projection
}

// A single numeric threshold does not need coordinates, ranks or a cursor
// for each member. Absent values never pass but still cost one operation.
// At the budget boundary use the ordinary ordered checks so the first
// error and the charged prefix remain exactly the same.
func (p *PreparedSelection) project(v ObservationView, field *string) (float64, bool, error) {
	left, filters := &p.query.left, p.plan.members
	var value float64
	emit := field == nil
	if emit && v.columns != nil && (len(filters) == 0 ||
		len(filters) == 1 && filters[0].Op == "geo_attr_ge" && v.columns.len() <= min(left.MaxMembers, left.MaxResults)) {
		if err := v.columns.validate(p.schemas[v.Labels.Get(labels.MetricName)].PointAttributes); err != nil {
			return 0, false, fmt.Errorf("%w: %s at %d: %w", ErrQuery, v.Labels, v.Time, err)
		}
		n := v.columns.len()
		if len(filters) == 1 {
			left.MaxMembers -= n
			n = 0
			if col, ok := v.columns.find(filters[0].Field); ok {
				threshold := filters[0].Number
				for i, bits := range col.numbers {
					if i%1024 == 0 {
						if err := p.ctx.Err(); err != nil {
							return 0, false, err
						}
					}
					if math.Float64frombits(bits) >= threshold {
						n++
					}
				}
			}
		}
		if err := spend(&left.MaxResults, uint64(n), "geometry members"); err != nil {
			return 0, false, err
		}
		value = float64(n)
	} else {
		row := Observation{Labels: v.Labels, Time: v.Time, CRS: v.CRS, Type: v.Type}
		err := p.visitMatches(v, &row, func(point PointView) error {
			if field == nil {
				value++
			} else {
				value, emit = point.Number(*field)
			}
			return nil
		})
		if err != nil {
			return 0, false, err
		}
	}
	return value, emit, spend(&left.MaxResults, 1, "geometry rows")
}

// Visit each member once, validating even fields that the predicates omit.
// A matched point expires as soon as the evaluator advances the point cursor.
func (p *PreparedSelection) visitMatches(v ObservationView, row *Observation, match func(PointView) error) error {
	schema := p.schemas[v.Labels.Get(labels.MetricName)]
	if err := p.plan.checkScan(row); err != nil {
		return err
	}
	if v.columns != nil {
		if err := v.columns.validate(schema.PointAttributes); err != nil {
			return fmt.Errorf("%w: %s at %d: %w", ErrQuery, v.Labels, v.Time, err)
		}
	}
	points := v.Points()
	visited := uint64(0)
	if p.iterator.spatial && p.metrics != nil {
		defer func() { p.metrics.spatialReads[schemaKind(schema.Geometry)].members.Add(visited) }()
	}
	evaluate := func() error {
		visited++
		point := points.At()
		if v.columns == nil {
			if err := point.validate(schema.PointAttributes, false); err != nil {
				return fmt.Errorf("%w: %s at %d: %w", ErrQuery, v.Labels, v.Time, err)
			}
		}
		ok, err := p.plan.matchesAttrs(p.ctx, p.query, row, QueryPoint{X: point.X, Y: point.Y}, &point.attributeView)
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
		return nil
	}
	if ids := p.iterator.ordinals; ids != nil {
		for _, id := range ids {
			points.index = int(id) + 1
			if err := evaluate(); err != nil {
				return err
			}
		}
		return p.ctx.Err()
	}
	// Preserve predicate order and logical operation budgets. Missing values
	// cannot pass an initial attribute predicate, so skip entire missing ranges
	// without touching coordinates or any other member column.
	if v.columns != nil && len(p.plan.members) > 0 && p.plan.members[0].polygon == nil {
		col, ok := v.columns.find(p.plan.members[0].Field)
		if !ok || len(col.positions) > 0 || len(col.present) > 0 {
			skip := func(n int) error {
				if err := p.ctx.Err(); err != nil {
					return err
				}
				if err := spend(&p.query.left.MaxMembers, uint64(n), "predicate operations"); err != nil {
					return &PredicateError{Index: 0, Err: err}
				}
				return nil
			}
			if !ok {
				return skip(v.columns.len())
			}
			var err error
			col.visitRange(0, v.columns.len(), func(pos, _ int) bool {
				if err = skip(pos - points.index); err != nil {
					return false
				}
				points.index = pos + 1
				err = evaluate()
				return err == nil
			})
			if err != nil {
				return err
			}
			return skip(v.columns.len() - points.index)
		}
	}
	for points.Next() {
		if err := evaluate(); err != nil {
			return err
		}
	}
	return nil
}
