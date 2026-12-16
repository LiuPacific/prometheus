// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"fmt"
	"math"

	"github.com/prometheus/prometheus/geo/catalog"
	"github.com/prometheus/prometheus/model/labels"
)

// Predicate describes one spatial filter in inner-to-outer expression order.
type Predicate struct {
	Op, Field, Text string
	Number          float64
	Coordinates     []float64
	Areas           *catalog.Areas
}

// PredicateError identifies the failing predicate for position mapping in a query plan.
type PredicateError struct {
	Index int
	Err   error
}

// Error returns the underlying predicate diagnostic.
func (e *PredicateError) Error() string { return e.Err.Error() }

// Unwrap preserves the execution or validation error category.
func (e *PredicateError) Unwrap() error { return e.Err }

type compiledPredicate struct {
	Predicate
	polygon *polygon
}

type filterPlan struct {
	members []compiledPredicate
	held    int
}

func (q *Query) prepareFilters(ctx context.Context, schemas map[string]MetricSchema, predicates []Predicate, storage []compiledPredicate) (_ filterPlan, retErr error) {
	if len(predicates) != 0 {
		if err := requirePoints(schemas); err != nil {
			return filterPlan{}, err
		}
	}
	// Supplied storage belongs to an already charged lookup workspace.
	// Other selectors still pay for their entire compiled plan here.
	var bytes int
	if len(predicates) > len(storage) {
		bytes = 128 * len(predicates)
		if err := q.ReserveBytes(bytes); err != nil {
			return filterPlan{}, err
		}
		storage = make([]compiledPredicate, len(predicates))
	}
	plan := filterPlan{members: storage[:len(predicates)], held: bytes}
	defer func() {
		if retErr != nil && plan.held != 0 {
			q.ReleaseBytes(plan.held)
		}
	}()
	for i, p := range predicates {
		if err := ctx.Err(); err != nil {
			return filterPlan{}, err
		}
		plan.members[i] = compiledPredicate{Predicate: p}
		var err error
		switch p.Op {
		case "geo_attr_eq":
			err = checkField(schemas, p.Field, "string", false)
		case "geo_attr_ge":
			if math.IsNaN(p.Number) || math.IsInf(p.Number, 0) {
				err = fmt.Errorf("%w: geo_attr_ge threshold must be finite", ErrInvalidArgument)
			} else {
				err = checkField(schemas, p.Field, "float64", false)
			}
		case "geo_contain":
			if p.Areas != nil {
				err = checkAreaCRS(p.Areas, schemas)
				plan.members[i].polygon = &polygon{crs: p.Areas.Layer.CRS, areas: p.Areas, work: q.StaticWork(ctx)}
				break
			}
			ringBytes := 8 * len(p.Coordinates)
			if err = q.ReserveBytes(ringBytes); err == nil {
				plan.held += ringBytes
				plan.members[i].polygon, err = q.preparePolygon(ctx, schemas, p.Coordinates)
			}
		default:
			err = fmt.Errorf("%w: unknown Geo predicate %q", ErrInvalidArgument, p.Op)
		}
		if err != nil {
			return filterPlan{}, &PredicateError{Index: i, Err: err}
		}
	}
	return plan, nil
}

func (p *polygon) checkCRS(row *Observation) error {
	if row.CRS == "" || row.CRS != p.crs {
		return fmt.Errorf("%w: incompatible CRS %q at %s, polygon uses %q", ErrQuery, row.CRS, row.Labels, p.crs)
	}
	return nil
}

// MultiPoint remains a known observation even if earlier filters removed all members.
func (plan filterPlan) checkScan(row *Observation) error {
	if row.Type == "MultiPoint" {
		for i, p := range plan.members {
			if p.polygon != nil {
				if err := p.polygon.checkCRS(row); err != nil {
					return &PredicateError{Index: i, Err: err}
				}
			}
		}
	}
	return nil
}

func (plan filterPlan) matches(ctx context.Context, q *Query, row *Observation, point QueryPoint) (bool, error) {
	return plan.matchesAttrs(ctx, q, row, point, nil)
}

// Native members are tested in place. Only selected members acquire an
// independently owned attribute map for the query result.
func (plan filterPlan) matchesAttrs(ctx context.Context, q *Query, row *Observation, point QueryPoint, attrs *attributeView) (bool, error) {
	if len(plan.members) == 0 {
		err := ctx.Err()
		return err == nil, err
	}
	for i := range plan.members {
		p := &plan.members[i]
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if err := spend(&q.left.MaxMembers, 1, "predicate operations"); err != nil {
			return false, &PredicateError{Index: i, Err: err}
		}
		switch p.Op {
		case "geo_attr_eq":
			if attrs != nil {
				a, ok := attrs.lookup(p.Field)
				if !ok || !a.isText || a.text != p.Text {
					return false, nil
				}
				continue
			}
			v, ok := point.Attrs[p.Field]
			if !ok || !v.IsText || v.Text != p.Text {
				return false, nil
			}
		case "geo_attr_ge":
			if attrs != nil {
				a, ok := attrs.lookup(p.Field)
				if !ok || a.isText || !(math.Float64frombits(a.bits) >= p.Number) {
					return false, nil
				}
				continue
			}
			v, ok := point.Attrs[p.Field]
			if !ok || v.IsText || !(v.Number >= p.Number) {
				return false, nil
			}
		case "geo_contain":
			if row.Type == "Point" {
				if err := p.polygon.checkCRS(row); err != nil {
					return false, &PredicateError{Index: i, Err: err}
				}
			}
			ok, err := p.polygon.contains(ctx, q, point)
			if err != nil {
				return false, &PredicateError{Index: i, Err: err}
			}
			if !ok {
				return false, nil
			}
		}
	}
	return true, nil
}

// attributeBytes reserves the owned map entries, values, field names and text.
func attributeBytes(attrs Attributes) int {
	bytes := 0
	for k, v := range attrs {
		bytes += 128 + len(k) + len(v.Text)
	}
	return bytes
}

func (g *GeometryResult) keepMember(ctx context.Context, plan filterPlan, row *Observation, p QueryPoint, owns bool) error {
	keep, err := plan.matches(ctx, g.query, row, p)
	if err != nil || !keep {
		return err
	}
	if err := spend(&g.query.left.MaxResults, 1, "geometry members"); err != nil {
		return err
	}
	bytes := 64
	if owns {
		bytes += attributeBytes(p.Attrs)
	}
	if err := g.reserve(bytes); err != nil {
		return err
	}
	row.Points = append(row.Points, p)
	return nil
}

func (g *GeometryResult) finishRow(row Observation, owns bool) error {
	if err := spend(&g.query.left.MaxResults, 1, "geometry rows"); err != nil {
		return err
	}
	if row.Type == "Point" && len(row.Points) == 0 {
		if err := g.reserve(48); err != nil {
			return err
		}
		g.zeroPoints = append(g.zeroPoints, row.Labels)
		return nil
	}
	bytes := 192
	if owns {
		bytes += attributeBytes(row.Attrs) + len(row.CRS)
	}
	if err := g.reserve(bytes); err != nil {
		return err
	}
	g.Observations = append(g.Observations, row)
	return nil
}

// Filter applies an ordered list of predicates in a single pass over an immutable geometry.
func (q *Query) Filter(ctx context.Context, g *GeometryResult, predicates []Predicate) (_ *GeometryResult, retErr error) {
	plan, err := q.prepareFilters(ctx, g.schemas, predicates, nil)
	if err != nil {
		return nil, err
	}
	defer q.ReleaseBytes(plan.held)
	out := q.geometry(g.schemas, g)
	defer func() {
		if retErr != nil {
			out.Release()
		}
	}()
	out.Diagnostics = g.Diagnostics
	if err := out.reserve(32 * len(g.zeroPoints)); err != nil {
		return nil, err
	}
	out.zeroPoints = append([]labels.Labels(nil), g.zeroPoints...)
	for _, row := range g.Observations {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := plan.checkScan(&row); err != nil {
			return nil, err
		}
		if err := spend(&q.left.MaxMembers, uint64(len(row.Points)), "member visits"); err != nil {
			return nil, err
		}
		points := row.Points
		row.Points = []QueryPoint{}
		for _, p := range points {
			if err := out.keepMember(ctx, plan, &row, p, false); err != nil {
				return nil, err
			}
		}
		if err := out.finishRow(row, false); err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return out, nil
}
