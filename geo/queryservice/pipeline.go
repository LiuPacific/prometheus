// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package queryservice

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/prometheus/prometheus/geo"
	"github.com/prometheus/prometheus/geo/catalog"
	"github.com/prometheus/prometheus/geo/expr"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/util/annotations"
)

func atNode(n *expr.Node, err error) error {
	pos := n.AST.PositionRange()
	return fmt.Errorf("%s at bytes %d..%d: %w", n.Op, pos.Start, pos.End, err)
}

func isPredicate(n *expr.Node) bool {
	return n.Op == "geo_attr_ge" || n.Op == "geo_attr_eq" || n.Op == "geo_contain"
}

// Pipeline fuses the single-consumer Geo chain below a geometry or numeric root.
// Only a shared geometry or semi-join needs to be obtained from another stage.
func (e *execution) pipeline(ctx context.Context, root *expr.Node) (*stageValue, error) {
	switch root.Op {
	case "geo_length", "geo_area", "geo_intersects":
		return e.shape(ctx, root)
	}
	base := root
	project := root.Op == "geo_count" || root.Op == "geo_point_value" || root.Op == "geo_count_by"
	var counts *geo.RegionCounts
	if root.Op == "geo_count_by" {
		dep := root.Inputs[1]
		v, err := e.eval(ctx, dep)
		if err != nil {
			return nil, err
		}
		defer e.consumed(dep)
		areas, err := v.static.areaFilter()
		if err != nil {
			return nil, atNode(root, err)
		}
		counts, err = e.query.NewRegionCounts(ctx, areas, root.Keys[0])
		if err != nil {
			return nil, atNode(root, err)
		}
		defer counts.Close()
	}
	if project {
		base = root.Inputs[0]
	}
	var nodes []*expr.Node
	var predicates []geo.Predicate
	for isPredicate(base) && (base == root || e.uses[base] == 1) {
		p := geo.Predicate{Op: base.Op, Coordinates: base.Coordinates, Field: base.Field, Text: base.Text}
		if base.Op == "geo_contain" && len(base.Inputs) == 2 {
			dep := base.Inputs[1]
			v, err := e.eval(ctx, dep)
			if err != nil {
				return nil, err
			}
			defer e.consumed(dep)
			p.Areas, err = v.static.areaFilter()
			if err != nil {
				return nil, atNode(base, err)
			}
		}
		if base.Op == "geo_attr_ge" {
			if base.Number != nil {
				p.Number = *base.Number
			} else {
				arg := base.Inputs[1]
				v, err := e.eval(ctx, arg)
				if err != nil {
					return nil, err
				}
				p.Number = v.number.(promql.Scalar).V
				e.consumed(arg)
				if math.IsNaN(p.Number) || math.IsInf(p.Number, 0) {
					pos := base.AST.(*parser.Call).Args[2].PositionRange()
					return nil, fmt.Errorf("%w: geo_attr_ge threshold must be finite at bytes %d..%d", ErrBadData, pos.Start, pos.End)
				}
			}
		}
		nodes = append(nodes, base)
		predicates = append(predicates, p)
		base = base.Inputs[0]
	}
	slices.Reverse(nodes)
	slices.Reverse(predicates)
	var g *geo.GeometryResult
	var err error
	owned := true
	if base.Op == "geo_tsdb" && (base == root || e.uses[base] == 1) {
		prepared, prepareErr := e.query.PrepareSelection(ctx, base.Matchers, e.at.UnixMilli(), base.MaxAgeMS, predicates)
		if prepareErr != nil {
			return nil, pipelineError(base, nodes, prepareErr)
		}
		defer prepared.Close()
		if counts != nil {
			if err := prepared.CountBy(counts); err != nil {
				return nil, pipelineError(root, nodes, err)
			}
			return e.regions(counts, true)
		}
		if project {
			var field *string
			if root.Op == "geo_point_value" {
				field = &root.Field
			}
			var samples []geo.Sample
			samples, err = prepared.Projected(field, (e.limits.MaxSamples-e.live)/2)
			if err == nil {
				defer e.query.ReleaseSamples(samples)
				return e.vector(samples)
			}
		} else {
			g, err = prepared.Geometry()
		}
	} else {
		input, depErr := e.eval(ctx, base)
		if depErr != nil {
			return nil, depErr
		}
		defer e.consumed(base)
		if len(predicates) > 0 {
			g, err = e.query.Filter(ctx, input.geometry, predicates)
		} else {
			g = input.geometry
			owned = false
		}
	}
	if err != nil {
		return nil, pipelineError(base, nodes, err)
	}
	if !project {
		return &stageValue{geometry: g}, nil
	}
	if owned {
		defer g.Release()
	}
	if counts != nil {
		if err := counts.Geometry(g); err != nil {
			return nil, atNode(root, err)
		}
		return e.regions(counts, true)
	}
	v, err := e.project(ctx, root, g)
	if err != nil {
		return nil, atNode(root, err)
	}
	return v, nil
}

// Project directly from the iterator unless the geometry is shared or
// filtered by a semi-join. Both paths use the same typed operator.
func (e *execution) shape(ctx context.Context, n *expr.Node) (*stageValue, error) {
	var areas *catalog.Areas
	if n.Op == "geo_intersects" {
		dep := n.Inputs[1]
		v, err := e.eval(ctx, dep)
		if err != nil {
			return nil, err
		}
		defer e.consumed(dep)
		areas, err = v.static.areaFilter()
		if err != nil {
			return nil, atNode(n, err)
		}
	}
	base := n.Inputs[0]
	available := (e.limits.MaxSamples - e.live) / 2
	var samples []geo.Sample
	var err error
	if base.Op == "geo_tsdb" && e.uses[base] == 1 {
		prepared, prepareErr := e.query.PrepareSelection(ctx, base.Matchers, e.at.UnixMilli(), base.MaxAgeMS, nil)
		if prepareErr != nil {
			return nil, atNode(base, prepareErr)
		}
		defer prepared.Close()
		samples, err = prepared.ShapeValues(n.Op, areas, available)
	} else {
		v, depErr := e.eval(ctx, base)
		if depErr != nil {
			return nil, depErr
		}
		defer e.consumed(base)
		samples, err = e.query.ShapeValues(ctx, v.geometry, n.Op, areas, available)
	}
	if err != nil {
		return nil, atNode(n, err)
	}
	defer e.query.ReleaseSamples(samples)
	return e.vector(samples)
}

func (e *execution) regions(c *geo.RegionCounts, observations bool) (*stageValue, error) {
	samples, err := c.Samples((e.limits.MaxSamples - e.live) / 2)
	if err != nil {
		return nil, err
	}
	defer e.query.ReleaseSamples(samples)
	if observations {
		e.notes.Add(fmt.Errorf("%w: geo_count_by: fresh=%d, stale=%d, missing=%d, groups=%d", annotations.PromQLInfo, c.Fresh, c.Stale, c.Missing, len(samples)))
	}
	return e.vector(samples)
}

func pipelineError(base *expr.Node, predicates []*expr.Node, err error) error {
	var p *geo.PredicateError
	if errors.As(err, &p) && p.Index >= 0 && p.Index < len(predicates) {
		return atNode(predicates[p.Index], err)
	}
	return atNode(base, err)
}

func (e *execution) project(ctx context.Context, n *expr.Node, g *geo.GeometryResult) (*stageValue, error) {
	// Both the projected slice and its native representation are live during conversion.
	available := (e.limits.MaxSamples - e.live) / 2
	var samples []geo.Sample
	var err error
	if n.Op == "geo_count" {
		samples, err = e.query.CountValues(ctx, g, available)
	} else {
		samples, err = e.query.PointValues(ctx, g, n.Field, available)
	}
	if err != nil {
		return nil, err
	}
	defer e.query.ReleaseSamples(samples)
	return e.vector(samples)
}

func (e *execution) vector(samples []geo.Sample) (*stageValue, error) {
	size := 0
	for _, s := range samples {
		size += 64 + int(s.Labels.ByteSize())
	}
	if err := e.reserve(len(samples), size); err != nil {
		return nil, err
	}
	vec := make(promql.Vector, len(samples))
	for i, s := range samples {
		vec[i] = promql.Sample{Metric: s.Labels, F: s.Value, T: e.at.UnixMilli()}
	}
	return &stageValue{number: vec, samples: len(samples), bytes: size}, nil
}
