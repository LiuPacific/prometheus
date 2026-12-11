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
	"github.com/prometheus/prometheus/geo/expr"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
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
	base := root
	project := root.Op == "geo_count" || root.Op == "geo_point_value"
	if project {
		base = root.Inputs[0]
	}
	var nodes []*expr.Node
	var predicates []geo.Predicate
	for isPredicate(base) && (base == root || e.uses[base] == 1) {
		p := geo.Predicate{Op: base.Op, Coordinates: base.Coordinates, Field: base.Field, Text: base.Text}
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
	if (base.Op == "geo" || base.Op == "geo_latest") && (base == root || e.uses[base] == 1) {
		prepared, prepareErr := e.query.PrepareSelection(ctx, base.Matchers, e.at.UnixMilli(), base.MaxAgeMS, predicates)
		if prepareErr != nil {
			return nil, pipelineError(base, nodes, prepareErr)
		}
		defer prepared.Close()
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
	v, err := e.project(ctx, root, g)
	if err != nil {
		return nil, atNode(root, err)
	}
	return v, nil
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
