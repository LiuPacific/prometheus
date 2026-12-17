// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"fmt"

	"github.com/prometheus/prometheus/geo/catalog"
	"github.com/prometheus/prometheus/model/labels"
)

// CheckGeometryOperation validates a dynamic operand against the declared
// metric even when there are no recent observations. Static layers are
// independently resolved against the same request's catalog snapshot.
func (s MetricSchema) CheckGeometryOperation(op string) error {
	kind := schemaKind(s.Geometry)
	switch op {
	case "geo_length", "geo_area":
		if op == "geo_length" && !isLine(kind) || op == "geo_area" && !isArea(kind) {
			return fmt.Errorf("%w: %s does not accept %s", ErrInvalidArgument, op, s.Geometry)
		}
		if !metricPlane(s.DefaultCRS) {
			return fmt.Errorf("%w: %s requires a supported metre-based projection, got %q", ErrInvalidArgument, op, s.DefaultCRS)
		}
	case "geo_intersects":
		if !isLine(kind) && !isArea(kind) || s.DefaultCRS == "" {
			return fmt.Errorf("%w: geo_intersects requires lines or areas with a declared CRS", ErrInvalidArgument)
		}
	case "geo_tsdb", "geo_select_by":
	default:
		if kind > scanBody {
			return fmt.Errorf("%w: %s cannot treat %s vertices as points", ErrInvalidArgument, op, s.Geometry)
		}
	}
	return nil
}

func validateShapeOp(schemas map[string]MetricSchema, op string, areas *catalog.Areas) error {
	switch op {
	case "geo_length", "geo_area":
	case "geo_intersects":
		if areas == nil || areas.Len() == 0 {
			return fmt.Errorf("%w: missing static areas", ErrQuery)
		}
		if err := checkAreaCRS(areas, schemas); err != nil {
			return err
		}
	default:
		return fmt.Errorf("%w: unsupported geometry operation %q", ErrInvalidArgument, op)
	}
	for _, s := range schemas {
		if err := s.CheckGeometryOperation(op); err != nil {
			return err
		}
	}
	return nil
}

func (out *projectionSamples) shape(ctx context.Context, op string, areas *catalog.Areas, ls labels.Labels, crs string, s MetricSchema, m *memberColumns) error {
	if m == nil || m.shape == nil || geometryConfigs[m.shape.kind] != s.Geometry || crs == "" || crs != s.DefaultCRS {
		return fmt.Errorf("%w: %s in %q conflicts with declared %s in %q", ErrQuery, ls, crs, s.Geometry, s.DefaultCRS)
	}
	var value float64
	var err error
	switch op {
	case "geo_length":
		value, err = m.length(ctx)
	case "geo_area":
		value, err = m.area(ctx, out.query)
	case "geo_intersects":
		var hit bool
		hit, err = m.intersectsAreas(ctx, out.query, areas)
		if hit {
			value = 1
		}
	}
	if err != nil {
		return err
	}
	return out.add(ctx, ls, value)
}

// ShapeValues streams one projection per fresh line or area. The caller
// releases the returned samples after the last consumer.
func (p *PreparedSelection) ShapeValues(op string, areas *catalog.Areas, maxSamples int) (_ []Sample, retErr error) {
	if p.iterator == nil {
		return nil, fmt.Errorf("%w: selection already closed", ErrQuery)
	}
	defer func() { p.finish(retErr) }()
	if err := validateShapeOp(p.schemas, op, areas); err != nil {
		return nil, err
	}
	if op == "geo_intersects" && len(p.schemas) > 0 {
		p.iterator.bindSpatial(areaBounds(areas))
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
		if p.iterator.elided {
			if err := out.add(p.ctx, v.Labels, 0); err != nil {
				return nil, err
			}
			continue
		}
		s := p.schemas[v.Labels.Get(labels.MetricName)]
		if err := out.shape(p.ctx, op, areas, v.Labels, v.CRS, s, v.columns); err != nil {
			return nil, err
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

// ShapeValues projects shared or semi-joined observations. Coordinates
// remain owned by g. ReleaseSamples releases the independent output slice.
func (q *Query) ShapeValues(ctx context.Context, g *GeometryResult, op string, areas *catalog.Areas, maxSamples int) (_ []Sample, retErr error) {
	if err := validateShapeOp(g.schemas, op, areas); err != nil {
		return nil, err
	}
	out, err := q.newProjectionSamples(maxSamples, len(g.Observations))
	if err != nil {
		return nil, err
	}
	defer func() { out.release(retErr) }()
	for _, v := range g.Observations {
		if v.Coordinates == nil {
			return nil, fmt.Errorf("%w: missing coordinates", ErrQuery)
		}
		m := v.Coordinates.columns
		if err := spend(&q.left.MaxMembers, uint64(m.len()), "geometry vertices"); err != nil {
			return nil, err
		}
		s := g.schemas[v.Labels.Get(labels.MetricName)]
		if err := out.shape(ctx, op, areas, v.Labels, v.CRS, s, m); err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return out.values, nil
}
