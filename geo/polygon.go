// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"fmt"
	"math"
	"math/big"
)

type xy struct{ x, y float64 }

// orientation returns the sign of (b-a) x (c-a). Use exact rational arithmetic
// when floating-point cancellation, underflow or overflow obscures the sign.
func orientation(a, b, c xy) int {
	l := (b.x - a.x) * (c.y - a.y)
	r := (b.y - a.y) * (c.x - a.x)
	det := l - r
	bound := (math.Abs(l) + math.Abs(r)) * 1e-15
	if math.Abs(det) > bound && math.Abs(det) > 1e-300 {
		if det > 0 {
			return 1
		}
		return -1
	}
	delta := func(x, y float64) *big.Rat {
		return new(big.Rat).Sub(new(big.Rat).SetFloat64(x), new(big.Rat).SetFloat64(y))
	}
	left := new(big.Rat).Mul(delta(b.x, a.x), delta(c.y, a.y))
	right := new(big.Rat).Mul(delta(b.y, a.y), delta(c.x, a.x))
	return left.Cmp(right)
}

func inBounds(a, b, c xy) bool {
	return c.x >= min(a.x, b.x) && c.x <= max(a.x, b.x) && c.y >= min(a.y, b.y) && c.y <= max(a.y, b.y)
}

func intersects(a, b, c, d xy) bool {
	if max(a.x, b.x) < min(c.x, d.x) || max(c.x, d.x) < min(a.x, b.x) || max(a.y, b.y) < min(c.y, d.y) || max(c.y, d.y) < min(a.y, b.y) {
		return false
	}
	o1, o2 := orientation(a, b, c), orientation(a, b, d)
	o3, o4 := orientation(c, d, a), orientation(c, d, b)
	return (o1*o2 < 0 && o3*o4 < 0) || (o1 == 0 && inBounds(a, b, c)) || (o2 == 0 && inBounds(a, b, d)) || (o3 == 0 && inBounds(c, d, a)) || (o4 == 0 && inBounds(c, d, b))
}

func (q *Query) polygonStep(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return spend(&q.left.MaxMembers, 1, "polygon operations")
}

type polygon struct {
	ring   []xy
	lo, hi xy
	crs    string
}

// The caller reserves the ring and keeps it until all observations are filtered.
func (q *Query) preparePolygon(ctx context.Context, schemas map[string]MetricSchema, coordinates []float64) (*polygon, error) {
	if len(coordinates) < 8 || len(coordinates)%2 != 0 {
		return nil, fmt.Errorf("%w: polygon requires a closed ring of at least three vertices", ErrInvalidArgument)
	}
	ring := make([]xy, len(coordinates)/2)
	for i := range ring {
		if err := q.polygonStep(ctx); err != nil {
			return nil, err
		}
		x, y := coordinates[2*i], coordinates[2*i+1]
		if math.IsNaN(x) || math.IsNaN(y) || math.IsInf(x, 0) || math.IsInf(y, 0) {
			return nil, fmt.Errorf("%w: polygon vertex %d has nonfinite coordinates", ErrInvalidArgument, i+1)
		}
		ring[i] = xy{x, y}
	}
	edges := len(ring) - 1
	if ring[0] != ring[edges] {
		return nil, fmt.Errorf("%w: polygon must be closed", ErrInvalidArgument)
	}
	var turn bool
	lo, hi := ring[0], ring[0]
	for i := range edges {
		a, b, c := ring[i], ring[i+1], ring[(i+2)%edges]
		if a == b {
			return nil, fmt.Errorf("%w: polygon edge %d is empty", ErrInvalidArgument, i+1)
		}
		if orientation(a, b, c) != 0 {
			turn = true
		} else if inBounds(a, b, c) || inBounds(b, c, a) {
			return nil, fmt.Errorf("%w: overlapping adjacent polygon edges at vertex %d", ErrInvalidArgument, i+2)
		}
		lo.x, lo.y = min(lo.x, a.x), min(lo.y, a.y)
		hi.x, hi.y = max(hi.x, a.x), max(hi.y, a.y)
		for j := i + 2; j < edges; j++ {
			if err := q.polygonStep(ctx); err != nil {
				return nil, err
			}
			if i == 0 && j == edges-1 {
				continue
			}
			if intersects(a, b, ring[j], ring[j+1]) {
				return nil, fmt.Errorf("%w: intersecting polygon edges %d and %d", ErrInvalidArgument, i+1, j+1)
			}
		}
	}
	if !turn {
		return nil, fmt.Errorf("%w: polygon has zero area", ErrInvalidArgument)
	}
	crs := ""
	for name, s := range schemas {
		if s.DefaultCRS == "" || crs != "" && crs != s.DefaultCRS {
			return nil, fmt.Errorf("%w: geo_contain requires a common declared CRS, check %s", ErrInvalidArgument, name)
		}
		crs = s.DefaultCRS
	}
	return &polygon{ring: ring, lo: lo, hi: hi, crs: crs}, nil
}

func (shape *polygon) contains(ctx context.Context, q *Query, p QueryPoint) (bool, error) {
	v := xy{p.X, p.Y}
	if !inBounds(shape.lo, shape.hi, v) {
		return false, nil
	}
	inside := false
	for i := range len(shape.ring) - 1 {
		if err := q.polygonStep(ctx); err != nil {
			return false, err
		}
		a, b := shape.ring[i], shape.ring[i+1]
		sign := orientation(a, b, v)
		if sign == 0 && inBounds(a, b, v) {
			return true, nil
		}
		// A half-open Y interval counts a shared vertex only once.
		if (a.y > v.y) != (b.y > v.y) && (sign > 0) == (b.y > a.y) {
			inside = !inside
		}
	}
	return inside, nil
}
