// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package catalog

import "github.com/prometheus/prometheus/geo/internal/planar"

func (b bounds) overlaps(c bounds) bool {
	return b.lo[0] <= c.hi[0] && b.hi[0] >= c.lo[0] && b.lo[1] <= c.hi[1] && b.hi[1] >= c.lo[1]
}

// Intersects tests selected areas against one dynamic path collection.
// The caller supplies the exact test, which runs only on bounding-box hits.
func (a *Areas) Intersects(lo, hi XY, work Work, test func(*Geometry) (bool, error)) (bool, error) {
	box := bounds{lo, hi}
	var visit func(*areaNode) (bool, error)
	visit = func(n *areaNode) (bool, error) {
		if err := work(1 + len(n.ids)); err != nil {
			return false, err
		}
		if !n.box.overlaps(box) {
			return false, nil
		}
		if n.left != nil {
			if hit, err := visit(n.left); hit || err != nil {
				return hit, err
			}
			return visit(n.right)
		}
		for _, i := range n.ids {
			g := a.Layer.Rows[i].Geometry
			if _, ok := a.Position(i); !ok || !g.box.overlaps(box) {
				continue
			}
			if hit, err := test(g); hit || err != nil {
				return hit, err
			}
		}
		return false, nil
	}
	return visit(a.Layer.index)
}

// IntersectsPath tests one connected line or ring. Endpoints can both
// be outside, so use the same boundary index as Covers for every edge.
func (g *Geometry) IntersectsPath(x, y []float64, work Work) (bool, error) {
	if len(x) == 0 {
		return false, nil
	}
	a := XY{x[0], y[0]}
	if hit, err := g.covers(a, work); hit || err != nil {
		return hit, err
	}
	for i := 1; i < len(x); i++ {
		b := XY{x[i], y[i]}
		box := bounds{lo: a, hi: a}
		box.include(b)
		if err := work(1); err != nil {
			return false, err
		}
		if box.overlaps(g.box) {
			for _, ring := range g.rings {
				if hit, err := ring.touches(a, b, box, work); hit || err != nil {
					return hit, err
				}
			}
		}
		a = b
	}
	return false, nil
}

func (n *edgeNode) touches(a, b XY, box bounds, work Work) (bool, error) {
	if err := work(1); err != nil {
		return false, err
	}
	if !n.box.overlaps(box) {
		return false, nil
	}
	if n.left != nil {
		if hit, err := n.left.touches(a, b, box, work); hit || err != nil {
			return hit, err
		}
		return n.right.touches(a, b, box, work)
	}
	if err := work(len(n.points) - 1); err != nil {
		return false, err
	}
	for i, p := range n.points[1:] {
		if planar.Intersects(a, b, n.points[i], p) {
			return true, nil
		}
	}
	return false, nil
}

// AnyExterior tests one representative vertex per polygon after boundary
// intersections have been ruled out. It detects a fully enclosed static area.
func (g *Geometry) AnyExterior(test func(XY) (bool, error)) (bool, error) {
	switch polygons := g.Coordinates.(type) {
	case [][]XY:
		return test(polygons[0][0])
	case [][][]XY:
		for _, p := range polygons {
			if hit, err := test(p[0][0]); hit || err != nil {
				return hit, err
			}
		}
	}
	return false, nil
}
