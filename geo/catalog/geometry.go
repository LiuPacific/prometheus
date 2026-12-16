// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package catalog

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/prometheus/prometheus/geo/internal/planar"
)

// XY is an ordered, planar x/y position in the declared CRS.
type XY [2]float64

// Geometry preserves the GeoJSON nesting of a two-dimensional SpatiaLite feature.
// The containing layer declares the CRS. Coordinates and indexes are immutable.
type Geometry struct {
	Type        string `json:"type"`
	Coordinates any    `json:"coordinates"`
	box         bounds
	rings       []*edgeNode
}

// The loader asks SpatiaLite for OGC WKB after checking SRID and validity.
// Parse only the supported 2D families. Counts are bounded by the remaining
// input before any allocation, including the children of a collection.
type wkb struct {
	b     []byte
	order binary.ByteOrder
}

func (w *wkb) header() uint32 {
	if len(w.b) < 5 {
		return 0
	}
	switch w.b[0] {
	case 0:
		w.order = binary.BigEndian
	case 1:
		w.order = binary.LittleEndian
	default:
		return 0
	}
	typ := w.order.Uint32(w.b[1:])
	w.b = w.b[5:]
	return typ
}

func (w *wkb) count(minBytes int) int {
	if len(w.b) < 4 {
		return 0
	}
	n := uint64(w.order.Uint32(w.b))
	w.b = w.b[4:]
	if n > uint64(len(w.b)/minBytes) {
		return 0
	}
	return int(n)
}

func (w *wkb) position() (XY, bool) {
	if len(w.b) < 16 {
		return XY{}, false
	}
	p := XY{math.Float64frombits(w.order.Uint64(w.b)), math.Float64frombits(w.order.Uint64(w.b[8:]))}
	w.b = w.b[16:]
	return p, math.Abs(p[0]) <= math.MaxFloat64 && math.Abs(p[1]) <= math.MaxFloat64
}

func (w *wkb) line(g *Geometry, ring bool) []XY {
	n := w.count(16)
	if n < 2 || (ring && n < 4) {
		return nil
	}
	pts := make([]XY, n)
	for i := range pts {
		p, ok := w.position()
		if !ok {
			return nil
		}
		pts[i] = p
		g.box.include(p)
	}
	if ring {
		if pts[n-1] != pts[0] {
			return nil
		}
		g.rings = append(g.rings, indexRing(pts))
	}
	return pts
}

func (w *wkb) polygon(g *Geometry) [][]XY {
	n := w.count(68)
	if n == 0 {
		return nil
	}
	rings := make([][]XY, n)
	for i := range rings {
		rings[i] = w.line(g, true)
		if rings[i] == nil {
			return nil
		}
	}
	return rings
}

var errGeometry = errors.New("empty, malformed or unsupported 2D geometry")

func decodeGeometry(b []byte, kind string) (*Geometry, error) {
	w := wkb{b: b}
	g := &Geometry{box: emptyBounds()}
	typ := w.header()
	switch {
	case kind == "point" && typ == 1:
		p, ok := w.position()
		if !ok {
			return nil, errGeometry
		}
		g.Type, g.Coordinates = "Point", p
		g.box.include(p)
	case kind == "line" && typ == 2:
		line := w.line(g, false)
		if line == nil {
			return nil, errGeometry
		}
		g.Type, g.Coordinates = "LineString", line
	case kind == "line" && typ == 5:
		n := w.count(41)
		if n == 0 {
			return nil, errGeometry
		}
		lines := make([][]XY, n)
		for i := range lines {
			if w.header() != 2 {
				return nil, errGeometry
			}
			lines[i] = w.line(g, false)
			if lines[i] == nil {
				return nil, errGeometry
			}
		}
		g.Type, g.Coordinates = "MultiLineString", lines
	case kind == "area" && typ == 3:
		rings := w.polygon(g)
		if rings == nil {
			return nil, errGeometry
		}
		g.Type, g.Coordinates = "Polygon", rings
	case kind == "area" && typ == 6:
		n := w.count(77)
		if n == 0 {
			return nil, errGeometry
		}
		parts := make([][][]XY, n)
		for i := range parts {
			if w.header() != 3 {
				return nil, errGeometry
			}
			parts[i] = w.polygon(g)
			if parts[i] == nil {
				return nil, errGeometry
			}
		}
		g.Type, g.Coordinates = "MultiPolygon", parts
	default:
		return nil, fmt.Errorf("%w for %q layer (WKB type %d)", errGeometry, kind, typ)
	}
	if len(w.b) != 0 {
		return nil, errGeometry
	}
	return g, nil
}

// Work charges a batch of index comparisons to the calling query. A non-nil
// error interrupts even a single very large geometry.
type Work func(int) error

type bounds struct{ lo, hi XY }

func emptyBounds() bounds {
	return bounds{XY{math.MaxFloat64, math.MaxFloat64}, XY{-math.MaxFloat64, -math.MaxFloat64}}
}

func (b *bounds) include(p XY) {
	for d := range 2 {
		b.lo[d] = min(b.lo[d], p[d])
		b.hi[d] = max(b.hi[d], p[d])
	}
}

func (b bounds) contains(p XY) bool {
	return p[0] >= b.lo[0] && p[0] <= b.hi[0] && p[1] >= b.lo[1] && p[1] <= b.hi[1]
}

// Leaves borrow consecutive vertices, sharing only the cut vertex. Every
// edge occurs exactly once. Prune subtrees that cannot touch the ray to +x.
type edgeNode struct {
	box         bounds
	left, right *edgeNode
	points      []XY
}

func indexRing(points []XY) *edgeNode {
	node := &edgeNode{box: emptyBounds()}
	if len(points) <= 17 {
		node.points = points
		for _, p := range points {
			node.box.include(p)
		}
	} else {
		mid := len(points) / 2
		node.left = indexRing(points[:mid+1])
		node.right = indexRing(points[mid:])
		node.box = node.left.box
		node.box.include(node.right.box.lo)
		node.box.include(node.right.box.hi)
	}
	return node
}

func (n *edgeNode) cross(p XY, inside *bool, work Work) (bool, error) {
	if err := work(1); err != nil {
		return false, err
	}
	if p[1] < n.box.lo[1] || p[1] > n.box.hi[1] || p[0] > n.box.hi[0] {
		return false, nil
	}
	if n.left != nil {
		if edge, err := n.left.cross(p, inside, work); edge || err != nil {
			return edge, err
		}
		return n.right.cross(p, inside, work)
	}
	if err := work(len(n.points) - 1); err != nil {
		return false, err
	}
	for i, b := range n.points[1:] {
		a := n.points[i]
		if p[1] < min(a[1], b[1]) || p[1] > max(a[1], b[1]) || p[0] > max(a[0], b[0]) {
			continue
		}
		sign := planar.Orientation(a[0], a[1], b[0], b[1], p[0], p[1])
		if sign == 0 && p[0] >= min(a[0], b[0]) {
			return true, nil
		}
		if (a[1] > p[1]) != (b[1] > p[1]) && (sign > 0) == (b[1] > a[1]) {
			*inside = !*inside
		}
	}
	return false, nil
}

// Valid polygon interiors never overlap in a MultiPolygon. Parity across all
// rings handles holes and islands. Both exterior and hole boundaries count.
func (g *Geometry) covers(p XY, work Work) (bool, error) {
	if !g.box.contains(p) {
		return false, nil
	}
	inside := false
	for _, ring := range g.rings {
		if err := work(1); err != nil {
			return false, err
		}
		if !ring.box.contains(p) {
			continue
		}
		if edge, err := ring.cross(p, &inside, work); edge || err != nil {
			return edge, err
		}
	}
	return inside, nil
}
