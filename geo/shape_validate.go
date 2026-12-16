// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"fmt"
	"unsafe"
)

// The work limit is per request, including all batches. Jagged or nested
// inputs can defeat bounding box pruning even for a small compressed body.
type shapeWork struct {
	ctx  context.Context
	left int
}

func (w *shapeWork) step() error {
	if w.left <= 0 {
		return fmt.Errorf("max_area_checks: %w", ErrTooLarge)
	}
	w.left--
	if w.left&255 == 0 {
		return w.ctx.Err()
	}
	return nil
}

func (m *memberColumns) vertex(i int) xy { return xy{m.x[i], m.y[i]} }

func (m *memberColumns) validateShape(w *shapeWork, reserve nativeReservation) error {
	rings, vertices := m.shape.offsets()
	area := rings != nil
	steps := 0
	for part := range vertices.parts() {
		start, end := vertices.at(part), vertices.at(part+1)-1
		if area && m.vertex(start) != m.vertex(end) {
			return fmt.Errorf("ring %d is not closed", part)
		}
		turn := false
		for i := start; i < end; i++ {
			if steps&255 == 0 {
				if err := w.ctx.Err(); err != nil {
					return err
				}
			}
			steps++
			a, b := m.vertex(i), m.vertex(i+1)
			if a == b {
				return fmt.Errorf("part %d edge %d has zero length", part, i-start)
			}
			if !area {
				continue
			}
			next := i + 2
			if next > end {
				next = start + 1
			}
			c := m.vertex(next)
			if orientation(a, b, c) != 0 {
				turn = true
			} else if inBounds(a, b, c) || inBounds(b, c, a) {
				return fmt.Errorf("ring %d folds back at edge %d", part, i-start)
			}
		}
		if area && !turn {
			return fmt.Errorf("ring %d has zero area", part)
		}
	}
	if !area || m.len() == 0 {
		return nil
	}

	// One leaf for each short ring. Longer rings split into leaves of
	// at least four edges. A full binary tree uses two nodes per leaf.
	capacity := 2 * (vertices.parts() + m.len()/4)
	charge := capacity * int(unsafe.Sizeof(shapeNode{}))
	if err := reserve.take(charge); err != nil {
		return err
	}
	defer func() { _ = reserve.take(-charge) }()
	tree := shapeTree{m: m, w: w, vertices: vertices, rings: rings, nodes: make([]shapeNode, 0, capacity)}
	root, err := tree.build(0, rings.parts(), 0, vertices.parts())
	if err != nil {
		return err
	}
	for ring := range vertices.parts() {
		start, end := vertices.at(ring), vertices.at(ring+1)-1
		for i := start; i < end; i++ {
			if err := tree.checkEdge(root, i, start, end); err != nil {
				return fmt.Errorf("ring %d edge %d: %w", ring, i-start, err)
			}
		}
	}
	// Once boundaries are disjoint, containment of a whole ring is
	// determined by its first vertex. An island inside another polygon's
	// hole has winding count +1 -1 = 0 irrespective of ring directions.
	for i := range rings.parts() {
		first := rings.at(i)
		for r := first; r < rings.at(i+1); r++ {
			test := ringTest{p: m.vertex(vertices.at(r)), ring: r, owner: i}
			if err := tree.checkNesting(root, &test); err != nil {
				return err
			}
			if r != first && !test.inShell {
				return fmt.Errorf("polygon %d hole %d outside exterior", i, r)
			}
			if r == first && test.coverage != 0 {
				return fmt.Errorf("polygon %d overlaps another polygon", i)
			}
		}
	}
	return nil
}

// The top levels enclose consecutive rings. Each ring then splits into
// consecutive edge ranges. Store indices only, without copying vertices.
type shapeTree struct {
	m               *memberColumns
	w               *shapeWork
	vertices, rings memberOffsets
	nodes           []shapeNode
}

type shapeNode struct {
	lo, hi      xy
	left, right *shapeNode
	start, end  int
	ring, owner int
}

func (t *shapeTree) node() *shapeNode {
	t.nodes = append(t.nodes, shapeNode{ring: -1})
	return &t.nodes[len(t.nodes)-1]
}

func (n *shapeNode) combine() {
	l, r := n.left, n.right
	n.lo = xy{min(l.lo.x, r.lo.x), min(l.lo.y, r.lo.y)}
	n.hi = xy{max(l.hi.x, r.hi.x), max(l.hi.y, r.hi.y)}
	n.start, n.end = l.start, r.end
}

func (t *shapeTree) build(first, last, lo, hi int) (*shapeNode, error) {
	if hi-lo == 1 {
		return t.edges(lo, first, t.vertices.at(lo), t.vertices.at(hi)-1)
	}
	mid := (lo + hi) / 2
	leftEnd, rightStart := first+1, first
	if last-first > 1 {
		rightStart = (first + last) / 2
		mid = t.rings.at(rightStart)
		leftEnd = rightStart
	}
	n := t.node()
	var err error
	if n.left, err = t.build(first, leftEnd, lo, mid); err != nil {
		return nil, err
	}
	if n.right, err = t.build(rightStart, last, mid, hi); err != nil {
		return nil, err
	}
	n.combine()
	return n, nil
}

func (t *shapeTree) edges(ring, owner, start, end int) (*shapeNode, error) {
	if err := t.w.step(); err != nil {
		return nil, err
	}
	n := t.node()
	n.start, n.end, n.ring, n.owner = start, end, ring, owner
	if end-start <= 8 {
		n.lo = t.m.vertex(start)
		n.hi = n.lo
		for i := start + 1; i <= end; i++ {
			a := t.m.vertex(i)
			n.lo.x, n.lo.y = min(n.lo.x, a.x), min(n.lo.y, a.y)
			n.hi.x, n.hi.y = max(n.hi.x, a.x), max(n.hi.y, a.y)
		}
		return n, nil
	}
	mid := (start + end) / 2
	var err error
	if n.left, err = t.edges(ring, owner, start, mid); err != nil {
		return nil, err
	}
	if n.right, err = t.edges(ring, owner, mid, end); err != nil {
		return nil, err
	}
	n.combine()
	return n, nil
}

func (t *shapeTree) checkEdge(n *shapeNode, i, start, end int) error {
	if err := t.w.step(); err != nil {
		return err
	}
	if n.end <= i+2 {
		return nil
	}
	a, b := t.m.vertex(i), t.m.vertex(i+1)
	if max(a.x, b.x) < n.lo.x || min(a.x, b.x) > n.hi.x || max(a.y, b.y) < n.lo.y || min(a.y, b.y) > n.hi.y {
		return nil
	}
	if n.left != nil {
		if err := t.checkEdge(n.left, i, start, end); err != nil {
			return err
		}
		return t.checkEdge(n.right, i, start, end)
	}
	for j := max(n.start, i+2); j < n.end; j++ {
		if i == start && j == end-1 {
			continue
		}
		if err := t.w.step(); err != nil {
			return err
		}
		if intersects(a, b, t.m.vertex(j), t.m.vertex(j+1)) {
			return fmt.Errorf("intersects ring %d edge %d", n.ring, j-t.vertices.at(n.ring))
		}
	}
	return nil
}

type ringTest struct {
	p                     xy
	ring, owner, coverage int
	inShell               bool
}

func (t *shapeTree) checkNesting(n *shapeNode, test *ringTest) error {
	if err := t.w.step(); err != nil {
		return err
	}
	if !inBounds(n.lo, n.hi, test.p) {
		return nil
	}
	if n.ring < 0 {
		if err := t.checkNesting(n.left, test); err != nil {
			return err
		}
		return t.checkNesting(n.right, test)
	}
	if n.ring == test.ring || n.owner != test.owner && test.ring != t.rings.at(test.owner) {
		return nil
	}
	inside, err := t.inside(n, test.p)
	if err != nil || !inside {
		return err
	}
	exterior := n.ring == t.rings.at(n.owner)
	switch {
	case n.owner == test.owner && !exterior:
		return fmt.Errorf("polygon %d ring %d nested inside hole %d", n.owner, test.ring, n.ring)
	case n.owner == test.owner:
		test.inShell = true
	case exterior:
		test.coverage++
	default:
		test.coverage--
	}
	return nil
}

func (t *shapeTree) inside(n *shapeNode, p xy) (bool, error) {
	if err := t.w.step(); err != nil {
		return false, err
	}
	if n.hi.x < p.x || n.lo.y > p.y || n.hi.y <= p.y {
		return false, nil
	}
	if n.left != nil {
		l, err := t.inside(n.left, p)
		if err != nil {
			return false, err
		}
		r, err := t.inside(n.right, p)
		return l != r, err
	}
	inside := false
	for i := n.start; i < n.end; i++ {
		if err := t.w.step(); err != nil {
			return false, err
		}
		a, b := t.m.vertex(i), t.m.vertex(i+1)
		if (a.y > p.y) != (b.y > p.y) && (orientation(a, b, p) > 0) == (b.y > a.y) {
			inside = !inside
		}
	}
	return inside, nil
}
