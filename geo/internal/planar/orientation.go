// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

// Package planar provides robust predicates for both inline and stored geometries.
package planar

import (
	"math"
	"math/big"
)

// Orientation returns the sign of (b-a) x (c-a). Use exact rational arithmetic
// when floating-point cancellation, underflow or overflow obscures the sign.
func Orientation(ax, ay, bx, by, cx, cy float64) int {
	l := (bx - ax) * (cy - ay)
	r := (by - ay) * (cx - ax)
	det := l - r
	bound := (math.Abs(l) + math.Abs(r)) * 1e-15
	if math.Abs(det) > bound && math.Abs(det) > 1e-300 {
		if det > 0 {
			return 1
		}
		return -1
	}
	// A repeated vertex or a common axis proves collinearity without
	// multiplying. With small integer coordinates all differences and
	// both products are exact (at most 2^26 and 2^52 respectively).
	a, b, c := [2]float64{ax, ay}, [2]float64{bx, by}, [2]float64{cx, cy}
	if a == b || a == c || b == c || ax == bx && bx == cx || ay == by && by == cy {
		return 0
	}
	if det == 0 && smallInteger(ax) && smallInteger(ay) && smallInteger(bx) && smallInteger(by) && smallInteger(cx) && smallInteger(cy) {
		return 0
	}
	delta := func(x, y float64) *big.Rat {
		return new(big.Rat).Sub(new(big.Rat).SetFloat64(x), new(big.Rat).SetFloat64(y))
	}
	left := new(big.Rat).Mul(delta(bx, ax), delta(cy, ay))
	right := new(big.Rat).Mul(delta(by, ay), delta(cx, ax))
	return left.Cmp(right)
}

func smallInteger(x float64) bool { return math.Abs(x) <= 1<<25 && x == math.Trunc(x) }

// Intersects tests closed segments, including a shared endpoint and
// collinear overlap. All four input coordinates must be finite.
func Intersects(a, b, c, d [2]float64) bool {
	for i := range 2 {
		if max(a[i], b[i]) < min(c[i], d[i]) || max(c[i], d[i]) < min(a[i], b[i]) {
			return false
		}
	}
	// With overlapping bounding boxes the two orientation tests also
	// handle the fully collinear case.
	side := func(p, q, r [2]float64) int { return Orientation(p[0], p[1], q[0], q[1], r[0], r[1]) }
	return side(a, b, c)*side(a, b, d) <= 0 && side(c, d, a)*side(c, d, b) <= 0
}
