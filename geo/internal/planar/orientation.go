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
	delta := func(x, y float64) *big.Rat {
		return new(big.Rat).Sub(new(big.Rat).SetFloat64(x), new(big.Rat).SetFloat64(y))
	}
	left := new(big.Rat).Mul(delta(bx, ax), delta(cy, ay))
	right := new(big.Rat).Mul(delta(by, ay), delta(cx, ax))
	return left.Cmp(right)
}
