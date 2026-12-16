// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"fmt"
	"math"
	"math/big"
	"math/bits"
	"strconv"
	"strings"

	"github.com/prometheus/prometheus/geo/catalog"
)

// Only compute metre-based measurements on explicitly supported planar
// systems. In particular, never interpret longitude/latitude as metres.
func metricPlane(crs string) bool {
	if crs == "EPSG:5070" {
		return true
	}
	if len(crs) != 10 || !strings.HasPrefix(crs, "EPSG:326") && !strings.HasPrefix(crs, "EPSG:327") {
		return false
	}
	zone, err := strconv.ParseUint(crs[8:], 10, 8)
	return err == nil && zone >= 1 && zone <= 60
}

func (m *memberColumns) length(ctx context.Context) (float64, error) {
	_, v := m.shape.offsets()
	var sum, correction float64
	steps := 0
	for l := range v.parts() {
		for i, end := v.at(l), v.at(l+1)-1; i < end; i++ {
			if steps&255 == 0 {
				if err := ctx.Err(); err != nil {
					return 0, err
				}
			}
			steps++
			d := math.Hypot(m.x[i+1]-m.x[i], m.y[i+1]-m.y[i])
			// Compensate for the small segments lost next to long ones.
			next := sum + d
			if sum >= d {
				correction += (sum - next) + d
			} else {
				correction += (d - next) + sum
			}
			sum = next
		}
	}
	total := sum + correction
	if math.IsNaN(total) || math.IsInf(total, 0) {
		return 0, fmt.Errorf("%w: line length overflow", ErrQuery)
	}
	return total, nil
}

// Return the signed integer mantissa and exponent with powers of two
// removed. For zero the exponent does not constrain the common scale.
func binaryParts(x float64) (int64, int) {
	b := math.Float64bits(x)
	mant := b & ((1 << 52) - 1)
	exp := int(b>>52) & 2047
	if exp != 0 {
		mant |= 1 << 52
	} else {
		exp = 1
	}
	if mant == 0 {
		return 0, 0
	}
	shift := bits.TrailingZeros64(mant)
	n := int64(mant >> shift)
	if b>>63 != 0 {
		n = -n
	}
	return n, exp - 1075 + shift
}

// Each coordinate is an integer multiple of 2^scale. The exact shoelace
// sum needs at most 2*2098 + 33 bits for uint32-indexed binary64 inputs.
func (m *memberColumns) area(ctx context.Context, q *Query) (float64, error) {
	if m.len() == 0 {
		return 0, nil
	}
	rings, v := m.shape.offsets()
	scale := 0
	var largest float64
	for i, x := range m.x {
		if i&255 == 0 {
			if err := ctx.Err(); err != nil {
				return 0, err
			}
		}
		_, ex := binaryParts(x)
		_, ey := binaryParts(m.y[i])
		scale = min(scale, ex, ey)
		largest = max(largest, math.Abs(x), math.Abs(m.y[i]))
	}
	// A conservative bound on every partial sum also rules out MinInt64
	// for the absolute-value step. Integer coordinates are common in grids.
	if scale == 0 && 2*largest*largest*float64(m.len()) < 1<<63 {
		var total int64
		p, steps := 0, 0
		for r := range v.parts() {
			var twice int64
			for i, end := v.at(r), v.at(r+1)-1; i < end; i++ {
				if steps&255 == 0 {
					if err := ctx.Err(); err != nil {
						return 0, err
					}
				}
				steps++
				twice += int64(m.x[i])*int64(m.y[i+1]) - int64(m.x[i+1])*int64(m.y[i])
			}
			if twice < 0 {
				twice = -twice
			}
			if r == rings.at(p) {
				total += twice
				p++
			} else {
				total -= twice
			}
		}
		if total <= 0 {
			return 0, fmt.Errorf("%w: nonpositive net area", ErrQuery)
		}
		return float64(total) / 2, nil
	}
	const scratch = 16 << 10
	if err := q.ReserveBytes(scratch); err != nil {
		return 0, err
	}
	defer q.ReleaseBytes(scratch)
	var total, ring, product, a, b big.Int
	multiply := func(x, y float64) *big.Int {
		mx, ex := binaryParts(x)
		my, ey := binaryParts(y)
		product.Mul(a.SetInt64(mx), b.SetInt64(my))
		return product.Lsh(&product, uint(ex+ey-2*scale))
	}
	p, steps := 0, 0
	for r := range v.parts() {
		ring.SetInt64(0)
		for i, end := v.at(r), v.at(r+1)-1; i < end; i++ {
			if steps&255 == 0 {
				if err := ctx.Err(); err != nil {
					return 0, err
				}
			}
			steps++
			ring.Add(&ring, multiply(m.x[i], m.y[i+1]))
			ring.Sub(&ring, multiply(m.x[i+1], m.y[i]))
		}
		ring.Abs(&ring)
		if r == rings.at(p) {
			total.Add(&total, &ring)
			p++
		} else {
			total.Sub(&total, &ring)
		}
	}
	var value big.Float
	value.SetInt(&total)
	area, _ := value.SetMantExp(&value, 2*scale-1).Float64()
	if area <= 0 || math.IsInf(area, 0) {
		return 0, fmt.Errorf("%w: net area outside positive float64 range", ErrQuery)
	}
	return area, nil
}

func (m *memberColumns) intersectsAreas(ctx context.Context, q *Query, areas *catalog.Areas) (bool, error) {
	if m.len() == 0 {
		return false, nil
	}
	lo := catalog.XY{m.x[0], m.y[0]}
	hi := lo
	for i, x := range m.x {
		if i&255 == 0 {
			if err := ctx.Err(); err != nil {
				return false, err
			}
		}
		lo[0], lo[1] = min(lo[0], x), min(lo[1], m.y[i])
		hi[0], hi[1] = max(hi[0], x), max(hi[1], m.y[i])
	}
	work := q.StaticWork(ctx)
	rings, v := m.shape.offsets()
	return areas.Intersects(lo, hi, work, func(g *catalog.Geometry) (bool, error) {
		for r := range v.parts() {
			if err := work(1); err != nil {
				return false, err
			}
			a, b := v.at(r), v.at(r+1)
			if hit, err := g.IntersectsPath(m.x[a:b], m.y[a:b], work); hit || err != nil {
				return hit, err
			}
		}
		if rings == nil {
			return false, nil
		}
		// Disjoint boundaries leave one possible hit: a static polygon
		// entirely inside the dynamic area. Hole parity handles islands.
		return g.AnyExterior(func(p catalog.XY) (bool, error) {
			inside := false
			for r := range v.parts() {
				for i, end := v.at(r), v.at(r+1)-1; i < end; i++ {
					if err := work(1); err != nil {
						return false, err
					}
					a, b := m.vertex(i), m.vertex(i+1)
					if (a.y > p[1]) != (b.y > p[1]) && (orientation(a, b, xy{p[0], p[1]}) > 0) == (b.y > a.y) {
						inside = !inside
					}
				}
			}
			return inside, nil
		})
	})
}
