// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"math"
	"slices"

	"github.com/prometheus/prometheus/geo/catalog"
)

// Spatial envelopes are closed, just like the exact boundary tests. There
// is no quantization of the coordinates used to exclude a stored geometry.
type spatialBox struct {
	x0, y0, x1, y1 float64
}

func areaBounds(a *catalog.Areas) spatialBox {
	lo, hi := a.Bounds()
	return spatialBox{lo[0], lo[1], hi[0], hi[1]}
}

func (p *polygon) bounds() spatialBox {
	if p.areas != nil {
		return areaBounds(p.areas)
	}
	return spatialBox{p.lo.x, p.lo.y, p.hi.x, p.hi.y}
}

func (b spatialBox) overlaps(c spatialBox) bool {
	return b.x0 <= c.x1 && b.x1 >= c.x0 && b.y0 <= c.y1 && b.y1 >= c.y0
}

func (b spatialBox) covers(c spatialBox) bool {
	return b.x0 <= c.x0 && b.x1 >= c.x1 && b.y0 <= c.y0 && b.y1 >= c.y1
}

func columnBounds(ctx context.Context, m *memberColumns) (spatialBox, error) {
	b := spatialBox{math.Inf(1), math.Inf(1), math.Inf(-1), math.Inf(-1)}
	for i, x := range m.x {
		if i%4096 == 0 && ctx.Err() != nil {
			return spatialBox{}, ctx.Err()
		}
		y := m.y[i]
		b.x0, b.y0 = min(b.x0, x), min(b.y0, y)
		b.x1, b.y1 = max(b.x1, x), max(b.y1, y)
	}
	return b, nil
}

// A scan has a single packed grid. The first side²+1 words are the start
// offsets and sentinel. The remaining words are original column ordinals.
// Each member belongs to exactly one cell, including coincident members.
type spatialGrid struct {
	box            spatialBox
	side           int
	xScale, yScale float64
}

func newSpatialGrid(box spatialBox, count int) spatialGrid {
	side := 1
	for side < 256 && side*side*16 < count {
		side *= 2
	}
	scale := func(lo, hi float64) float64 {
		if hi > lo {
			s := float64(side) / (hi - lo)
			if !math.IsInf(s, 0) {
				return s
			}
		}
		// Constant or extreme axes need only one bucket.
		return 0
	}
	return spatialGrid{box, side, scale(box.x0, box.x1), scale(box.y0, box.y1)}
}

func (g spatialGrid) words(count int) int {
	return 1 + g.side*g.side + count
}

func (g spatialGrid) cell(x, lo, scale float64) int {
	if x <= lo || scale == 0 {
		return 0
	}
	n := (x - lo) * scale
	if n >= float64(g.side) {
		return g.side - 1
	}
	return int(n)
}

func (g spatialGrid) bucket(x, y float64) int {
	return g.cell(y, g.box.y0, g.yScale)*g.side + g.cell(x, g.box.x0, g.xScale)
}

func (g spatialGrid) fill(ctx context.Context, columns *memberColumns, grid []uint32) error {
	starts := grid[:g.side*g.side+1]
	ids := grid[len(starts):]
	clear(starts)
	for i, x := range columns.x {
		if i%4096 == 0 && ctx.Err() != nil {
			return ctx.Err()
		}
		starts[g.bucket(x, columns.y[i])]++
	}
	for i := 1; i < len(starts); i++ {
		starts[i] += starts[i-1]
	}
	for i := len(ids) - 1; i >= 0; i-- {
		if i%4096 == 0 && ctx.Err() != nil {
			return ctx.Err()
		}
		k := g.bucket(columns.x[i], columns.y[i])
		starts[k]--
		ids[starts[k]] = uint32(i)
	}
	return nil
}

// Select whole runs of adjacent cells. For a broad region the original
// sequential scan is cheaper than copying and sorting most of the ordinals.
// A nil slice means scan, an empty non-nil slice means no candidates.
func (g spatialGrid) selectMembers(ctx context.Context, q *Query, region spatialBox, grid []uint32) ([]uint32, error) {
	starts := grid[:g.side*g.side+1]
	ids := grid[len(starts):]
	x0, x1 := g.cell(region.x0, g.box.x0, g.xScale), g.cell(region.x1, g.box.x0, g.xScale)
	y0, y1 := g.cell(region.y0, g.box.y0, g.yScale), g.cell(region.y1, g.box.y0, g.yScale)
	if err := spend(&q.left.MaxBytes, uint64(y1-y0+1)*8, "spatial grid offsets"); err != nil {
		return nil, err
	}
	n := 0
	for y := y0; y <= y1; y++ {
		n += int(starts[y*g.side+x1+1] - starts[y*g.side+x0])
	}
	if n > len(ids)/2 {
		return nil, nil
	}
	if err := spend(&q.left.MaxBytes, uint64(n)*4, "spatial grid members"); err != nil {
		return nil, err
	}
	if err := q.reserveRead(uint64(n) * 4); err != nil {
		return nil, err
	}
	matches := make([]uint32, 0, n)
	for y := y0; y <= y1; y++ {
		matches = append(matches, ids[starts[y*g.side+x0]:starts[y*g.side+x1+1]]...)
	}
	slices.Sort(matches)
	return matches, ctx.Err()
}
