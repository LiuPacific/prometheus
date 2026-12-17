// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package catalog

import (
	"context"
	"encoding/binary"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

func squareWKB(offset float64) []byte {
	// Split each side into short collinear edges to exercise the ring tree and
	// shared cut vertices. The ring runs from (offset,0) to (offset+2,2).
	const side = 32
	order := binary.LittleEndian
	b := order.AppendUint32([]byte{1}, 3)
	b = order.AppendUint32(b, 1)
	b = order.AppendUint32(b, side*4+1)
	add := func(x, y float64) {
		b = order.AppendUint64(b, math.Float64bits(x+offset))
		b = order.AppendUint64(b, math.Float64bits(y))
	}
	for i := range side {
		add(float64(i)/16, 0)
	}
	for i := range side {
		add(2, float64(i)/16)
	}
	for i := range side {
		add(2-float64(i)/16, 2)
	}
	for i := range side {
		add(0, 2-float64(i)/16)
	}
	add(0, 0)
	return b
}

func TestIndexedAreas(t *testing.T) {
	d := &Dataset{Source: Source{Type: "area"}}
	var ids []int
	for i := range 40 {
		g, err := decodeGeometry(squareWKB(float64(i)), "area")
		require.NoError(t, err)
		ids = append(ids, i)
		d.Rows = append(d.Rows, Row{Geometry: g})
	}
	d.index = d.buildIndex(ids)
	for _, s := range [][]int{nil, {0}, {0, 2, 3}, {0, 2, 4, 6, 8, 10, 12, 14, 16, 18}} {
		a, err := d.SelectAreas(s)
		require.NoError(t, err)
		selected := s
		if selected == nil {
			selected = ids
		}
		lo, hi := a.Bounds()
		require.Equal(t, XY{float64(selected[0]), 0}, lo)
		require.Equal(t, XY{float64(selected[len(selected)-1]) + 2, 2}, hi)
		for i := -1; i < 86; i++ {
			x := float64(i) / 2
			for _, y := range []float64{-.125, 0, .5, 1, 1.999, 2, 2.001} {
				var want, got []int
				for j := range a.Len() {
					id := j
					if s != nil {
						id = s[j]
					}
					if x >= float64(id) && x <= float64(id)+2 && y >= 0 && y <= 2 {
						want = append(want, j)
					}
				}
				work := func(int) error { return nil }
				early, err := a.Visit(XY{x, y}, work, func(id int) bool { got = append(got, id); return false })
				require.NoError(t, err)
				require.False(t, early)
				require.ElementsMatch(t, want, got)
				hit, err := a.Contains(XY{x, y}, work)
				require.NoError(t, err)
				require.Equal(t, len(want) != 0, hit)
			}
		}
		_, err = a.Contains(XY{1, 1}, func(int) error { return context.Canceled })
		require.ErrorIs(t, err, context.Canceled)
	}
	for _, ids := range [][]int{{}, {-1}, {40}, {1, 1}, {2, 1}} {
		_, err := d.SelectAreas(ids)
		require.Error(t, err)
	}
}

func TestShapeIndexedPath(t *testing.T) {
	d := &Dataset{Source: Source{Type: "area"}}
	ids := make([]int, 40)
	for i := range ids {
		g, err := decodeGeometry(squareWKB(4*float64(i)), "area")
		require.NoError(t, err)
		d.Rows = append(d.Rows, Row{Geometry: g})
		ids[i] = i
	}
	d.index = d.buildIndex(ids)
	all, err := d.SelectAreas(nil)
	require.NoError(t, err)
	end, err := d.SelectAreas([]int{39})
	require.NoError(t, err)
	// Both endpoints miss the squares. Only the first query is
	// allowed to report one of the many intermediate crossings.
	check := func(a *Areas, lo, hi float64, failAt int) (bool, int, error) {
		count := 0
		work := func(n int) error {
			count += n
			if count >= failAt {
				return context.Canceled
			}
			return nil
		}
		hit, err := a.Intersects(XY{lo, 1}, XY{hi, 1}, work, func(g *Geometry) (bool, error) {
			return g.IntersectsPath([]float64{lo, hi}, []float64{1, 1}, work)
		})
		return hit, count, err
	}
	hit, _, err := check(all, -1, 155, math.MaxInt)
	require.NoError(t, err)
	require.True(t, hit)
	hit, _, err = check(end, -1, 155, math.MaxInt)
	require.NoError(t, err)
	require.False(t, hit)
	hit, cost, err := check(end, 155, 159, math.MaxInt)
	require.NoError(t, err)
	require.True(t, hit)
	for n := 1; n <= cost; n++ {
		hit, _, err := check(end, 155, 159, n)
		require.ErrorIs(t, err, context.Canceled)
		require.False(t, hit)
	}
}

func TestWKBValidation(t *testing.T) {
	b := squareWKB(0)
	for _, v := range [][]byte{nil, b[:4], b[:len(b)-1], append(b, 0), {1, 3, 0, 0, 0, 255, 255, 255, 255}} {
		_, err := decodeGeometry(v, "area")
		require.Error(t, err)
	}
	_, err := decodeGeometry(b, "line")
	require.Error(t, err)
	// Big-endian Point, plus two nonfinite coordinates.
	for _, x := range []float64{-97.5, math.Inf(-1), math.NaN()} {
		p := binary.BigEndian.AppendUint64([]byte{0, 0, 0, 0, 1}, math.Float64bits(x))
		p = binary.BigEndian.AppendUint64(p, math.Float64bits(35.5))
		g, err := decodeGeometry(p, "point")
		if x == -97.5 {
			require.NoError(t, err)
			require.Equal(t, XY{x, 35.5}, g.Coordinates)
		} else {
			require.Error(t, err)
		}
	}
}

func FuzzDecodeGeometry(f *testing.F) {
	f.Add(squareWKB(0))
	f.Add([]byte{1, 6, 0, 0, 0, 0, 0, 0, 0})
	f.Fuzz(func(t *testing.T, b []byte) {
		for _, kind := range []string{"point", "line", "area"} {
			g, err := decodeGeometry(b, kind)
			if err == nil && kind == "area" {
				_, err = g.covers(XY{0, 0}, func(int) error { return nil })
				require.NoError(t, err)
			}
		}
	})
}
