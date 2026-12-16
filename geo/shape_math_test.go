// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"math"
	"math/big"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	v2 "github.com/prometheus/prometheus/geo/writepb/v2"
)

func shapeColumnsForTest(t *testing.T, b *v2.Batch) *memberColumns {
	t.Helper()
	opts := DefaultReceiverOptions()
	require.NoError(t, validateShapeOffsets(b, 1, len(b.X)))
	m, err := (packedScan{}).decodeShape(b, 0, &opts, nil, &shapeWork{ctx: t.Context(), left: opts.MaxAreaChecks})
	require.NoError(t, err)
	return m
}

// A rational triangulation relative to the first vertex is independent of
// the binary integer shoelace accumulator used in production.
func triangulatedArea(vertices []xy) *big.Rat {
	delta := func(a, b float64) *big.Rat {
		return new(big.Rat).Sub(new(big.Rat).SetFloat64(a), new(big.Rat).SetFloat64(b))
	}
	first := vertices[0]
	total := new(big.Rat)
	for i := 1; i < len(vertices)-2; i++ {
		a, b := vertices[i], vertices[i+1]
		left := new(big.Rat).Mul(delta(a.x, first.x), delta(b.y, first.y))
		right := new(big.Rat).Mul(delta(b.x, first.x), delta(a.y, first.y))
		total.Add(total, left.Sub(left, right))
	}
	return total.Abs(total).Quo(total, big.NewRat(2, 1))
}

func TestShapeExactArea(t *testing.T) {
	q := NewQuery(View{}, nil, DefaultQueryLimits())
	test := func(paths ...[]xy) {
		t.Helper()
		m := shapeColumnsForTest(t, pathBatch(polygonBody, paths...))
		want := triangulatedArea(paths[0])
		for _, h := range paths[1:] {
			want.Sub(want, triangulatedArea(h))
		}
		ref, _ := want.Float64()
		got, err := m.area(t.Context(), q)
		if ref == 0 || math.IsInf(ref, 0) {
			require.ErrorIs(t, err, ErrQuery)
		} else {
			require.NoError(t, err)
			require.Equal(t, ref, got)
		}
		require.Equal(t, DefaultQueryLimits().MaxBytes, q.memoryLeft)
	}
	shell := rectanglePath(0, 0, 10000, 10000)
	hole := rectanglePath(2000, 2000, 2000, 2000)
	test(shell, hole)
	slices.Reverse(hole)
	test(shell, hole)
	slices.Reverse(shell)
	test(shell, hole)
	test(rectanglePath(1<<52, -1<<52, 3, 5))
	test(rectanglePath(-1.25, -3.5, 5, 7), rectanglePath(0, -1, math.SmallestNonzeroFloat64, 2))
	test(rectanglePath(-1e-100, 0, 1e-100, 1e-200))
	test(rectanglePath(0, 0, 1e-200, 1e-200))
	test(rectanglePath(0, 0, 1e180, 1e180))
	test(rectanglePath(0, 0, math.SmallestNonzeroFloat64, 1))
	test(rectanglePath(0, 0, 1e308, 1e-308))
	// Exercise many binary scales and non-axis-aligned edges.
	rng := rand.New(rand.NewPCG(100, 32))
	for range 256 {
		a := math.Ldexp(1+rng.Float64(), rng.IntN(1200)-600)
		b := math.Ldexp(1+rng.Float64(), rng.IntN(1200)-600)
		test([]xy{{0, 0}, {a, -b / 3}, {2 * a, b / 5}, {a / 3, b}, {0, 0}})
	}
	m := shapeColumnsForTest(t, pathBatch(polygonBody, rectanglePath(0, 0, 0.2, 1.5)))
	q.memoryLeft = 1024
	_, err := m.area(t.Context(), q)
	require.ErrorIs(t, err, ErrQueryLimit)
	require.Equal(t, 1024, q.memoryLeft)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = m.area(ctx, q)
	require.ErrorIs(t, err, context.Canceled)
}

func TestShapeLineLength(t *testing.T) {
	for _, tc := range []struct {
		paths [][]xy
		want  float64
	}{
		{nil, 0},
		{[][]xy{{{0, 0}, {3000, 0}, {3000, 4000}}}, 7000},
		{[][]xy{{{9000, 1000}, {12000, 5000}}, {{12000, 1000}, {15000, 1000}}}, 8000},
		{[][]xy{{{0, 0}, {3, 4}, {0, 0}}}, 10},
		{[][]xy{{{3, 4}, {3, 0}, {0, 0}, {3, 4}}}, 12},
		{[][]xy{{{0, 0}, {1e16, 0}}, horizontalPath(11)}, 1e16 + 10},
		{[][]xy{{{0, 0}, {1e200, 1e200}}}, math.Sqrt2 * 1e200},
		{[][]xy{{{0, 0}, {1e-200, 1e-200}}}, math.Sqrt2 * 1e-200},
	} {
		m := shapeColumnsForTest(t, pathBatch(multiLineBody, tc.paths...))
		got, err := m.length(t.Context())
		require.NoError(t, err)
		if tc.want > 0 && (tc.want < 1e-150 || tc.want > 1e150) {
			require.InEpsilon(t, tc.want, got, 1e-14)
		} else {
			require.Equal(t, tc.want, got)
		}
	}
	for _, path := range [][]xy{{{-math.MaxFloat64, 0}, {math.MaxFloat64, 0}}, {{0, 0}, {math.MaxFloat64, 0}, {0, 0}}} {
		m := shapeColumnsForTest(t, pathBatch(lineBody, path))
		_, err := m.length(t.Context())
		require.ErrorIs(t, err, ErrQuery)
	}
}

func TestShapeProjectionSystems(t *testing.T) {
	for _, crs := range []string{"EPSG:5070", "EPSG:32601", "EPSG:32660", "EPSG:32701", "EPSG:32760"} {
		require.True(t, metricPlane(crs), crs)
	}
	for _, crs := range []string{"", "EPSG:3857", "EPSG:4326", "WGS84", "EPSG:32600", "EPSG:32761", "EPSG:3261", "EPSG:327-1", "epsg:5070"} {
		require.False(t, metricPlane(crs), crs)
	}
}
