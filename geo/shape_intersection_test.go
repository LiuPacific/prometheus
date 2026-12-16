// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

//go:build geosqlite && cgo

package geo

import (
	"context"
	"math"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/prometheus/prometheus/geo/catalog"
	v2 "github.com/prometheus/prometheus/geo/writepb/v2"
)

func TestShapeStaticIntersections(t *testing.T) {
	file := filepath.Join(t.TempDir(), "zones.sqlite")
	out, err := exec.CommandContext(t.Context(), "python3", "-c", `import sqlite3,sys
with sqlite3.connect(sys.argv[1]) as db:
 db.enable_load_extension(True)
 db.load_extension("mod_spatialite")
 db.executescript("""
 CREATE TABLE zones(id TEXT, shape BLOB);
 INSERT INTO zones VALUES('A',GeomFromText('MULTIPOLYGON(((0 0,8 0,8 8,0 8,0 0),(2 2,2 6,6 6,6 2,2 2)),((12 2,14 2,14 4,12 4,12 2)))',5070));
 INSERT INTO zones VALUES('B',GeomFromText('POLYGON((3 3,5 3,5 5,3 5,3 3))',5070));
 """)
`, file).CombinedOutput()
	require.NoError(t, err, "%s", out)
	snap, err := catalog.Load("", catalog.Config{File: file, Layers: map[string]catalog.Source{
		"zones": {Key: "id", Geometry: "shape", Type: "area", CRS: "EPSG:5070", Fields: map[string]string{"id": "string"}},
	}})
	require.NoError(t, err)
	layer, err := snap.Lookup("zones", true)
	require.NoError(t, err)
	idx, ok := layer.Index("A")
	require.True(t, ok)
	a, err := layer.SelectAreas([]int{idx})
	require.NoError(t, err)
	all, err := layer.SelectAreas(nil)
	require.NoError(t, err)

	// The second feature occupies only the interior of the first one's hole.
	aroundA := rectanglePath(-1, -1, 10, 10)
	gap := pathBatch(multiLineBody, []xy{{-2, 1}, {-1, 1}}, []xy{{9, 1}, {10, 1}})
	for _, tc := range []struct {
		name        string
		in          *v2.Batch
		onlyA, both bool
	}{
		{"empty lines", pathBatch(multiLineBody), false, false},
		{"empty polygons", pathBatch(multiPolygonBody), false, false},
		{"no phantom edge", gap, false, false},
		{"crossing without inside vertices", pathBatch(lineBody, []xy{{-1, 1}, {20, 1}}), true, true},
		{"inside static hole", pathBatch(lineBody, []xy{{3.5, 4}, {4.5, 4}}), false, true},
		{"on the hole", pathBatch(lineBody, []xy{{2, 3}, {2, 5}}), true, true},
		{"one ulp into the hole", pathBatch(lineBody, []xy{{math.Nextafter(2, 3), 3}, {math.Nextafter(2, 3), 5}}), false, false},
		{"one ulp outside", pathBatch(lineBody, []xy{{0, -math.SmallestNonzeroFloat64}, {8, -math.SmallestNonzeroFloat64}}), false, false},
		{"closed line is not an area", pathBatch(lineBody, aroundA), false, false},
		{"fully contained static", pathBatch(polygonBody, aroundA), true, true},
		{"second static part enclosed", pathBatch(polygonBody, rectanglePath(11, 1, 4, 4)), true, true},
		{"inside static", pathBatch(polygonBody, rectanglePath(0.5, 0.5, 1, 1)), true, true},
		{"tangent corner", pathBatch(polygonBody, rectanglePath(8, 8, 1, 1)), true, true},
		{"static inside dynamic hole", pathBatch(polygonBody, rectanglePath(-2, -2, 12, 12), aroundA), false, false},
		{"separate parts", pathBatch(multiPolygonBody, rectanglePath(-3, 1, 1, 1), rectanglePath(9, 1, 1, 1)), false, false},
		{"shared bounding box only", pathBatch(polygonBody, []xy{{7, 10}, {10, 10}, {10, 7}, {7, 10}}), false, false},
		{"third island in static hole", pathBatch(multiPolygonBody, rectanglePath(-3, 1, 1, 1), rectanglePath(9, 1, 1, 1), rectanglePath(3.5, 3.5, 1, 1)), false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := shapeColumnsForTest(t, tc.in)
			for selection, want := range map[*catalog.Areas]bool{a: tc.onlyA, all: tc.both} {
				q := NewQuery(View{}, nil, DefaultQueryLimits())
				got, err := m.intersectsAreas(t.Context(), q, selection)
				require.NoError(t, err)
				require.Equal(t, want, got)
			}
		})
	}
	m := shapeColumnsForTest(t, gap)
	q := NewQuery(View{}, nil, QueryLimits{})
	_, err = m.intersectsAreas(t.Context(), q, a)
	require.ErrorIs(t, err, ErrQueryLimit)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = m.intersectsAreas(ctx, q, a)
	require.ErrorIs(t, err, context.Canceled)
}
