// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/prometheus/prometheus/geo/geotest"
)

func storageRecords(t *testing.T) []Record {
	t.Helper()
	x, y := 0.0, -1.5
	p := &geotest.Point{X: &x, Y: &y}
	attrs := map[string]*geotest.Attribute{
		"empty": {Value: &geotest.TextValue{Text: ""}},
		"zero":  {Value: &geotest.NumberValue{Number: 0}},
	}
	points := make([]*geotest.Point, 24)
	for i := range points {
		points[i] = p
	}
	points[1] = &geotest.Point{X: &x, Y: &y, Attrs: attrs}
	times := []int64{100, 101, 90}
	obs := []*geotest.Observation{
		{TimestampMs: &times[0], Attrs: attrs, Geometry: &geotest.PointGeometry{Point: p}},
		{TimestampMs: &times[1], Attrs: attrs, Geometry: &geotest.ScanGeometry{Multipoint: &geotest.MultiPoint{Points: points}}},
		{TimestampMs: &times[2], Geometry: &geotest.ScanGeometry{Multipoint: &geotest.MultiPoint{}}},
	}
	var out []Record
	for i, o := range obs {
		fields := map[string]string{"empty": "string", "zero": "float64"}
		shape := "point"
		if i > 0 {
			shape = "multipoint"
		}
		r, err := observationRecord(fmt.Sprintf("{\"__name__\":\"p%d\"}", i), MetricSchema{Geometry: shape, ObservationAttributes: fields, PointAttributes: fields, DefaultCRS: "A"}, o)
		require.NoError(t, err)
		r.SeriesID = uint64(i + 1)
		out = append(out, r)
	}
	return out
}
