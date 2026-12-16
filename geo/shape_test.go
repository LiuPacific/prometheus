// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bytes"
	"encoding/json"
	"strconv"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	v2 "github.com/prometheus/prometheus/geo/writepb/v2"
)

func TestShapeQuerySchemaGeneration(t *testing.T) {
	store, err := Open(t.TempDir(), DefaultStoreOptions())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	opts, _ := shapeFixture()
	r, err := NewReceiver(store, opts)
	require.NoError(t, err)
	before := r.NewQuery(store.Snapshot(), DefaultQueryLimits())
	name, age := "multilinestring", int64(0)
	matchers := metricMatchers(name)
	exposed, err := before.Bind(matchers, &age)
	require.NoError(t, err)
	delete(exposed, name)
	changed := opts.Metrics[name]
	changed.DefaultCRS = "EPSG:32601"
	opts.Metrics[name] = changed
	require.NoError(t, r.ApplyOptions(opts))
	check := func(q *Query, crs string) {
		sel, err := q.PrepareSelection(t.Context(), matchers, 0, &age, nil)
		require.NoError(t, err)
		defer sel.Close()
		require.Len(t, sel.schemas, 1)
		require.Equal(t, crs, sel.schemas[name].DefaultCRS)
	}
	check(before, "EPSG:5070")
	check(r.NewQuery(store.Snapshot(), DefaultQueryLimits()), "EPSG:32601")
	delete(opts.Metrics, name)
	require.NoError(t, r.ApplyOptions(opts))
	_, err = r.NewQuery(store.Snapshot(), DefaultQueryLimits()).Bind(matchers, &age)
	require.ErrorIs(t, err, ErrInvalidArgument)
	check(before, "EPSG:5070")
}

func shapeFixture() (ReceiverOptions, *v2.Request) {
	opts := DefaultReceiverOptions()
	opts.Metrics = make(map[string]MetricSchema)
	in := &v2.Request{}
	for i, name := range geometryConfigs[1:] {
		kind := v2.Geometry(i + 1)
		s := MetricSchema{Geometry: name, IdentityLabels: []string{"id"}, DefaultCRS: "EPSG:5070", ObservationAttributes: map[string]string{"quality": "string"}}
		b := &v2.Batch{Metric: name, Geometry: kind, Count: 1, SeriesCount: 1, Series: []uint32{0}, Labels: []*v2.Column{v2.Strings("id", []string{"F1"})}, TimestampMs: proto.Int64(1000)}
		switch kind {
		case v2.Geometry_POINT, v2.Geometry_MULTIPOINT:
			s.PointAttributes = map[string]string{"heat": "float64"}
			b.X, b.Y = []float64{1}, []float64{2}
			b.PointAttrs = []*v2.Column{v2.Numbers("heat", []float64{9})}
			if kind == v2.Geometry_MULTIPOINT {
				b.Offsets = []uint32{0, 1}
			}
		case v2.Geometry_POLYGON, v2.Geometry_MULTIPOLYGON:
			b.PolygonOffsets = []uint32{0, 1}
			b.RingOffsets = []uint32{0, 2}
			b.VertexOffsets = []uint32{0, 5, 10}
			b.X = []float64{0, 10, 10, 0, 0, 2, 2, 4, 4, 2}
			b.Y = []float64{0, 0, 10, 10, 0, 2, 4, 4, 2, 2}
			if kind == v2.Geometry_MULTIPOLYGON {
				b.Count = 3
				b.Series = []uint32{0, 0, 0}
				b.TimestampMs = nil
				b.TimestampsMs = []int64{1000, 2000, 3000}
				b.PolygonOffsets = []uint32{0, 1, 3, 3}
				b.RingOffsets = []uint32{0, 2, 4, 5}
				b.VertexOffsets = []uint32{0, 5, 10, 15, 20, 25}
				b.X = append(append(b.X, b.X...), 12, 15, 15, 12, 12)
				b.Y = append(append(b.Y, b.Y...), 0, 0, 2, 2, 0)
			}
		case v2.Geometry_LINESTRING:
			b.VertexOffsets = []uint32{0, 3}
			b.X, b.Y = []float64{0, 3, 3}, []float64{0, 0, 4}
		case v2.Geometry_MULTILINESTRING:
			b.Count = 3
			b.Series = []uint32{0, 0, 0}
			b.TimestampMs = nil
			b.TimestampsMs = []int64{1000, 2000, 3000}
			b.LineOffsets = []uint32{0, 1, 3, 3}
			b.VertexOffsets = []uint32{0, 2, 4, 6}
			b.X, b.Y = []float64{9, 12, 9, 12, 12, 15}, []float64{1, 5, 1, 5, 1, 1}
		}
		b.ObsAttrs = []*v2.Column{v2.Strings("quality", []string{""}).At(int(b.Count), []uint32{0})}
		opts.Metrics[name] = s
		in.Batches = append(in.Batches, b)
	}
	return opts, in
}

func sendShape(t *testing.T, h *Receiver, in *v2.Request, status int) {
	t.Helper()
	w := postV2(t, h, in, status)
	if status == 204 {
		var count uint32
		for _, b := range in.Batches {
			count += b.Count
		}
		require.Equal(t, strconv.Itoa(int(count)), w.Header().Get(AcknowledgedHeader))
	}
}

func checkShapeRead(t *testing.T, q *Query, name string, at int64, coordinates string, want float64) {
	t.Helper()
	before := q.memoryLeft
	prepare := func() *PreparedSelection {
		s, err := q.PrepareSelection(t.Context(), metricMatchers(name), at, proto.Int64(0), nil)
		require.NoError(t, err)
		return s
	}
	g, err := prepare().Geometry()
	require.NoError(t, err)
	require.Len(t, g.Observations, 1)
	row := g.Observations[0]
	require.Equal(t, geometryNames[schemaKind(name)], row.Type)
	require.Equal(t, "EPSG:5070", row.CRS)
	require.Equal(t, at, row.Time)
	require.Equal(t, "F1", row.Labels.Get("id"))
	if at == 1000 {
		require.Contains(t, row.Attrs, "quality")
	} else {
		require.NotContains(t, row.Attrs, "quality")
	}
	body, err := json.Marshal(row)
	require.NoError(t, err)
	if coordinates != "" {
		require.NotContains(t, string(body), `"points":`)
		got, err := json.Marshal(row.Coordinates)
		require.NoError(t, err)
		require.JSONEq(t, coordinates, string(got))
		op := "geo_area"
		if isLine(schemaKind(name)) {
			op = "geo_length"
		}
		samples, err := q.ShapeValues(t.Context(), g, op, nil, 2)
		require.NoError(t, err)
		require.Len(t, samples, 1)
		require.Equal(t, want, samples[0].Value)
		q.ReleaseSamples(samples)
		samples, err = prepare().ShapeValues(op, nil, 2)
		require.NoError(t, err)
		require.Len(t, samples, 1)
		require.Equal(t, want, samples[0].Value)
		q.ReleaseSamples(samples)
		_, err = prepare().Projected(nil, 2)
		require.ErrorIs(t, err, ErrInvalidArgument)
	} else {
		require.Len(t, row.Points, 1)
		require.Equal(t, 9., row.Points[0].Attrs["heat"].Number)
	}
	g.Release()
	out, err := q.LookupJSON(t.Context(), metricMatchers(name), at, proto.Int64(0), nil)
	require.NoError(t, err)
	var buf bytes.Buffer
	_, err = out.WriteTo(&buf)
	require.NoError(t, err)
	require.Equal(t, out.Len(), buf.Len())
	require.JSONEq(t, `{"status":"success","data":{"observations":[`+string(body)+`],"diagnostics":[],"evaluation_ms":`+strconv.FormatInt(at, 10)+`}}`, buf.String())
	out.Release()
	require.Equal(t, before, q.memoryLeft)
}

func TestShapeMixedLifecycle(t *testing.T) {
	for _, mode := range []string{"memory", "wal"} {
		t.Run(mode, func(t *testing.T) {
			cfg, in := shapeFixture()
			dir := t.TempDir()
			for pass := range 2 {
				s, err := Open(dir, parallelOptions(mode))
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, s.Close()) })
				h, err := NewReceiver(s, cfg)
				require.NoError(t, err)
				sendShape(t, h, in, 204)
				require.Equal(t, uint64(10), s.Snapshot().lsn)
				check := func() {
					q := h.NewQuery(s.Snapshot(), DefaultQueryLimits())
					const a = `[[[0,0],[10,0],[10,10],[0,10],[0,0]],[[2,2],[2,4],[4,4],[4,2],[2,2]]]`
					checkShapeRead(t, q, "point", 1000, "", 0)
					checkShapeRead(t, q, "multipoint", 1000, "", 0)
					checkShapeRead(t, q, "polygon", 1000, a, 96)
					checkShapeRead(t, q, "multipolygon", 1000, "["+a+"]", 96)
					checkShapeRead(t, q, "multipolygon", 2000, "["+a+`,[[[12,0],[15,0],[15,2],[12,2],[12,0]]]]`, 102)
					checkShapeRead(t, q, "multipolygon", 3000, "[]", 0)
					checkShapeRead(t, q, "linestring", 1000, `[[0,0],[3,0],[3,4]]`, 7)
					checkShapeRead(t, q, "multilinestring", 1000, `[[[9,1],[12,5]]]`, 5)
					checkShapeRead(t, q, "multilinestring", 2000, `[[[9,1],[12,5]],[[12,1],[15,1]]]`, 8)
					checkShapeRead(t, q, "multilinestring", 3000, "[]", 0)
					sendShape(t, h, in, 204)
					for _, j := range []int{2, 3, 4, 5} {
						b := proto.CloneOf(in.Batches[j])
						if j < 4 {
							b.X[7] = 5
						} else {
							b.X[1]++
						}
						sendShape(t, h, &v2.Request{Batches: []*v2.Batch{b}}, 400)
					}
					require.Equal(t, uint64(10), s.Snapshot().lsn)
				}
				check()
				require.NoError(t, s.Drain(t.Context()))
				check()
				require.Equal(t, float64(1-pass), testutil.ToFloat64(s.metrics.newMembers))
				for i := polygonBody; i <= multiLineBody; i++ {
					require.Zero(t, testutil.ToFloat64(s.metrics.shapes[i].queueBytes))
					require.Positive(t, testutil.ToFloat64(s.metrics.shapes[i].duplicates))
				}
				require.NoError(t, s.Close())
			}
		})
	}
}
