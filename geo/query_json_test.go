// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bytes"
	"encoding/json"
	"io"
	"math"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo/geotest"
	"github.com/prometheus/prometheus/model/labels"
)

func TestJSONNumbersMatchEncodingJSON(t *testing.T) {
	check := func(n float64) {
		t.Helper()
		if math.IsNaN(n) || math.IsInf(n, 0) {
			return
		}
		want, err := json.Marshal(n)
		require.NoError(t, err)
		if got := appendPositionNumber(nil, n); !bytes.Equal(want, got) {
			t.Fatalf("position %g want %s got %s", n, want, got)
		}
		got := appendJSONNumber(nil, n)
		if !bytes.Equal(want, got) {
			t.Fatalf("input %g want %s got %s", n, want, got)
		}
	}
	r := rand.New(rand.NewPCG(1, 2))
	for range 10000 {
		check(math.Float64frombits(r.Uint64()))
		check(float64(r.Int64N(200000001) - 100000000))
		v := float64(r.Int64N(1<<45)-(1<<44)) / 1000
		check(v)
		check(math.Nextafter(v, math.Inf(1)))
		check(math.Nextafter(v, math.Inf(-1)))
	}
	for _, v := range []float64{0, math.Copysign(0, -1), 1e-6, 1e-7, 1e21, 1e20, 0.01, 0.003, 0.20, -1.01, 123.3, 9, 10, 99, -100, 999, 1000, -9999, 10000, 99999999, -100000000, 1 << 53, math.MaxFloat64, math.SmallestNonzeroFloat64} {
		check(v)
	}
}

func TestPagedGeometryJSON(t *testing.T) {
	s, err := Open(t.TempDir(), parallelOptions("wal"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	opts, fixture := receiverFixture()
	h, err := NewReceiver(s, opts)
	require.NoError(t, err)
	base := fixture.Series[0]
	scan := base.Observations[0].GetMultipoint()
	scan.Points[0].Attrs["cluster_id"] = &geotest.Attribute{Value: &geotest.TextValue{Text: "<雪>\u2028\n&\"\\\t"}}
	for i := range 1500 {
		x := float64(i) / 1000
		p := &geotest.Point{X: proto.Float64(x), Y: proto.Float64(-x)}
		if i%3 == 0 {
			p.Attrs = map[string]*geotest.Attribute{"confidence": attributeNumber([]float64{math.NaN(), math.Inf(1), -1.23, math.Inf(-1), math.Copysign(0, -1)}[i%5])}
		}
		scan.Points = append(scan.Points, p)
	}
	postStoreObservations(t, h, base, 204)
	late := vehicleSeries(-1, 42)
	late.Labels["vehicle"] = "<&雪"
	postStoreObservations(t, h, late, 204)
	postStoreObservations(t, h, vehicleSeries(0, 1), 204)

	var work LookupBuffer
	check := func(at int64, name string) {
		t.Helper()
		q := NewQuery(s.Snapshot(), h.QuerySchemas(), DefaultQueryLimits())
		var ms []*labels.Matcher
		if name != "" {
			ms = append(ms, &labels.Matcher{Type: labels.MatchEqual, Name: labels.MetricName, Value: name})
		}
		prepare := func() *PreparedSelection {
			p, err := q.PrepareSelection(t.Context(), ms, at, proto.Int64(0), nil)
			require.NoError(t, err)
			return p
		}
		before := q.memoryLeft
		owned, err := prepare().Geometry()
		require.NoError(t, err)
		type result struct {
			*GeometryResult
			At int64 `json:"evaluation_ms"`
		}
		raw, err := json.Marshal(struct {
			Status string `json:"status"`
			Data   result `json:"data"`
		}{"success", result{owned, at}})
		require.NoError(t, err)
		owned.Release()
		require.Equal(t, before, q.memoryLeft)
		out, err := prepare().GeometryJSON()
		require.NoError(t, err)
		var buf bytes.Buffer
		n, err := out.WriteTo(&buf)
		require.NoError(t, err)
		require.Equal(t, int64(out.Len()), n)
		if !bytes.Equal(raw, buf.Bytes()) {
			t.Fatalf("JSON differs at %d (want %d bytes, got %d)", at, len(raw), buf.Len())
		}
		for page := &out.first; page != nil; page = page.next {
			require.LessOrEqual(t, cap(page.data), resultPageBytes)
		}
		out.Release()
		require.Equal(t, before, q.memoryLeft)
		out, err = q.LookupJSON(t.Context(), ms, at, proto.Int64(0), &work)
		require.NoError(t, err)
		require.Zero(t, work.selection)
		require.Zero(t, work.point)
		buf.Reset()
		n, err = out.WriteTo(&buf)
		require.NoError(t, err)
		require.Equal(t, int64(len(raw)), n)
		require.True(t, bytes.Equal(raw, buf.Bytes()))
		out.Release()
		require.Equal(t, before, q.memoryLeft)
	}
	for pass := range 2 {
		if pass > 0 {
			require.NoError(t, s.Drain(t.Context()))
		}
		for _, at := range []int64{-2, -1, 0, 1, 2} {
			check(at, "")
		}
		check(0, "vehicle_position")
		check(1, "fire_hotspots")
	}
	for _, limit := range []int{2, 500, 2100, 10000} {
		l := DefaultQueryLimits()
		l.MaxResults = limit
		if limit > 1500 {
			l.MaxBytes = limit
		}
		q := NewQuery(s.Snapshot(), h.QuerySchemas(), l)
		p, err := q.PrepareSelection(t.Context(), nil, 0, proto.Int64(0), nil)
		require.NoError(t, err)
		out, err := p.GeometryJSON()
		require.ErrorIs(t, err, ErrQueryLimit)
		require.Nil(t, out)
		require.Equal(t, l.MaxBytes, q.memoryLeft)
		out, err = q.LookupJSON(t.Context(), nil, 0, proto.Int64(0), &work)
		require.ErrorIs(t, err, ErrQueryLimit)
		require.Nil(t, out)
		require.Zero(t, work.selection)
		require.Equal(t, l.MaxBytes, q.memoryLeft)
	}
}

type shortResultWriter struct{}

func (shortResultWriter) Write(b []byte) (int, error) { return len(b) - 1, nil }

func TestJSONTextAcrossPages(t *testing.T) {
	q := NewQuery(View{}, nil, DefaultQueryLimits())
	before := q.memoryLeft
	w := &jsonPages{}
	w.q = q
	s := strings.Repeat("<\u2028汉雪\n\"&\\", 10000)
	want, err := json.Marshal(s)
	require.NoError(t, err)
	w.text(s)
	require.NoError(t, w.err)
	var buf bytes.Buffer
	_, err = w.WriteTo(&buf)
	require.NoError(t, err)
	require.True(t, bytes.Equal(want, buf.Bytes()))
	_, err = w.WriteTo(shortResultWriter{})
	require.ErrorIs(t, err, io.ErrShortWrite)
	w.Release()
	require.Equal(t, before, q.memoryLeft)
}
