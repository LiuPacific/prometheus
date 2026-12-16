// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bytes"
	"context"
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo/geotest"
	readv1 "github.com/prometheus/prometheus/geo/readpb/v1"
	"github.com/prometheus/prometheus/model/labels"
)

func TestLookupWirePages(t *testing.T) {
	long := strings.Repeat("水", 2*resultPageBytes)
	special := math.Float64frombits(0x7ff8000000000021)
	scan := &memberColumns{
		x: make([]float64, 2200), y: make([]float64, 2200),
		attrs: []memoryAttributeColumn{
			{name: "a", positions: []uint32{3, 5}, texts: []string{"", long}},
			{name: "b", present: []uint64{3}, numbers: []uint64{0, math.Float64bits(special)}},
		},
	}
	scan.x[2077], scan.y[2101] = math.Copysign(0, -1), special
	view := ObservationView{Labels: labels.FromStrings("a", "α", "b", "B"), Time: -99, CRS: "OGC:CRS84", columns: scan}
	view.attrs = []nativeAttr{{name: "a", bits: math.Float64bits(special)}, {name: "b", isText: true}}
	ls := []*readv1.Label{{Name: "a", Value: "α"}, {Name: "b", Value: "B"}}
	attrs := []*readv1.Column{{Name: "a", NumberBits: []uint64{math.Float64bits(special)}}, {Name: "b", Texts: []string{""}}}
	expected := &readv1.LookupResponse{Rows: []*readv1.Row{
		{Kind: readv1.Row_MISSING},
		{Kind: readv1.Row_STALE, Labels: ls, ObservationMs: -99},
		{Kind: readv1.Row_COUNT, Labels: ls, EvaluationMs: math.MinInt64, ObservationMs: -99, Count: 128},
		{
			Kind: readv1.Row_MULTIPOINT, Labels: ls, EvaluationMs: -1, ObservationMs: -99, Crs: view.CRS,
			X: scan.x, Y: scan.y, ObsAttrs: attrs, PointAttrs: []*readv1.Column{
				{Name: "a", Positions: []uint32{3, 5}, Texts: []string{"", long}},
				{Name: "b", Bitmap: []uint64{3}, NumberBits: []uint64{0, math.Float64bits(special)}},
			},
		},
		{
			Kind: readv1.Row_POINT, Labels: ls, EvaluationMs: 1, ObservationMs: -99, Crs: view.CRS,
			X: []float64{0}, Y: []float64{-2}, ObsAttrs: attrs, PointAttrs: attrs,
		},
	}}
	want, err := proto.Marshal(expected)
	require.NoError(t, err)
	for _, n := range []int{0, 1, 2, 127, 128, 2048, resultPageBytes - 1} {
		q := NewQuery(View{}, nil, DefaultQueryLimits())
		r := &EncodedResult{q: q}
		r.first.data, r.tail = make([]byte, 0, n), &r.first
		for _, ref := range expected.Rows {
			row := lookupRow{observation: view, evaluation: ref.EvaluationMs, kind: ref.Kind, count: ref.Count}
			if ref.Kind == readv1.Row_MISSING {
				row.observation = ObservationView{}
			}
			row.point = PointView{Y: -2, attributeView: view.attributeView}
			require.NoError(t, row.appendTo(r))
		}
		for p := r.first.next; p != nil; p = p.next {
			require.Equal(t, resultPageBytes, cap(p.data))
		}
		var buf bytes.Buffer
		written, err := r.WriteTo(&buf)
		require.NoError(t, err)
		require.Equal(t, len(want), r.Len())
		require.Equal(t, int(written), r.Len())
		require.True(t, bytes.Equal(want, buf.Bytes()))
		r.Release()
		require.Equal(t, DefaultQueryLimits().MaxBytes, q.memoryLeft)
	}
}

func decodeLookup(t *testing.T, q *Query, req *readv1.LookupRequest) []*readv1.Row {
	t.Helper()
	return decodeBufferedLookup(t, q, req, new(LookupBuffer))
}

func decodeBufferedLookup(t *testing.T, q *Query, req *readv1.LookupRequest, work *LookupBuffer) []*readv1.Row {
	t.Helper()
	initial := q.memoryLeft
	result, err := q.Lookup(t.Context(), req, 50000, work)
	require.NoError(t, err)
	require.Zero(t, work.selection)
	require.Zero(t, work.filter)
	require.Zero(t, work.point)
	var buf bytes.Buffer
	n, err := result.WriteTo(&buf)
	require.NoError(t, err)
	require.Equal(t, int(n), result.Len())
	var decoded readv1.LookupResponse
	require.NoError(t, proto.Unmarshal(buf.Bytes(), &decoded))
	result.Release()
	result.Release()
	require.Equal(t, initial, q.memoryLeft)
	return decoded.Rows
}

func TestLookupBufferSequentialReuse(t *testing.T) {
	s, h := seriesPageFixture(t, "memory")
	postStoreObservations(t, h, vehicleSeries(7, 1), 204)
	require.NoError(t, s.Drain(t.Context()))
	q := func() *Query { return NewQuery(s.Snapshot(), h.QuerySchemas(), DefaultQueryLimits()) }
	req := &readv1.LookupRequest{Metric: "vehicle_position", Label: "vehicle", Values: []string{"A"}, StartMs: 7, MaxAgeMs: proto.Int64(0)}
	var work LookupBuffer
	read := func() *readv1.Row {
		rows := decodeBufferedLookup(t, q(), req, &work)
		require.Len(t, rows, 1)
		return rows[0]
	}
	original := read()
	awaitSeriesPages(t, s, 1)
	require.True(t, proto.Equal(original, read()))
	req.Count = &readv1.Count{Field: "missing", Ge: 1}
	invalid := q()
	_, err := invalid.Lookup(t.Context(), req, 10, &work)
	require.ErrorIs(t, err, ErrInvalidArgument)
	require.Zero(t, work.selection)
	require.Zero(t, work.filter)
	require.Equal(t, DefaultQueryLimits().MaxBytes, invalid.memoryLeft)
	req.Count = &readv1.Count{}
	require.Equal(t, uint64(1), read().Count)
	// Fail after emitting a row into the first output page. The next
	// request must neither see that row nor reuse its selection.
	req.Steps, req.StepMs, req.MaxAgeMs = 2, 1, proto.Int64(5)
	bad := q()
	result, err := bad.Lookup(t.Context(), req, 1, &work)
	require.ErrorIs(t, err, ErrQueryLimit)
	require.Nil(t, result)
	require.Equal(t, DefaultQueryLimits().MaxBytes, bad.memoryLeft)
	require.Zero(t, work.selection)
	require.Zero(t, work.point)
	postStoreObservations(t, h, vehicleSeries(8, 5), 204)
	req.Steps, req.StepMs, req.StartMs, req.Count = 0, 0, 8, nil
	require.Equal(t, []float64{5}, read().X)
	req.StartMs = 7
	require.True(t, proto.Equal(original, read()))
}

func TestLookupFilterSlotCharge(t *testing.T) {
	q := NewQuery(View{}, nil, QueryLimits{MaxBytes: 128})
	var work LookupBuffer
	p := Predicate{Op: "geo_attr_ge", Field: "value", Number: 4}
	// Only the slot inside the reserved lookup workspace is free to use.
	plan, err := q.prepareFilters(t.Context(), nil, []Predicate{p}, work.filter[:])
	require.NoError(t, err)
	require.Same(t, &work.filter[0], &plan.members[0])
	require.Zero(t, plan.held)
	require.Equal(t, 128, q.memoryLeft)
	_, err = q.prepareFilters(t.Context(), nil, []Predicate{p, p}, work.filter[:])
	require.ErrorIs(t, err, ErrQueryLimit)
	plan, err = q.prepareFilters(t.Context(), nil, []Predicate{p}, nil)
	require.NoError(t, err)
	require.Equal(t, 128, plan.held)
	require.Zero(t, q.memoryLeft)
	q.ReleaseBytes(plan.held)
}

func TestLookupOrderedSparseAndEmpty(t *testing.T) {
	for _, mode := range []string{"wal", "memory"} {
		t.Run(mode, func(t *testing.T) {
			s, err := Open(t.TempDir(), parallelOptions(mode))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, s.Close()) })
			opts, data := receiverFixture()
			h, err := NewReceiver(s, opts)
			require.NoError(t, err)
			scan := data.Series[0].Observations[0].GetMultipoint()
			large := make([]*geotest.Point, 2000)
			for i := range large {
				large[i] = &geotest.Point{X: proto.Float64(float64(i % 20)), Y: proto.Float64(float64(i % 9))}
				if i%10 == 0 {
					large[i].Attrs = map[string]*geotest.Attribute{"confidence": attributeNumber(float64(i))}
				}
			}
			large[1] = scan.Points[0]
			scan.Points = large
			before := s.Snapshot()
			postStoreObservations(t, h, data.Series[0], 204)
			req := &readv1.LookupRequest{Metric: "fire_hotspots", Label: "region", Values: []string{"forest_17", "forest_17", "unknown"}, MaxAgeMs: proto.Int64(0), StartMs: -1, StepMs: 1, Steps: 4}
			query := func(v View) *Query { return NewQuery(v, h.QuerySchemas(), DefaultQueryLimits()) }
			require.Empty(t, decodeLookup(t, query(before), req))
			view := s.Snapshot()
			for i := range 2 {
				if i > 0 {
					require.NoError(t, s.Drain(t.Context()))
				}
				rows := decodeLookup(t, query(view), req)
				require.Len(t, rows, 4)
				require.Equal(t, readv1.Row_MISSING, rows[0].Kind)
				r := rows[1]
				require.Equal(t, readv1.Row_MULTIPOINT, r.Kind)
				require.Equal(t, "OGC:CRS84", r.Crs)
				require.Len(t, r.X, len(large))
				for j := range large {
					require.Equal(t, *large[j].X, r.X[j])
					require.Equal(t, *large[j].Y, r.Y[j])
				}
				require.Equal(t, []string{"ok"}, r.ObsAttrs[0].Texts)
				require.Len(t, r.PointAttrs, 2)
				require.Equal(t, []uint32{1}, r.PointAttrs[0].Positions)
				require.Equal(t, []string{""}, r.PointAttrs[0].Texts)
				require.Len(t, r.PointAttrs[1].NumberBits, 201)
				require.Equal(t, math.Float64bits(1990), r.PointAttrs[1].NumberBits[200])
				require.Equal(t, uint64(0x100403), r.PointAttrs[1].Bitmap[0]&0x1fffff)
				require.Equal(t, readv1.Row_MULTIPOINT, rows[2].Kind)
				require.Empty(t, rows[2].X)
				require.Equal(t, readv1.Row_STALE, rows[3].Kind)
				require.Equal(t, int64(1), rows[3].ObservationMs)
				req.Count = &readv1.Count{Field: "confidence", Ge: 1000}
				q := query(view)
				counts := decodeLookup(t, q, req)
				require.Equal(t, readv1.Row_COUNT, counts[1].Kind)
				require.Equal(t, uint64(100), counts[1].Count)
				require.Zero(t, counts[2].Count)
				require.Equal(t, 2*len(large), DefaultQueryLimits().MaxMembers-q.left.MaxMembers)
				req.Count = nil
			}
		})
	}
}

func TestLookupBudgetsAndValidation(t *testing.T) {
	s, err := Open(t.TempDir(), parallelOptions("memory"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	opts, data := receiverFixture()
	h, err := NewReceiver(s, opts)
	require.NoError(t, err)
	postStoreObservations(t, h, data.Series[0], 204)
	req := &readv1.LookupRequest{Metric: "fire_hotspots", Label: "region", Values: []string{"forest_17"}, MaxAgeMs: proto.Int64(100), Steps: 2, StepMs: 1, Count: &readv1.Count{Field: "confidence", Ge: 0}}
	check := func(ctx context.Context, r *readv1.LookupRequest, limits QueryLimits, maxSamples int, want error) {
		t.Helper()
		q := NewQuery(s.Snapshot(), h.QuerySchemas(), limits)
		out, err := q.Lookup(ctx, r, maxSamples, new(LookupBuffer))
		require.ErrorIs(t, err, want)
		require.Nil(t, out)
		require.Equal(t, limits.MaxBytes, q.memoryLeft)
	}
	l := DefaultQueryLimits()
	check(t.Context(), req, l, 1, ErrQueryLimit)
	for _, bad := range []func(*readv1.LookupRequest){
		func(r *readv1.LookupRequest) { r.Values = []string{""} },
		func(r *readv1.LookupRequest) { r.Label = "__name__" },
		func(r *readv1.LookupRequest) { r.Steps = 11002 },
		func(r *readv1.LookupRequest) { r.StepMs = 0 },
		func(r *readv1.LookupRequest) { r.StepMs = math.MaxInt64; r.StartMs = 1 },
		func(r *readv1.LookupRequest) { r.MaxAgeMs = proto.Int64(-1) },
		func(r *readv1.LookupRequest) { r.Count.Ge = math.Inf(1) },
		func(r *readv1.LookupRequest) { r.Count.Field = "cluster_id" },
	} {
		copyReq := proto.Clone(req).(*readv1.LookupRequest)
		bad(copyReq)
		check(t.Context(), copyReq, l, 10, ErrInvalidArgument)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	check(ctx, req, l, 10, context.Canceled)
	for _, limit := range []func(*QueryLimits){
		func(l *QueryLimits) { l.MaxMembers = 3 },
		func(l *QueryLimits) { l.MaxBytes = 100 },
		func(l *QueryLimits) { l.MaxBytes = 2000 },
		func(l *QueryLimits) { l.MaxObservations = 1 },
		func(l *QueryLimits) { l.MaxResults = 3 },
	} {
		limits := l
		limit(&limits)
		check(t.Context(), req, limits, 10, ErrQueryLimit)
	}
}
