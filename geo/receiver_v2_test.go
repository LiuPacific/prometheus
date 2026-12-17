// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bytes"
	"context"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo/geotest"
	"github.com/prometheus/prometheus/geo/writepb"
	v2 "github.com/prometheus/prometheus/geo/writepb/v2"
)

// Four observations in three independently declared schemas. In particular,
// the absence of temperature in the second scan does not remove that scan.
func v2Fixture() (ReceiverOptions, *v2.Request) {
	opts := DefaultReceiverOptions()
	opts.Metrics = map[string]MetricSchema{
		"weather_scan": {
			Geometry: "multipoint", DefaultCRS: "OGC:CRS84",
			ObservationAttributes: map[string]string{"source_note": "string"},
			PointAttributes:       map[string]string{"temperature": "float64"},
		},
		"fire_scan":    {Geometry: "multipoint", PointAttributes: map[string]string{"confidence": "float64", "temperature": "string"}},
		"car_location": {Geometry: "point", PointAttributes: map[string]string{"speed": "float64"}},
	}
	return opts, &v2.Request{Batches: []*v2.Batch{
		{
			Metric: "weather_scan", Geometry: v2.Geometry_MULTIPOINT, Count: 2, SeriesCount: 2,
			Labels: []*v2.Column{v2.Strings("id", []string{"A", "B"})}, Series: []uint32{0, 1},
			TimestampMs: proto.Int64(0), Offsets: []uint32{0, 3, 5},
			X: []float64{1, 1, 3, 4, 5}, Y: []float64{11, 11, 13, 14, 15},
			ObsAttrs:   []*v2.Column{v2.Strings("source_note", []string{""}).At(2, []uint32{0})},
			PointAttrs: []*v2.Column{v2.Numbers("temperature", []float64{25.3, 0}).At(5, []uint32{0, 2})},
		},
		{
			Metric: "fire_scan", Geometry: v2.Geometry_MULTIPOINT, Count: 1, SeriesCount: 1,
			Labels: []*v2.Column{v2.Strings("id", []string{"C"})}, Series: []uint32{0},
			TimestampsMs: []int64{0}, Offsets: []uint32{0, 1}, X: []float64{6}, Y: []float64{16},
			PointAttrs: []*v2.Column{v2.Numbers("confidence", []float64{0.9}), v2.Strings("temperature", []string{"high"})},
		},
		{
			Metric: "car_location", Geometry: v2.Geometry_POINT, Count: 1, SeriesCount: 1,
			Labels: []*v2.Column{v2.Strings("id", []string{"D"})}, Series: []uint32{0},
			TimestampMs: proto.Int64(0), X: []float64{7}, Y: []float64{17},
		},
	}}
}

func TestReceiverV2RetryAcrossRestart(t *testing.T) {
	for _, first := range []string{"memory", "wal"} {
		t.Run(first, func(t *testing.T) {
			cfg, data := v2Fixture()

			dir := t.TempDir()
			opt := DefaultStoreOptions()
			opt.Durability = first
			s, err := Open(dir, opt)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, s.Close()) })
			h, err := NewReceiver(s, cfg)
			require.NoError(t, err)
			srv := httptest.NewServer(h)
			t.Cleanup(srv.Close)
			send := func(payload proto.Message, code, count int) {
				t.Helper()
				encoded, err := proto.Marshal(payload)
				require.NoError(t, err)
				req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+"/api/geo/v1/write", bytes.NewReader(snappy.Encode(nil, encoded)))
				require.NoError(t, err)
				req.Header.Set("Content-Encoding", "snappy")
				req.Header.Set("Content-Type", "application/x-protobuf;proto="+string(payload.ProtoReflect().Descriptor().FullName()))
				req.Close = true // A retry must not depend on a previous connection.
				resp, err := srv.Client().Do(req)
				require.NoError(t, err)
				defer resp.Body.Close()
				body, err := io.ReadAll(resp.Body)
				require.NoError(t, err)
				require.Equal(t, code, resp.StatusCode, string(body))
				if code == 204 {
					require.NoError(t, writepb.CheckAcknowledgement(resp, count))
				} else {
					require.Empty(t, resp.Header.Get(AcknowledgedHeader))
				}
			}
			send(data, 204, 4)
			schema := cfg.Metrics["weather_scan"]
			schema.DefaultCRS = "new"
			cfg.Metrics["weather_scan"] = schema
			require.NoError(t, h.ApplyOptions(cfg))
			col := data.Batches[0].PointAttrs[0]
			col.Bitmap, col.Encoding, col.Positions = nil, v2.Encoding_POSITIONS, []uint32{0, 2}
			slices.Reverse(data.Batches[1].PointAttrs)
			send(data, 204, 4)
			send(data, 204, 4)
			require.Equal(t, uint64(4), s.Snapshot().lsn)

			changed := proto.CloneOf(data)
			changed.Batches[0].PointAttrs[0] = v2.Numbers("temperature", []float64{25.3, 0, 0}).At(5, []uint32{0, 1, 2})
			send(changed, 400, 0)
			changed = proto.CloneOf(data)
			changed.Batches[0].ObsAttrs = nil
			send(changed, 400, 0)
			require.Equal(t, uint64(4), s.Snapshot().lsn)

			check := func() {
				t.Helper()
				q := NewQuery(s.Snapshot(), h.QuerySchemas(), DefaultQueryLimits())
				age := int64(100)
				for _, test := range []struct {
					filter []Predicate
					want   map[string]float64
				}{
					{nil, map[string]float64{"A": 3, "B": 2}},
					{[]Predicate{{Op: "geo_attr_ge", Field: "temperature", Number: 0}}, map[string]float64{"A": 2, "B": 0}},
				} {
					values, err := q.ReadProjected(t.Context(), metricMatchers("weather_scan"), 0, &age, test.filter, nil, 2)
					require.NoError(t, err)
					got := map[string]float64{}
					for _, sample := range values {
						got[sample.Labels.Get("id")] = sample.Value
					}
					require.Equal(t, test.want, got)
					q.ReleaseSamples(values)
				}
				values, err := q.ReadProjected(t.Context(), metricMatchers("car_location"), 0, &age, nil, proto.String("speed"), 1)
				require.NoError(t, err)
				require.Empty(t, values)
				q.ReleaseSamples(values)
				g, err := q.ReadFiltered(t.Context(), metricMatchers("weather_scan"), 0, &age, nil)
				require.NoError(t, err)
				defer g.Release()
				require.Len(t, g.Observations, 2)
				for _, o := range g.Observations {
					require.Equal(t, "OGC:CRS84", o.CRS)
					if o.Labels.Get("id") == "A" {
						require.Contains(t, o.Attrs, "source_note")
						require.Empty(t, o.Attrs["source_note"].Text)
						require.Equal(t, 25.3, o.Points[0].Attrs["temperature"].Number)
						require.NotContains(t, o.Points[1].Attrs, "temperature")
						require.Contains(t, o.Points[2].Attrs, "temperature")
						require.Zero(t, o.Points[2].Attrs["temperature"].Number)
					} else {
						require.Empty(t, o.Attrs)
						for _, p := range o.Points {
							require.Empty(t, p.Attrs)
						}
					}
				}
			}
			check()
			next := proto.CloneOf(data.Batches[0])
			next.PointAttrs, next.ObsAttrs = nil, nil
			next.TimestampMs = proto.Int64(1)
			send(&v2.Request{Batches: []*v2.Batch{next}}, 204, 2)
			require.NoError(t, s.Close())
			reopened, err := Open(dir, opt)
			require.NoError(t, err)
			s = reopened
			h, err = NewReceiver(s, cfg)
			require.NoError(t, err)
			srv.Close()
			srv = httptest.NewServer(h)
			t.Cleanup(srv.Close)
			send(data, 204, 4)
			send(data, 204, 4)
			require.Equal(t, uint64(6), s.Snapshot().lsn)
			check()
			q := NewQuery(s.Snapshot(), h.QuerySchemas(), DefaultQueryLimits())
			values, err := q.ReadProjected(t.Context(), metricMatchers("weather_scan"), 1, proto.Int64(100),
				[]Predicate{{Op: "geo_attr_ge", Field: "temperature"}}, nil, 2)
			require.NoError(t, err)
			require.Len(t, values, 2)
			for _, sample := range values {
				require.Zero(t, sample.Value)
			}
			q.ReleaseSamples(values)
		})
	}
}

func postV2(t *testing.T, h *Receiver, payload *v2.Request, status int) *httptest.ResponseRecorder {
	t.Helper()
	raw, err := proto.Marshal(payload)
	require.NoError(t, err)
	req := httptest.NewRequest(http.MethodPost, "/api/geo/v1/write", bytes.NewReader(snappy.Encode(nil, raw)))
	req.Header.Set("Content-Type", v2.ContentType)
	req.Header.Set("Content-Encoding", "snappy")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	require.Equal(t, status, w.Code, w.Body.String())
	if status != 204 {
		require.Empty(t, w.Header().Get(AcknowledgedHeader))
	}
	// A background flush can return both wire buffers and reusable column
	// pages between two requests. Sample both payers under the ledger lock.
	b := h.budget
	b.mu.Lock()
	wire, columns, owned := b.wires.bytes, b.wires.columnBytes, b.accounts[decodeStage].owned
	b.mu.Unlock()
	require.Equal(t, wire+columns, owned)
	require.LessOrEqual(t, wire, h.limits.DecodeBytes/16)
	require.Zero(t, h.inflight)
	return w
}

func TestReceiverV2SparseScans(t *testing.T) {
	opts, req := v2Fixture()
	b := req.Batches[0]
	b.Count, b.Series, b.Offsets = 3, []uint32{0, 1, 1}, []uint32{0, 3, 3, 5}
	b.TimestampMs, b.TimestampsMs = nil, []int64{-1, 0, 1}
	b.Labels = append(b.Labels, v2.Strings("note", []string{""}).At(2, []uint32{1}))
	b.ObsAttrs = append(b.ObsAttrs, v2.Strings("crs", []string{"other"}).At(3, []uint32{2}))
	b.PointAttrs = []*v2.Column{v2.Numbers("temperature", []float64{math.Float64frombits(0x7ff8000000001234), math.Copysign(0, -1), 7}).At(5, []uint32{0, 3, 4})}
	p := req.Batches[2]
	p.X[0] = math.Copysign(0, -1)
	req.Batches = []*v2.Batch{p, b}
	var rows []Record
	h := testReceiver(receiverWriteFunc(func(_ context.Context, r []Record) error { rows = r; return nil }))
	require.NoError(t, h.ApplyOptions(opts))
	w := postV2(t, &h, req, 204)
	require.Equal(t, "4", w.Header().Get(AcknowledgedHeader))
	require.Len(t, rows, 4)
	require.False(t, math.Signbit(rows[0].native.point.x))
	require.JSONEq(t, `{"__name__":"weather_scan","id":"A"}`, rows[1].Series)
	require.JSONEq(t, `{"__name__":"weather_scan","id":"B","note":""}`, rows[2].Series)
	require.Equal(t, rows[2].Series, rows[3].Series)
	require.Equal(t, "other", rows[3].CRS)
	for i, want := range []int{3, 0, 2} {
		row := rows[i+1]

		require.Len(t, row.native.columns.x, want)
		require.Equal(t, int64(i-1), row.Time)
		require.Equal(t, want, row.native.memberCount())
	}
	require.Equal(t, []uint64{0x7ff8000000001234}, rows[1].native.columns.attrs[0].numbers)
	require.Empty(t, rows[2].native.columns.attrs)
	require.Equal(t, []uint64{0, math.Float64bits(7)}, rows[3].native.columns.attrs[0].numbers)
	require.Empty(t, rows[3].native.columns.attrs[0].positions)
	require.Empty(t, rows[3].native.columns.attrs[0].present)
}

func TestReceiverV2ValidationBeforeWrite(t *testing.T) {
	for _, tc := range []struct {
		name   string
		edit   func(*ReceiverOptions, *v2.Request)
		status int
	}{
		{"empty", func(_ *ReceiverOptions, req *v2.Request) { req.Batches = nil }, 400},
		{"empty batch", func(_ *ReceiverOptions, req *v2.Request) { req.Batches = append(req.Batches, &v2.Batch{}) }, 400},
		{"shape", func(_ *ReceiverOptions, req *v2.Request) { req.Batches[2].Geometry = v2.Geometry_MULTIPOINT }, 400},
		{"shape undeclared", func(_ *ReceiverOptions, req *v2.Request) { req.Batches[2].Metric = "unknown" }, 400},
		{"unused label", func(_ *ReceiverOptions, req *v2.Request) { req.Batches[0].Series[1] = 0 }, 400},
		{"series index", func(_ *ReceiverOptions, req *v2.Request) { req.Batches[0].Series[1] = 2 }, 400},
		{"huge dimensions", func(_ *ReceiverOptions, req *v2.Request) { req.Batches[0].Count = math.MaxUint32 }, 400},
		{"missing time", func(_ *ReceiverOptions, req *v2.Request) { req.Batches[2].TimestampMs = nil }, 400},
		{"both times", func(_ *ReceiverOptions, req *v2.Request) { req.Batches[2].TimestampsMs = []int64{0} }, 400},
		{"wrong x count", func(_ *ReceiverOptions, req *v2.Request) { req.Batches[2].X = nil }, 400},
		{"nonfinite", func(_ *ReceiverOptions, req *v2.Request) { req.Batches[2].Y[0] = math.Inf(1) }, 400},
		{"last member", func(_ *ReceiverOptions, req *v2.Request) { req.Batches[0].Offsets[2] = 4 }, 400},
		{"first member", func(_ *ReceiverOptions, req *v2.Request) { req.Batches[0].Offsets[0] = 1 }, 400},
		{"member offset", func(_ *ReceiverOptions, req *v2.Request) { req.Batches[0].Offsets[1] = math.MaxUint32 }, 400},
		{"label __name__", func(_ *ReceiverOptions, req *v2.Request) { req.Batches[0].Labels[0].Name = "__name__" }, 400},
		{"duplicate label", func(_ *ReceiverOptions, req *v2.Request) {
			req.Batches[0].Labels = append(req.Batches[0].Labels, req.Batches[0].Labels[0])
		}, 400},
		{"invalid UTF-8 boundary", func(_ *ReceiverOptions, req *v2.Request) { req.Batches[0].Labels[0].Text = []byte("ä") }, 400},
		{"duplicate column", func(_ *ReceiverOptions, req *v2.Request) { req.Batches[1].PointAttrs[1].Name = "confidence" }, 400},
		{"last column unknown", func(_ *ReceiverOptions, req *v2.Request) {
			req.Batches[2].PointAttrs = []*v2.Column{v2.Numbers("unknown", nil)}
		}, 400},
		{"wrong scope", func(_ *ReceiverOptions, req *v2.Request) {
			req.Batches[2].ObsAttrs = []*v2.Column{v2.Numbers("speed", nil)}
		}, 400},
		{"wrong type", func(_ *ReceiverOptions, req *v2.Request) {
			req.Batches[2].PointAttrs = []*v2.Column{v2.Strings("speed", nil)}
		}, 400},
		{"unknown encoding", func(_ *ReceiverOptions, req *v2.Request) { req.Batches[0].PointAttrs[0].Encoding = v2.Encoding(100) }, 400},
		{"count mismatch", func(_ *ReceiverOptions, req *v2.Request) { req.Batches[0].PointAttrs[0].Count = 3 }, 400},
		{"bitmap padding", func(_ *ReceiverOptions, req *v2.Request) { req.Batches[0].PointAttrs[0].Bitmap = []byte{129} }, 400},
		{"bitmap popcount", func(_ *ReceiverOptions, req *v2.Request) { req.Batches[0].PointAttrs[0].Bitmap = []byte{1} }, 400},
		{"duplicate index", func(_ *ReceiverOptions, req *v2.Request) { req.Batches[0].PointAttrs[0].At(5, []uint32{1, 1}) }, 400},
		{"out of range", func(_ *ReceiverOptions, req *v2.Request) { req.Batches[0].PointAttrs[0].At(5, []uint32{1, 5}) }, 400},
		{"descending", func(_ *ReceiverOptions, req *v2.Request) { req.Batches[0].PointAttrs[0].At(5, []uint32{2, 1}) }, 400},
		{"cross batch conflict", func(_ *ReceiverOptions, req *v2.Request) {
			b := proto.CloneOf(req.Batches[2])
			b.X[0]++
			req.Batches = append(req.Batches, b)
		}, 400},
		{"max observations", func(o *ReceiverOptions, _ *v2.Request) { o.MaxObservations = 3 }, 413},
		{"max members", func(o *ReceiverOptions, _ *v2.Request) { o.MaxMembers = 2 }, 413},
		{"max body", func(o *ReceiverOptions, _ *v2.Request) { o.MaxObservationBytes = 1 }, 413},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts, data := v2Fixture()
			tc.edit(&opts, data)
			h := testReceiver(receiverWriteFunc(func(context.Context, []Record) error {
				t.Fatal("write before full validation")
				return nil
			}))
			require.NoError(t, h.ApplyOptions(opts))
			postV2(t, &h, data, tc.status)
		})
	}
}

func TestReceiverV2WireBoundaries(t *testing.T) {
	opts, data := v2Fixture()
	h := testReceiver(receiverWriteFunc(func(context.Context, []Record) error { return nil }))
	require.NoError(t, h.ApplyOptions(opts))
	raw, err := proto.Marshal(data)
	require.NoError(t, err)
	v1 := []byte{0x32, 0x00}
	for _, tc := range []struct {
		name        string
		contentType string
		data        []byte
		want        int
	}{
		{"v2 labeled v1", "application/x-protobuf;proto=geoprometheus.write.v1.Request", raw, 415},
		{"v1 labeled v2", v2.ContentType, v1, 400},
		{"mixed envelope", v2.ContentType, append(slices.Clone(v1), raw...), 400},
		{"truncated", v2.ContentType, raw[:len(raw)-1], 400},
		{"unknown type", "application/x-protobuf;proto=geoprometheus.write.v3.Request", raw, 415},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/api/geo/v1/write", bytes.NewReader(snappy.Encode(nil, tc.data)))
			req.Header.Set("Content-Type", tc.contentType)
			req.Header.Set("Content-Encoding", "snappy")
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)
			require.Equal(t, tc.want, w.Code)
		})
	}
	data.Batches[2].ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 3, protowire.VarintType), 1<<32+1))
	postV2(t, &h, data, 400)
}

func FuzzReceiverV2(f *testing.F) {
	opts, req := v2Fixture()
	h := Receiver{}
	require.NoError(f, h.ApplyOptions(opts))
	raw, err := proto.Marshal(req)
	require.NoError(f, err)
	f.Add(raw)
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, raw []byte) {
		if len(raw) > 1<<20 {
			t.Skip()
		}
		remaining := 4 << 20
		rows, err := decodeV2Records(t.Context(), raw, h.opts, nil, func(n int) error {
			if n > remaining {
				return ErrBusy
			}
			remaining -= n
			return nil
		})
		if err != nil {
			return
		}
		require.NotEmpty(t, rows)
		page, err := encodeColumnRows(nil, rows)
		require.NoError(t, err)
		decoded, err := decodeColumnRows(page)
		require.NoError(t, err)
		for i := range rows {
			require.True(t, recordsEqual(rows[i], decoded[i]))
		}
	})
}

// The budget follows actual labels and references, not the Cartesian product of
// their two domains. Check both one series per row and one series for all rows.
func TestReceiverV2SeriesBudget(t *testing.T) {
	const n = 512
	cfg, _ := v2Fixture()

	b := &v2.Batch{
		Metric: "car_location", Geometry: v2.Geometry_POINT, Count: n, SeriesCount: 1,
		Series: make([]uint32, n), TimestampsMs: make([]int64, n),
		X: make([]float64, n), Y: make([]float64, n),
		Labels: []*v2.Column{v2.Strings("sensor", []string{strings.Repeat("x", 4096)})},
	}
	for i := range n {
		b.TimestampsMs[i] = int64(i)
	}
	data := &v2.Request{Batches: []*v2.Batch{b}}
	writes := 0
	h := testReceiver(receiverWriteFunc(func(_ context.Context, records []Record) error {
		writes++
		require.Len(t, records, n)
		return nil
	}))
	h.limits.DecodeBytes = 768 << 10
	h.budget = newLedger(h.limits)
	require.NoError(t, h.ApplyOptions(cfg))
	postV2(t, &h, data, 204)
	b.SeriesCount = n
	ids := make([]string, n)
	for i := range n {
		b.Series[i] = uint32(i)
		ids[i] = string(rune('a' + i))
	}
	b.Labels = []*v2.Column{v2.Strings("id", ids), v2.Strings("optional", []string{"rare"}).At(n, []uint32{n - 1})}
	postV2(t, &h, data, 204)
	// A long label name used only once fits. Repeating it in every canonical
	// key expands a small request far beyond the same decode budget.
	name := strings.Repeat("a", 8192)
	b.Labels[1].Name = name
	postV2(t, &h, data, 204)
	b.Labels[1] = v2.Strings(name, make([]string, n))
	postV2(t, &h, data, 413)
	b.SeriesCount = math.MaxUint32
	postV2(t, &h, data, 400)
	require.Equal(t, 3, writes)
}

func TestReceiverV2EquivalentObservationLimit(t *testing.T) {
	opts, data := v2Fixture()
	data.Batches = data.Batches[:1]
	var fixture Receiver
	require.NoError(t, fixture.ApplyOptions(opts))
	raw, err := proto.Marshal(data)
	require.NoError(t, err)
	rows, err := decodeV2Records(t.Context(), raw, fixture.opts, nil, nil)
	require.NoError(t, err)
	opts.MaxObservationBytes = 0
	for _, r := range rows {
		opts.MaxObservationBytes = max(opts.MaxObservationBytes, r.wireBodySize())
	}
	h := testReceiver(receiverWriteFunc(func(context.Context, []Record) error { return nil }))
	require.NoError(t, h.ApplyOptions(opts))
	postV2(t, &h, data, 204)
	opts.MaxObservationBytes--
	require.NoError(t, h.ApplyOptions(opts))
	postV2(t, &h, data, 413)
}

func TestReceiverV2SparsePointPages(t *testing.T) {
	const n = memoryPointPageRows + 3
	cfg, _ := v2Fixture()
	cfg.Metrics["car_location"] = MetricSchema{
		Geometry: "point", DefaultCRS: "LOCAL",
		ObservationAttributes: map[string]string{"note": "string"},
		PointAttributes:       map[string]string{"speed": "float64"},
	}
	b := &v2.Batch{
		Metric: "car_location", Geometry: v2.Geometry_POINT, Count: n, SeriesCount: 1,
		Labels: []*v2.Column{v2.Strings("id", []string{"A"})}, Series: make([]uint32, n),
		TimestampsMs: make([]int64, n), X: make([]float64, n), Y: make([]float64, n),
		ObsAttrs: []*v2.Column{
			v2.Strings("note", []string{"", "next page"}).At(n, []uint32{0, memoryPointPageRows + 1}),
			v2.Strings("crs", []string{"OTHER"}).At(n, []uint32{memoryPointPageRows}),
		},
		PointAttrs: []*v2.Column{v2.Numbers("speed", []float64{27, 0}).At(n, []uint32{memoryPointPageRows - 1, memoryPointPageRows})},
	}
	v1 := &geotest.Series{Labels: map[string]string{"__name__": b.Metric, "id": "A"}}
	for i := range n {
		b.TimestampsMs[i], b.X[i], b.Y[i] = int64(i), float64(i), -1
		point := &geotest.Point{X: &b.X[i], Y: &b.Y[i]}
		o := &geotest.Observation{TimestampMs: &b.TimestampsMs[i], Geometry: &geotest.PointGeometry{Point: point}}
		switch i {
		case 0:
			o.Attrs = map[string]*geotest.Attribute{"note": attributeText("")}
		case memoryPointPageRows - 1:
			point.Attrs = map[string]*geotest.Attribute{"speed": attributeNumber(27)}
		case memoryPointPageRows:
			o.Attrs = map[string]*geotest.Attribute{"crs": attributeText("OTHER")}
			point.Attrs = map[string]*geotest.Attribute{"speed": attributeNumber(0)}
		case memoryPointPageRows + 1:
			o.Attrs = map[string]*geotest.Attribute{"note": attributeText("next page")}
		}
		v1.Observations = append(v1.Observations, o)
	}

	dir := t.TempDir()
	opt := DefaultStoreOptions()
	s, err := Open(dir, opt)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	h, err := NewReceiver(s, cfg)
	require.NoError(t, err)
	data := &v2.Request{Batches: []*v2.Batch{b}}
	postV2(t, h, data, 204)
	for _, restart := range []bool{false, true} {
		if restart {
			require.NoError(t, s.Close())
			reopened, err := Open(dir, opt)
			require.NoError(t, err)
			s = reopened
			h, err = NewReceiver(s, cfg)
			require.NoError(t, err)
		}
		postStoreObservations(t, h, v1, 204)
		postV2(t, h, data, 204)
		require.Equal(t, uint64(n), s.Snapshot().lsn)
		q := NewQuery(s.Snapshot(), h.QuerySchemas(), DefaultQueryLimits())
		for _, i := range []int{0, memoryPointPageRows - 2, memoryPointPageRows - 1, memoryPointPageRows, memoryPointPageRows + 1, n - 1} {
			samples, err := q.ReadProjected(t.Context(), metricMatchers(b.Metric), int64(i), proto.Int64(1000), nil, proto.String("speed"), 1)
			require.NoError(t, err)
			v, present := v1.Observations[i].GetPoint().Attrs["speed"]
			if present {
				require.Len(t, samples, 1)
				require.Equal(t, v.GetNumber(), samples[0].Value)
			} else {
				require.Empty(t, samples)
			}
			q.ReleaseSamples(samples)
			g, err := q.ReadFiltered(t.Context(), metricMatchers(b.Metric), int64(i), proto.Int64(1000), nil)
			require.NoError(t, err)
			require.Len(t, g.Observations, 1)
			got := g.Observations[0]
			require.Equal(t, int64(i), got.Time)
			require.Equal(t, b.X[i], got.Points[0].X)
			want := v1.Observations[i].Attrs
			require.Len(t, got.Attrs, len(want))
			for key, value := range want {
				require.True(t, got.Attrs[key].IsText && value.GetText() == got.Attrs[key].Text)
			}
			if i == memoryPointPageRows {
				require.Equal(t, "OTHER", got.CRS)
			} else {
				require.Equal(t, "LOCAL", got.CRS)
			}
			g.Release()
		}
	}
}

// Keep both the 256 logical member positions and the coordinates fixed.
// The WAL total includes framing, checksum and the first series definition.
// The disk and projection figures cover one column page, excluding indexes.
func TestReceiverV2DensityAccounting(t *testing.T) {
	const length = 256
	for _, geometry := range []string{"point", "multipoint"} {
		t.Run(geometry, func(t *testing.T) {
			opts := DefaultReceiverOptions()
			schema := MetricSchema{Geometry: geometry, PointAttributes: map[string]string{"value": "float64"}}
			opts.Metrics = map[string]MetricSchema{"location": schema}
			store := &Store{opts: testOptions("wal")}
			h, err := NewReceiver(store, opts)
			require.NoError(t, err)
			b := &v2.Batch{
				Metric: "location", SeriesCount: 1, Labels: []*v2.Column{v2.Strings("id", []string{"A"})},
				X: make([]float64, length), Y: make([]float64, length),
			}
			for i := range length {
				b.X[i], b.Y[i] = float64(i)/10, -float64(i+1)/10
			}
			if geometry == "point" {
				b.Geometry, b.Count = v2.Geometry_POINT, length
				b.Series, b.TimestampsMs = make([]uint32, length), make([]int64, length)
				for i := range length {
					b.TimestampsMs[i] = int64(i)
				}
			} else {
				b.Geometry, b.Count = v2.Geometry_MULTIPOINT, 1
				b.Series, b.TimestampMs, b.Offsets = []uint32{0}, proto.Int64(0), []uint32{0, length}
			}
			for _, k := range []int{0, 1, 7, 8, 64, length} {
				b.PointAttrs = nil
				positions := make([]uint32, k)
				values := make([]float64, k)
				for i := range k {
					positions[i] = uint32(i * length / k)
					values[i] = float64(positions[i]) / 10
				}
				if k > 0 {
					b.PointAttrs = []*v2.Column{v2.Numbers("value", values).At(length, positions)}
				}
				raw, err := proto.Marshal(&v2.Request{Batches: []*v2.Batch{b}})
				require.NoError(t, err)
				wire := snappy.Encode(nil, raw)
				rows, err := decodeV2Records(t.Context(), raw, h.opts, nil, nil)
				require.NoError(t, err)
				require.NoError(t, packPointRows(rows, store.opts, nil))
				queue := 0
				for i := range rows {
					rows[i].SeriesID = 1
					queue += rows[i].size()
				}
				var fields []memoryAttributeColumn
				if geometry == "point" {
					page := rows[0].pointStorage()
					require.NotNil(t, page)
					require.Same(t, page, rows[length-1].pointStorage())
					fields = page.point
				} else {
					fields = rows[0].native.columns.attrs
				}
				posBytes := 0
				if k == 0 {
					require.Empty(t, fields)
				} else {
					require.Len(t, fields, 1)
					c := fields[0]
					require.Len(t, c.numbers, k)
					posBytes = 4*len(c.positions) + 8*len(c.present)
					if k == length {
						require.Zero(t, posBytes)
					} else {
						require.Equal(t, min(4*k, length/8), posBytes)
					}
					for i, p := range positions {
						j, ok := c.lookup(p)
						require.True(t, ok)
						require.Equal(t, i, j)
						require.Equal(t, values[i], math.Float64frombits(c.numbers[j]))
					}
				}
				// A complete frame may compress numeric columns. Check
				// the actual frame, the streamed representation and the disk
				// page independently against every original observation.
				wal, err := encodeColumnRows(nil, rows)
				require.NoError(t, err)
				var plan walPlan
				require.NoError(t, plan.add(1, rows))
				buf := newWALBuffer(plan.bytes, 0, 0, nil)
				require.NoError(t, buf.encode(nil, plan, 1, 0, 123, 1, 1, rows))
				frame, err := columnFrame(buf.data[:buf.used], segmentHeader{store: 123, number: 1, first: 1, writers: 1}, 0)
				require.NoError(t, err)
				payload := frame.payload[8+little.Uint64(frame.payload):]
				require.Positive(t, buf.saved)
				require.Len(t, payload, len(wal)-buf.saved)
				require.Equal(t, plan.bytes-buf.saved, buf.used)
				var streamed bytes.Buffer
				small := newWALBuffer(128, 0, 0, nil)
				require.NoError(t, small.encode(&streamed, plan, 1, 0, 123, 1, 1, rows))
				require.NoError(t, small.flush())
				uncompressed, err := columnFrame(streamed.Bytes(), segmentHeader{store: 123, number: 1, first: 1, writers: 1}, 0)
				require.NoError(t, err)
				require.Equal(t, wal, uncompressed.payload[8+little.Uint64(uncompressed.payload):])
				disk, err := encodeDiskColumns(nil, rows)
				require.NoError(t, err)
				for _, page := range [][]byte{wal, payload, disk} {
					back, err := decodeColumnRows(page)
					require.NoError(t, err)
					require.Len(t, back, len(rows))
					for i := range rows {
						require.True(t, recordsEqual(rows[i], back[i]), "row %d of K=%d", i, k)
					}
				}
				q := NewQuery(View{}, nil, DefaultQueryLimits())
				q.projection = &columnProjection{schema: schema, fields: map[string]bool{"value": true}}
				_, err = readColumnPage(disk, -1, q, false)
				require.NoError(t, err)
				require.Equal(t, k, q.columnStats.values)
				require.Equal(t, 8*k, q.columnStats.bytes)
				require.Equal(t, 2, q.columnStats.skipped)
				t.Logf("geometry=%s L=%d K=%d request_pb=%d snappy=%d queue=%d memory_field=%d position_bytes=%d real_value_bytes=%d wal_frame=%d wal_payload=%d disk_page=%d projected_values=%d projected_bytes=%d",
					geometry, length, k, len(raw), len(wire), queue, memoryAttributeBytes(fields), posBytes, 8*k, buf.used, len(payload), len(disk), q.columnStats.values, q.columnStats.bytes)
			}
		})
	}
}

func TestScanCoordinatesWireLayouts(t *testing.T) {
	opts, req := v2Fixture()
	var h Receiver
	require.NoError(t, h.ApplyOptions(opts))
	wanted := req.Batches[0]
	wanted.X[0] = math.Copysign(0, -1)
	wanted.Y[4] = math.Copysign(0, -1)
	wanted.Offsets[1] = 0 // An empty scan and a nonempty one share an envelope.
	standard, err := proto.Marshal(wanted)
	require.NoError(t, err)
	var msg v2.Batch
	require.NoError(t, proto.Unmarshal(standard, &msg))
	want := make([]Record, msg.Count)
	require.NoError(t, decodeV2Batch(&msg, want, h.opts, nil, nil, packedScan{}, nil))
	b := proto.Clone(wanted).(*v2.Batch)
	b.X, b.Y = nil, nil
	base, err := proto.Marshal(b)
	require.NoError(t, err)
	pack := func(field protowire.Number, v ...float64) []byte {
		var data []byte
		for _, n := range v {
			data = protowire.AppendFixed64(data, math.Float64bits(n))
		}
		return protowire.AppendBytes(protowire.AppendTag(nil, field, protowire.BytesType), data)
	}
	unpacked := func(field protowire.Number, v ...float64) []byte {
		var data []byte
		for _, n := range v {
			data = protowire.AppendFixed64(protowire.AppendTag(data, field, protowire.Fixed64Type), math.Float64bits(n))
		}
		return data
	}
	x, y := pack(10, wanted.X...), pack(11, wanted.Y...)
	for _, tc := range []struct {
		name   string
		raw    []byte
		packed bool
	}{
		{"suffix-attributes", standard, true},
		{"no-prefix", slices.Concat(x, y, base), true},
		{"no-suffix", slices.Concat(base, x, y), true},
		{"split", slices.Concat(base, pack(10, wanted.X[0]), pack(10, wanted.X[1:]...), y), false},
		{"reordered", slices.Concat(y, base, x), false},
		{"unpacked", slices.Concat(base, unpacked(10, wanted.X...), unpacked(11, wanted.Y...)), false},
		{"trailing-empty", slices.Concat(base, x, y, pack(11)), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var parsed v2.Batch
			xy, err := unmarshalV2Batch(tc.raw, &parsed)
			require.NoError(t, err)
			require.Equal(t, tc.packed, xy.x != nil)
			raw := protowire.AppendBytes(protowire.AppendTag(nil, 7, protowire.BytesType), tc.raw)
			baseline := slices.Clone(raw)
			got, err := decodeV2Records(t.Context(), raw, h.opts, nil, nil)
			require.NoError(t, err)
			require.Equal(t, baseline, raw)
			clear(raw)
			require.Len(t, got, len(want))
			for i := range got {
				require.True(t, recordsEqual(want[i], got[i]))
				m := got[i].native.columns
				require.Equal(t, len(m.x), cap(m.x))
				require.Equal(t, len(m.y), cap(m.y))
			}
			require.False(t, math.Signbit(got[1].native.columns.x[0]))
			require.False(t, math.Signbit(got[1].native.columns.y[4]))
		})
	}
	for _, v := range []float64{math.Inf(1), math.Inf(-1), math.NaN()} {
		bad := slices.Clone(wanted.X)
		bad[2] = v
		data := slices.Concat(base, pack(10, bad...), y)
		raw := protowire.AppendBytes(protowire.AppendTag(nil, 7, protowire.BytesType), data)
		_, err := decodeV2Records(t.Context(), raw, h.opts, nil, nil)
		require.ErrorContains(t, err, "finite")
	}
}

// Returned descriptors cannot hold onto the original schema or geometry.
// Keep a snapshot alive while the same arrays are used for other points.
func TestReceiverV2DescriptorReuse(t *testing.T) {
	const n = 50
	for _, mode := range []string{"memory", "wal"} {
		t.Run(mode, func(t *testing.T) {
			cfg, msg := v2Fixture()
			opt := testOptions(mode)
			s, err := Open(t.TempDir(), opt)
			require.NoError(t, err)
			defer func() { require.NoError(t, s.Close()) }()
			h, err := NewReceiver(s, cfg)
			require.NoError(t, err)
			msg.Batches = msg.Batches[2:]
			b := msg.Batches[0]
			b.Count, b.TimestampMs = n, nil
			b.Series = make([]uint32, n)
			b.TimestampsMs, b.X, b.Y = make([]int64, n), make([]float64, n), make([]float64, n)
			submit := func(start int) {
				for i := range n {
					b.TimestampsMs[i] = int64(start + i)
					b.X[i] = float64(start+i) / 10
				}
				postV2(t, h, msg, 204)
			}
			inspect := func() (*decodeArray[Record], *decodeArray[nativeObservation]) {
				l := s.budget
				l.mu.Lock()
				defer l.mu.Unlock()
				input, points := l.wires.input[n], l.wires.points[n]
				require.NotNil(t, input)
				require.NotNil(t, points)
				require.Nil(t, input.next)
				require.Nil(t, points.next)
				require.GreaterOrEqual(t, l.wires.bytes, input.bytes()+points.bytes())
				for i := range n {
					require.Equal(t, Record{}, input.rows[i])
					require.Equal(t, nativeObservation{}, points.rows[i])
				}
				return input, points
			}
			submit(0)
			snapshot := s.Snapshot()
			a, c := inspect()
			submit(n)
			submit(n)
			aa, cc := inspect()
			require.Same(t, a, aa)
			require.Same(t, c, cc)
			b.X[2]++
			postV2(t, h, msg, 400)
			require.NoError(t, s.Drain(t.Context()))
			for i, v := range []View{snapshot, s.Snapshot()} {
				rows, err := v.Range(t.Context(), `{"__name__":"car_location","id":"D"}`, 0, 2*n)
				require.NoError(t, err)
				require.Len(t, rows, (i+1)*n)
				for j, r := range rows {
					require.EqualValues(t, j, r.Time)
					require.Equal(t, float64(j)/10, r.native.memberAt(0, nil).x)
				}
			}
			l := s.budget
			l.mu.Lock()
			defer l.mu.Unlock()
			l.dropScratch()
			require.Zero(t, l.accounts[decodeStage].used())
			require.Zero(t, l.wires.bytes)
			require.Nil(t, l.wires.input[n])
			require.Nil(t, l.wires.points[n])
		})
	}
}

// Packed and split fields, including mixed schemas, must produce the
// same owned columns as a complete generated-message decode.
func TestPackedMemberNumbers(t *testing.T) {
	cfg, req := v2Fixture()
	schema := cfg.Metrics["weather_scan"]
	schema.PointAttributes["weight"] = "float64"
	schema.PointAttributes["code"] = "string"
	var h Receiver
	require.NoError(t, h.ApplyOptions(cfg))
	const n = 193
	b := req.Batches[0]
	b.X, b.Y = make([]float64, n), make([]float64, n)
	b.Count, b.Offsets, b.Series = 3, []uint32{0, 91, 91, n}, []uint32{1, 0, 1}
	b.TimestampMs, b.TimestampsMs = nil, []int64{2, 1, 0}
	b.ObsAttrs = nil
	xs := make([]float64, n)
	pos := make([]uint32, 96)
	for i := range xs {
		xs[i] = float64(i+1) / 10
		b.X[i], b.Y[i] = float64(i%90), float64(-i%60)
	}
	for i := range pos {
		pos[i] = uint32(2*i + 1)
	}
	xs[0] = math.Copysign(0, -1)
	xs[65] = math.Float64frombits(0x7ff8000000001234)
	xs[n-1] = math.Inf(-1)
	b.PointAttrs = []*v2.Column{
		v2.Numbers("weight", xs[:len(pos)]).At(n, pos),
		v2.Strings("code", []string{"A", ""}).At(n, []uint32{2, 91}),
	}
	prefix, err := proto.Marshal(b)
	require.NoError(t, err)
	meta := v2.Numbers("temperature", xs)
	meta.Numbers = nil
	header, err := proto.Marshal(meta)
	require.NoError(t, err)
	bytesField := func(id protowire.Number, b []byte) []byte {
		return protowire.AppendBytes(protowire.AppendTag(nil, id, protowire.BytesType), b)
	}
	doubles := func(v []float64) []byte {
		var data []byte
		for _, x := range v {
			data = protowire.AppendFixed64(data, math.Float64bits(x))
		}
		return bytesField(7, data)
	}
	single := protowire.AppendFixed64(protowire.AppendTag(nil, 7, protowire.Fixed64Type), math.Float64bits(xs[n-1]))
	for _, tc := range []struct {
		name     string
		column   []byte
		borrowed int
	}{
		{"packed", slices.Concat(header, doubles(xs)), 2},
		{"numbers-first", slices.Concat(doubles(xs), header), 2},
		{"split-packed", slices.Concat(header, doubles(xs[:100]), doubles(xs[100:])), 1},
		{"mixed", slices.Concat(header, doubles(xs[:n-1]), single), 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := slices.Concat(prefix, bytesField(13, tc.column))
			var parsed, full v2.Batch
			packed, err := unmarshalV2Batch(raw, &parsed)
			require.NoError(t, err)
			require.Len(t, packed.numbers, tc.borrowed)
			require.NoError(t, proto.Unmarshal(raw, &full))
			expected := make([]Record, 3)
			require.NoError(t, decodeV2Batch(&full, expected, h.opts, nil, nil, packedScan{}, nil))
			wire := bytesField(7, raw)
			rows, err := decodeV2Records(t.Context(), wire, h.opts, nil, nil)
			require.NoError(t, err)
			clear(wire)
			require.Len(t, rows, 3)
			for i := range rows {
				require.True(t, recordsEqual(expected[i], rows[i]), "scan %d", i)
				require.Equal(t, expected[i].wireBodySize(), rows[i].wireBodySize())
			}
			require.True(t, math.IsNaN(math.Float64frombits(rows[0].native.columns.attrs[1].numbers[65])))
			require.Zero(t, rows[0].native.columns.attrs[1].numbers[0])
			require.Zero(t, rows[1].native.memberCount())
		})
	}
	for _, bad := range [][]byte{
		slices.Concat(header, doubles(xs[:n-1])),
		slices.Concat(header, bytesField(7, make([]byte, 513))),
		slices.Concat(header, doubles(xs), doubles(xs)),
		slices.Concat(header, doubles(xs), protowire.AppendVarint(protowire.AppendTag(nil, 2, protowire.VarintType), uint64(v2.Kind_STRING))),
	} {
		_, err := decodeV2Records(t.Context(), bytesField(7, slices.Concat(prefix, bytesField(13, bad))), h.opts, nil, nil)
		require.Error(t, err)
	}
}

func TestReceiverDecodeSlotAtFullQueue(t *testing.T) {
	for _, mode := range []string{"memory", "wal"} {
		t.Run(mode, func(t *testing.T) {
			o := testOptions(mode)
			o.DecodeWait = 5 * time.Second
			o.DecodeWaiters = 1
			o.WriteQueueBytes = 64 << 10
			s, err := Open(t.TempDir(), o)
			require.NoError(t, err)
			defer s.Close()
			cfg, req := v2Fixture()
			cfg.DecodeConcurrency = 1
			h, err := NewReceiver(s, cfg)
			require.NoError(t, err)
			// Withhold exactly Q, leaving D, T and the single decode slot
			// free. Both complete, validated requests must reach the FIFO.
			require.True(t, s.budget.take(queueStage, o.WriteQueueBytes))
			resume := sync.OnceFunc(func() {
				require.True(t, s.budget.take(queueStage, -o.WriteQueueBytes))
				s.mu.Lock()
				s.wakeAdmission()
				s.mu.Unlock()
			})
			defer resume()
			send := func(ctx context.Context, batch *v2.Batch) <-chan *httptest.ResponseRecorder {
				raw, err := proto.Marshal(&v2.Request{Batches: []*v2.Batch{batch}})
				require.NoError(t, err)
				r := httptest.NewRequestWithContext(ctx, http.MethodPost, "/api/geo/v1/write", bytes.NewReader(snappy.Encode(nil, raw)))
				r.Header.Set("Content-Type", v2.ContentType)
				r.Header.Set("Content-Encoding", "snappy")
				ch := make(chan *httptest.ResponseRecorder, 1)
				go func() {
					w := httptest.NewRecorder()
					h.ServeHTTP(w, r)
					ch <- w
				}()
				return ch
			}
			waiters := func() int {
				s.mu.Lock()
				defer s.mu.Unlock()
				n := 0
				for b := s.firstWait; b != nil; b = b.nextWait {
					n++
				}
				return n
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			first := send(ctx, req.Batches[0])
			require.Eventually(t, func() bool { return waiters() == 1 }, time.Second, time.Millisecond)
			second := send(t.Context(), req.Batches[2])
			require.Eventually(t, func() bool { return waiters() == 2 }, time.Second, time.Millisecond)
			h.mu.Lock()
			inflight, decoders := h.inflight, h.waiters
			h.mu.Unlock()
			require.Zero(t, inflight)
			require.Zero(t, decoders)
			require.Positive(t, s.budget.snapshot()[decodeStage].owned)
			cancel()
			rejected := <-first
			require.Empty(t, rejected.Header().Get(AcknowledgedHeader))
			require.Equal(t, http.StatusInternalServerError, rejected.Code)
			require.Equal(t, 1, waiters())
			resume()
			reply := <-second
			require.Equal(t, http.StatusNoContent, reply.Code)
			require.Equal(t, "1", reply.Header().Get(AcknowledgedHeader))
			require.Equal(t, uint64(1), s.Snapshot().lsn)
			require.Zero(t, waiters())
			require.Equal(t, h.budget.wires.bytes, h.budget.snapshot()[decodeStage].owned)
		})
	}
}
