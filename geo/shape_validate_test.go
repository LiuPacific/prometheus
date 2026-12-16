// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo/geotest"
	v2 "github.com/prometheus/prometheus/geo/writepb/v2"
)

// pathBatch constructs one observation. For a multi-area the initial
// grouping is one polygon per ring. Tests override this to add holes.
func pathBatch(kind byte, paths ...[]xy) *v2.Batch {
	b := &v2.Batch{
		Metric: geometryConfigs[kind], Geometry: v2.Geometry(kind), Count: 1,
		SeriesCount: 1, Series: []uint32{0}, Labels: []*v2.Column{v2.Strings("id", []string{"F1"})},
		TimestampMs: proto.Int64(1000), VertexOffsets: []uint32{0},
	}
	for _, path := range paths {
		for _, p := range path {
			b.X = append(b.X, p.x)
			b.Y = append(b.Y, p.y)
		}
		b.VertexOffsets = append(b.VertexOffsets, uint32(len(b.X)))
	}
	switch kind {
	case polygonBody:
		b.PolygonOffsets, b.RingOffsets = []uint32{0, 1}, []uint32{0, uint32(len(paths))}
	case multiPolygonBody:
		b.PolygonOffsets = []uint32{0, uint32(len(paths))}
		for i := range len(paths) + 1 {
			b.RingOffsets = append(b.RingOffsets, uint32(i))
		}
	case multiLineBody:
		b.LineOffsets = []uint32{0, uint32(len(paths))}
	}
	return b
}

func rectanglePath(x, y, w, h float64) []xy {
	return []xy{{x, y}, {x + w, y}, {x + w, y + h}, {x, y + h}, {x, y}}
}

func TestShapeValidation(t *testing.T) {
	cfg, in := shapeFixture()
	s, err := Open(t.TempDir(), parallelOptions("memory"))
	require.NoError(t, err)
	defer func() { require.NoError(t, s.Close()) }()
	h, err := NewReceiver(s, cfg)
	require.NoError(t, err)
	line := []xy{{0, 0}, {1, 1}}
	shell := rectanglePath(0, 0, 10, 10)
	hole := rectanglePath(1, 1, 4, 4)
	island := rectanglePath(2, 2, 1, 1)
	bow := []xy{{0, 0}, {2, 2}, {2, 0}, {0, 2}, {0, 0}}
	zero := []xy{{0, 0}, {0, 0}, {2, 2}}
	for _, tc := range []struct {
		name   string
		b      *v2.Batch
		reason string
	}{
		{"one vertex", pathBatch(lineBody, line[:1]), "vertex_offsets"},
		{"zero edge", pathBatch(lineBody, zero), "zero length"},
		{"empty subline", pathBatch(multiLineBody, line, nil), "vertex_offsets"},
		{"empty single", pathBatch(lineBody), "one line"},
		{"two single", pathBatch(lineBody, line, line), "one line"},
		{"nonfinite line", pathBatch(lineBody, []xy{{math.Inf(1), 0}, {0, 1}}), "finite"},
		{"nonfinite ring", pathBatch(polygonBody, rectanglePath(math.NaN(), 0, 1, 1)), "finite"},
		{"empty polygon", pathBatch(polygonBody), "ring_offsets"},
		{"short polygon", pathBatch(polygonBody, shell[:3]), "vertex_offsets"},
		{"open polygon", pathBatch(polygonBody, shell[:4]), "not closed"},
		{"self crossing", pathBatch(polygonBody, bow), "intersects"},
		{"self touching", pathBatch(polygonBody, []xy{{0, 0}, {4, 0}, {4, 4}, {2, 0}, {0, 4}, {0, 0}}), "intersects"},
		{"zero area", pathBatch(polygonBody, []xy{{0, 0}, {2, 0}, {1, 0}, {0, 0}}), "folds back"},
		{"zero edge ring", pathBatch(polygonBody, append([]xy{{0, 0}}, shell...)), "zero length"},
		{"fold at closure", pathBatch(polygonBody, []xy{{0, 0}, {4, 0}, {4, 2}, {1, 0}, {0, 0}}), "folds back"},
		{"outside hole", pathBatch(polygonBody, hole, shell), "nested inside hole"},
		{"disjoint hole", pathBatch(polygonBody, hole, rectanglePath(6, 6, 2, 2)), "outside exterior"},
		{"hole touches shell", pathBatch(polygonBody, shell, rectanglePath(0, 1, 2, 2)), "intersects"},
		{"nested holes", pathBatch(polygonBody, shell, hole, island), "nested inside hole"},
		{"holes touch", pathBatch(polygonBody, shell, hole, rectanglePath(5, 5, 1, 1)), "intersects"},
		{"holes overlap", pathBatch(polygonBody, shell, hole, rectanglePath(4, 4, 2, 2)), "intersects"},
		{"outer overlap", pathBatch(multiPolygonBody, shell, rectanglePath(-1, -1, 3, 3)), "intersects"},
		{"outer vertex contact", pathBatch(multiPolygonBody, shell, rectanglePath(10, 10, 1, 1)), "intersects"},
		{"contained", pathBatch(multiPolygonBody, shell, hole), "overlaps"},
		{"contained reverse", pathBatch(multiPolygonBody, hole, shell), "overlaps"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// A valid batch before an invalid one must not be partially published.
			w := postV2(t, h, &v2.Request{Batches: []*v2.Batch{in.Batches[0], tc.b}}, 400)
			require.Contains(t, w.Body.String(), tc.reason)
			require.Contains(t, w.Body.String(), "batch 1")
			require.Zero(t, s.Snapshot().lsn)
		})
	}
	separate := pathBatch(multiPolygonBody, shell, hole, island)
	separate.PolygonOffsets, separate.RingOffsets = []uint32{0, 2}, []uint32{0, 2, 3}
	for i, b := range []*v2.Batch{
		pathBatch(lineBody, line), pathBatch(lineBody, bow),
		pathBatch(lineBody, []xy{{0, 0}, {1, 1}, {0, 0}}), pathBatch(multiLineBody, line, []xy{{1, 1}, {0, 0}}),
		pathBatch(multiLineBody), pathBatch(multiPolygonBody), separate,
		pathBatch(polygonBody, []xy{{0, 0}, {1, 0}, {3, 0}, {2, 4}, {0, 0}}),
	} {
		b.TimestampMs = proto.Int64(int64(i))
		sendShape(t, h, &v2.Request{Batches: []*v2.Batch{b}}, 204)
	}
	require.Equal(t, uint64(8), s.Snapshot().lsn)
}

func TestShapeWireAndWorkLimits(t *testing.T) {
	cfg, in := shapeFixture()
	s, err := Open(t.TempDir(), parallelOptions("memory"))
	require.NoError(t, err)
	defer func() { require.NoError(t, s.Close()) }()
	h, err := NewReceiver(s, cfg)
	require.NoError(t, err)
	one := func(b *v2.Batch) *v2.Request { return &v2.Request{Batches: []*v2.Batch{b}} }
	for _, tc := range []struct {
		name   string
		kind   byte
		change func(*v2.Batch)
	}{
		{"bad enum", lineBody, func(b *v2.Batch) { b.Geometry = 258 }},
		{"wrong typed cached key", lineBody, func(b *v2.Batch) { b.Metric = "polygon" }},
		{"overflow", multiLineBody, func(b *v2.Batch) { b.VertexOffsets[2] = math.MaxUint32 }},
		{"missing offsets", polygonBody, func(b *v2.Batch) { b.VertexOffsets = nil }},
		{"invalid end", polygonBody, func(b *v2.Batch) { b.VertexOffsets[2]-- }},
		{"first offset", polygonBody, func(b *v2.Batch) { b.PolygonOffsets[0] = 1 }},
		{"missing ring", polygonBody, func(b *v2.Batch) { b.RingOffsets = nil }},
		{"polygon count", multiPolygonBody, func(b *v2.Batch) { b.PolygonOffsets[2] = 4 }},
		{"ring order", multiPolygonBody, func(b *v2.Batch) { b.RingOffsets[1] = 4 }},
		{"line order", multiLineBody, func(b *v2.Batch) { b.LineOffsets[1] = 4 }},
		{"xy mismatch", lineBody, func(b *v2.Batch) { b.Y = nil }},
		{"scan offsets", multiLineBody, func(b *v2.Batch) { b.Offsets = []uint32{0} }},
		{"line with rings", multiLineBody, func(b *v2.Batch) { b.RingOffsets = []uint32{0} }},
		{"polygon with lines", polygonBody, func(b *v2.Batch) { b.LineOffsets = []uint32{0} }},
		{"point with polygon", pointBody, func(b *v2.Batch) { b.PolygonOffsets = []uint32{0} }},
		{"scan with line", scanBody, func(b *v2.Batch) { b.LineOffsets = []uint32{0} }},
		{"member attr", polygonBody, func(b *v2.Batch) { b.PointAttrs = in.Batches[0].PointAttrs }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := proto.CloneOf(in.Batches[tc.kind-1])
			tc.change(b)
			postV2(t, h, one(b), 400)
			require.Zero(t, s.Snapshot().lsn)
		})
	}
	for _, tc := range []struct {
		option string
		edit   func(*ReceiverOptions)
	}{
		{"max_members", func(o *ReceiverOptions) { o.MaxMembers = 9 }},
		{"max_area_checks", func(o *ReceiverOptions) { o.MaxAreaChecks = 5 }},
		{"max_observation_bytes", func(o *ReceiverOptions) { o.MaxObservationBytes = 180 }},
		{"max_observations", func(o *ReceiverOptions) { o.MaxObservations = 1 }},
	} {
		limited := cfg
		tc.edit(&limited)
		require.NoError(t, h.ApplyOptions(limited))
		w := postV2(t, h, &v2.Request{Batches: []*v2.Batch{in.Batches[0], in.Batches[2]}}, 413)
		require.Contains(t, w.Body.String(), tc.option)
		require.Zero(t, s.Snapshot().lsn)
	}
	limited := cfg
	limited.MaxAreaChecks = 1
	require.NoError(t, h.ApplyOptions(limited))
	sendShape(t, h, one(in.Batches[4]), 204)
	require.NoError(t, h.ApplyOptions(cfg))
	raw, err := proto.Marshal(in)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = decodeV2Records(ctx, raw, h.opts, nil, nil)
	require.ErrorIs(t, err, context.Canceled)
	_, err = decodeV2Records(t.Context(), raw, h.opts, nil, func(int) error { return ErrBusy })
	require.ErrorIs(t, err, ErrBusy)
	sendShape(t, h, in, 204)
	require.Equal(t, uint64(10), s.Snapshot().lsn)
}

func TestShapeDecodeBackpressure(t *testing.T) {
	cfg, in := shapeFixture()
	cfg.DecodeConcurrency = 1
	opts := parallelOptions("wal")
	opts.DecodeWait = 5 * time.Millisecond
	s, err := Open(t.TempDir(), opts)
	require.NoError(t, err)
	defer func() { require.NoError(t, s.Close()) }()
	h, err := NewReceiver(s, cfg)
	require.NoError(t, err)
	ctx := t.Context()
	blocked, release := io.Pipe()
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/", blocked)
	req.Header.Set("Content-Type", v2.ContentType)
	req.Header.Set("Content-Encoding", "snappy")
	done := make(chan struct{})
	go func() {
		h.ServeHTTP(httptest.NewRecorder(), req)
		close(done)
	}()
	t.Cleanup(func() { _ = release.Close(); <-done })
	require.Eventually(t, func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		return h.inflight == 1
	}, time.Second, time.Millisecond)
	raw, err := proto.Marshal(in)
	require.NoError(t, err)
	second, err := geotest.HTTPRequest(raw)
	require.NoError(t, err)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, second)
	require.Equal(t, http.StatusTooManyRequests, w.Code)
	require.Empty(t, w.Header().Get(AcknowledgedHeader))
	require.Zero(t, s.Snapshot().lsn)
	require.NoError(t, release.Close())
	<-done
	sendShape(t, h, in, 204)
	require.Equal(t, uint64(10), s.Snapshot().lsn)
}

func TestShapePackedAxes(t *testing.T) {
	opts, _ := shapeFixture()
	b := pathBatch(polygonBody, longRing(4096))
	b.X[0] = math.Copysign(0, -1)
	raw, err := proto.Marshal(b)
	require.NoError(t, err)
	pair, head, tail, err := splitPackedAxes(raw, b.Geometry)
	require.NoError(t, err)
	require.Len(t, pair.x, len(b.X)*8)
	packed := func(num protowire.Number, data []byte) []byte {
		return protowire.AppendBytes(protowire.AppendTag(nil, num, protowire.BytesType), data)
	}
	fixed := protowire.AppendFixed64(protowire.AppendTag(nil, 10, protowire.Fixed64Type), math.Float64bits(b.X[0]))
	x, y := packed(10, pair.x), packed(11, pair.y)
	var fast int
	for i, wire := range [][]byte{
		raw,
		slices.Concat(head, y, x, tail),
		slices.Concat(head, fixed, packed(10, pair.x[8:]), y, tail),
		slices.Concat(head, x, packed(11, pair.y[:16]), packed(11, pair.y[16:]), tail),
		slices.Concat(head, x, tail, y),
	} {
		size := 0
		request := packed(7, wire)
		_, err = preflightV2(request, &opts, func(n int) error { size += n; return nil })
		require.NoError(t, err)
		if i == 0 {
			fast = size
		} else {
			require.GreaterOrEqual(t, size, fast+3*(len(pair.x)+len(pair.y)))
		}
		rows, err := decodeV2Records(t.Context(), request, &opts, nil, nil)
		require.NoError(t, err)
		clear(request)
		got := rows[0].native.columns
		require.Equal(t, b.X, got.x)
		require.False(t, math.Signbit(got.x[0]))
		require.Equal(t, b.Y, got.y)
	}
}

func TestShapeSplitOffsets(t *testing.T) {
	cfg, in := shapeFixture()
	h := new(Receiver)
	require.NoError(t, h.ApplyOptions(cfg))
	packed := func(n protowire.Number, b []byte) []byte {
		return protowire.AppendBytes(protowire.AppendTag(nil, n, protowire.BytesType), b)
	}
	b := in.Batches[3]
	b.VertexOffsets = nil
	meta, err := proto.Marshal(b)
	require.NoError(t, err)
	u := protowire.AppendFixed32(protowire.AppendTag(nil, 16, protowire.Fixed32Type), 0)
	wire := slices.Concat(u, packed(16, []byte{5, 0, 0, 0}), meta, packed(16, appendOffsets(nil, []uint32{0, 10, 15, 20, 25})[4:]))
	rows, err := decodeV2Records(t.Context(), packed(7, wire), h.opts, nil, nil)
	require.NoError(t, err)
	require.Len(t, rows, 3)
	require.Equal(t, 15, rows[1].native.memberCount())
	for _, bad := range [][]byte{
		packed(17, nil), packed(9, nil), packed(16, []byte{1}), packed(16, []byte{0, 0, 0, 0}),
		protowire.AppendVarint(protowire.AppendTag(nil, 14, protowire.VarintType), 1),
	} {
		_, err = decodeV2Records(t.Context(), packed(7, slices.Concat(wire, bad)), h.opts, nil, nil)
		require.Error(t, err)
	}
}
