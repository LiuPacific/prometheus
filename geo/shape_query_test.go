// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo/geotest"
	v2 "github.com/prometheus/prometheus/geo/writepb/v2"
)

func TestShapeArchiveSnapshots(t *testing.T) {
	cfg, in := shapeFixture()
	opts := parallelOptions("wal")
	opts.QueryCacheBytes, opts.SeriesPages = 24<<20, true
	s, err := Open(t.TempDir(), opts)
	require.NoError(t, err)
	defer func() { require.NoError(t, s.Close()) }()
	h, err := NewReceiver(s, cfg)
	require.NoError(t, err)
	packet := &v2.Request{Batches: in.Batches[2:]}
	extra := pathBatch(polygonBody, longRing(4096))
	extra.TimestampMs = proto.Int64(5000)
	packet.Batches = append(packet.Batches, extra)
	sendShape(t, h, packet, 204)
	require.NoError(t, s.Drain(t.Context()))
	before := s.Snapshot()
	gotJSON := func(v View, metric string, at int64) string {
		q := h.NewQuery(v, DefaultQueryLimits())
		r, err := q.LookupJSON(t.Context(), metricMatchers(metric), at, proto.Int64(10000), nil)
		require.NoError(t, err)
		var buf bytes.Buffer
		_, err = r.WriteTo(&buf)
		require.NoError(t, err)
		r.Release()
		require.Equal(t, DefaultQueryLimits().MaxBytes, q.memoryLeft)
		return buf.String()
	}
	want := gotJSON(before, "multilinestring", 2500)
	awaitSeriesPages(t, s, 9)
	hits := testutil.ToFloat64(s.metrics.seriesHits)
	require.Equal(t, want, gotJSON(before, "multilinestring", 2500))
	require.Contains(t, gotJSON(before, "multilinestring", 3000), `"coordinates":[]`)
	require.Contains(t, gotJSON(before, "multipolygon", 2000), `[[12,0],[15,0]`)
	require.Contains(t, gotJSON(before, "multipolygon", 3000), `"coordinates":[]`)
	require.Contains(t, gotJSON(before, "polygon", 5000), `[4092,0],[4092,2]`)
	require.Equal(t, hits+5, testutil.ToFloat64(s.metrics.seriesHits))
	// A row with attributes has a locator only. Its empty string must
	// survive the fallback to the actual persisted record.
	require.Contains(t, gotJSON(before, "polygon", 1000), `"quality":""`)
	require.Equal(t, hits+5, testutil.ToFloat64(s.metrics.seriesHits))
	late := pathBatch(multiLineBody, []xy{{0, 0}, {1, 0}, {1, 2}})
	late.TimestampMs = proto.Int64(2400)
	sendShape(t, h, &v2.Request{Batches: []*v2.Batch{late}}, 204)
	after := s.Snapshot()
	require.Equal(t, want, gotJSON(before, "multilinestring", 2500))
	newer := gotJSON(after, "multilinestring", 2500)
	require.Contains(t, newer, `"observation_ms":2400`)
	require.Contains(t, newer, `[[[0,0],[1,0],[1,2]]]`)
	require.NoError(t, s.Drain(t.Context()))
	s.filesMu.RLock()
	result := s.buildSeriesPages(s.budget.recent.cache)
	s.filesMu.RUnlock()
	require.Equal(t, "complete", result)
	require.Equal(t, want, gotJSON(before, "multilinestring", 2500))
	require.Equal(t, newer, gotJSON(after, "multilinestring", 2500))
	q := h.NewQuery(after, DefaultQueryLimits())
	sel, err := q.PrepareSelection(t.Context(), metricMatchers("polygon"), 5000, proto.Int64(0), nil)
	require.NoError(t, err)
	samples, err := sel.ShapeValues("geo_area", nil, 1)
	require.NoError(t, err)
	require.Len(t, samples, 1)
	require.Equal(t, 8184., samples[0].Value)
	q.ReleaseSamples(samples)
	require.Equal(t, DefaultQueryLimits().MaxBytes, q.memoryLeft)
}

// A missing key in a partial archive cannot prove the previous row is
// current. Exercise both sides of the block size and membership cutoffs,
// including nondecimal coordinates, reusing the same reader throughout.
func TestShapePartialArchive(t *testing.T) {
	s, h := seriesPageFixture(t, "wal")
	cfg, _ := shapeFixture()
	require.NoError(t, h.ApplyOptions(cfg))
	packet := &v2.Request{}
	input := [][][]xy{
		{horizontalPath(2048)},                 // Exact deltas.
		{horizontalPath(seriesValueWords + 1)}, // Not indexed.
		{horizontalPath(5000)},                 // Locator only when neither axis packs.
		{horizontalPath(1024)},                 // Raw axes that fit together.
		make([][]xy, 64),                       // Offset table exceeds the small scratch buffer.
		{},                                     // The latest observation is explicitly empty.
	}
	for i := 2; i <= 3; i++ {
		for j := range input[i][0] {
			input[i][0][j] = xy{math.Nextafter(float64(j), math.Inf(1)), math.Pi * float64(j+1)}
		}
	}
	for j := range input[4] {
		input[4][j] = []xy{{float64(j), 1.5}, {float64(j), -1.5}}
	}
	for i, row := range input {
		b := pathBatch(multiLineBody, row...)
		b.TimestampMs = proto.Int64(int64(i+1) * 1000)
		packet.Batches = append(packet.Batches, b)
	}
	sendShape(t, h, packet, 204)
	require.NoError(t, s.Drain(t.Context()))
	s.filesMu.RLock()
	result := s.buildSeriesPages(s.budget.recent.cache)
	s.filesMu.RUnlock()
	require.Equal(t, "partial", result)
	view := s.Snapshot()
	var buf LookupBuffer
	for _, tc := range []struct {
		at  int64
		hit bool
	}{{1000, true}, {2500, false}, {3000, false}, {4000, true}, {5000, true}, {6500, true}, {4000, true}} {
		q := h.NewQuery(view, DefaultQueryLimits())
		hits := testutil.ToFloat64(s.metrics.seriesHits)
		out, err := q.LookupJSON(t.Context(), metricMatchers("multilinestring"), tc.at, proto.Int64(1000), &buf)
		require.NoError(t, err)
		var raw bytes.Buffer
		_, err = out.WriteTo(&raw)
		require.NoError(t, err)
		require.Equal(t, out.Len(), raw.Len())
		out.Release()
		require.Equal(t, DefaultQueryLimits().MaxBytes, q.memoryLeft)
		require.Equal(t, tc.hit, testutil.ToFloat64(s.metrics.seriesHits) > hits, "at %d", tc.at)
		var body struct {
			Data struct {
				Observations []struct {
					Time        int64 `json:"observation_ms"`
					Coordinates [][][2]float64
				}
			}
		}
		require.NoError(t, json.Unmarshal(raw.Bytes(), &body))
		require.Len(t, body.Data.Observations, 1)
		row := body.Data.Observations[0]
		require.Equal(t, tc.at/1000*1000, row.Time)
		want := input[tc.at/1000-1]
		require.NotNil(t, row.Coordinates)
		require.Len(t, row.Coordinates, len(want))
		for j, path := range want {
			require.Len(t, row.Coordinates[j], len(path))
			for k, p := range path {
				if got := row.Coordinates[j][k]; got != [2]float64{p.x, p.y} {
					t.Fatalf("at %d, line %d vertex %d: got %v, want %v", tc.at, j, k, got, p)
				}
			}
		}
	}
}

func TestShapeConcurrentPublication(t *testing.T) {
	t.Run("lines", func(t *testing.T) {
		testShapePublication(t, "memory", multiLineBody, []string{"reverse", "resegment", "reorder", "attrs"})
	})
	t.Run("polygons", func(t *testing.T) {
		testShapePublication(t, "wal", multiPolygonBody, []string{"rotate", "move hole", "swap holes", "swap polygons", "attrs"})
	})
}

func testShapePublication(t *testing.T, mode string, kind byte, conflicts []string) {
	t.Helper()
	cfg, _ := shapeFixture()
	opts := parallelOptions(mode)
	opts.MemoryMergeMaxInputs = 2
	s, err := Open(t.TempDir(), opts)
	require.NoError(t, err)
	defer func() { require.NoError(t, s.Close()) }()
	h, err := NewReceiver(s, cfg)
	require.NoError(t, err)
	const count = 48
	batch := func(j int) *v2.Batch {
		x := float64(j)
		var b *v2.Batch
		if kind == multiLineBody {
			b = pathBatch(kind, []xy{{x, 0}, {x, 1}}, []xy{{x, 2}, {x, 3}, {x, 4}})
			if j%2 == 0 {
				b.VertexOffsets[1] = 3
			}
		} else {
			// Alternate which component owns the holes, keeping all column sizes equal.
			shell, island := rectanglePath(x, 0, 10, 10), rectanglePath(x+20, 0, 5, 5)
			a, c := rectanglePath(x+1, 1, 2, 2), rectanglePath(x+5, 5, 2, 2)
			if j%2 == 0 {
				b = pathBatch(kind, island, shell, a, c)
				b.RingOffsets = []uint32{0, 1, 4}
			} else {
				b = pathBatch(kind, shell, a, c, island)
				b.RingOffsets = []uint32{0, 3, 4}
			}
			b.PolygonOffsets = []uint32{0, 2}
		}
		b.TimestampMs = proto.Int64(int64(j) * 3600000)
		return b
	}
	payloads := make([][]byte, count)
	for j := range count {
		payloads[j], err = proto.Marshal(&v2.Request{Batches: []*v2.Batch{batch(j)}})
		require.NoError(t, err)
	}
	const writers = 4
	stop := make(chan struct{})
	errs := make(chan error, writers)
	var wg sync.WaitGroup
	for worker := range writers {
		wg.Go(func() {
			for i := range count {
				// Start with an identical in-flight key. Then cross
				// time windows and revisit rows after publication.
				j := i
				if i > 0 && worker%2 == 1 {
					j = count - i
				}
				req, err := geotest.HTTPRequest(payloads[j])
				if err != nil {
					errs <- err
					return
				}
				w := httptest.NewRecorder()
				h.ServeHTTP(w, req)
				if w.Code != 204 || w.Header().Get(AcknowledgedHeader) != "1" {
					errs <- fmt.Errorf("write %d: %d %s", j, w.Code, w.Body.String())
					return
				}
			}
		})
	}
	go func() { wg.Wait(); close(errs); close(stop) }()
	defer wg.Wait()
	check := func(v View, at int64) {
		q := h.NewQuery(v, DefaultQueryLimits())
		it, err := q.Select(t.Context(), metricMatchers(geometryConfigs[kind]), at, proto.Int64(math.MaxInt64))
		require.NoError(t, err)
		defer it.Close()
		require.True(t, it.Next(), "%v", it.Err())
		row := it.At()
		want := batch(int(row.Time / 3600000))
		coords, ok := row.Coordinates()
		require.True(t, ok)
		require.Equal(t, want.X, coords.columns.x)
		require.Equal(t, want.Y, coords.columns.y)
		require.Equal(t, kind, coords.columns.shape.kind)
		rings, vtx := coords.columns.shape.offsets()
		if isArea(kind) {
			require.Equal(t, appendOffsets(nil, want.RingOffsets), []byte(rings))
		}
		require.Equal(t, appendOffsets(nil, want.VertexOffsets), []byte(vtx))
	}
	for reads := 0; ; reads++ {
		select {
		case <-stop:
			goto finished
		default:
			v := s.Snapshot()
			if v.lsn > 0 {
				check(v, count*3600000)
			}
			if reads == 10 {
				require.NoError(t, s.Drain(t.Context()))
			}
		}
	}
finished:
	for err := range errs {
		require.NoError(t, err)
	}
	require.Equal(t, uint64(count), s.Snapshot().lsn)
	require.NoError(t, s.Drain(t.Context()))
	for i := range count {
		check(s.Snapshot(), int64(i)*3600000)
	}
	for _, op := range conflicts {
		b := batch(1)
		switch op {
		case "reverse":
			slices.Reverse(b.Y[:2])
		case "resegment":
			b.VertexOffsets[1] = 3
		case "reorder":
			b.Y = append(slices.Clone(b.Y[2:]), b.Y[:2]...)
			b.VertexOffsets[1] = 3
		case "rotate":
			for _, axis := range [][]float64{b.X, b.Y} {
				copy(axis, axis[1:5])
				axis[4] = axis[0]
			}
		case "move hole":
			for i := 5; i < 10; i++ {
				b.X[i]++
			}
		case "swap holes":
			for _, axis := range [][]float64{b.X, b.Y} {
				for i := 5; i < 10; i++ {
					axis[i], axis[i+5] = axis[i+5], axis[i]
				}
			}
		case "swap polygons":
			b.X = append(slices.Clone(b.X[15:]), b.X[:15]...)
			b.Y = append(slices.Clone(b.Y[15:]), b.Y[:15]...)
			b.RingOffsets[1] = 1
		case "attrs":
			b.ObsAttrs = []*v2.Column{v2.Strings("quality", []string{""})}
		}
		w := postV2(t, h, &v2.Request{Batches: []*v2.Batch{b}}, 400)
		require.Contains(t, w.Body.String(), "conflict", op)
	}
	require.Equal(t, uint64(count), s.Snapshot().lsn)
	check(s.Snapshot(), 3600000)
}

func TestShapeQueryBudgetsAndReload(t *testing.T) {
	cfg, in := shapeFixture()
	s, err := Open(t.TempDir(), parallelOptions("wal"))
	require.NoError(t, err)
	defer func() { require.NoError(t, s.Close()) }()
	h, err := NewReceiver(s, cfg)
	require.NoError(t, err)
	sendShape(t, h, in, 204)
	for pass := range 2 {
		if pass != 0 {
			require.NoError(t, s.Drain(t.Context()))
		}
		for _, reduce := range []func(*QueryLimits){
			func(l *QueryLimits) { l.MaxBytes = 512 },
			func(l *QueryLimits) { l.MaxMembers = 14 },
			func(l *QueryLimits) { l.MaxResults = 15 },
		} {
			limits := DefaultQueryLimits()
			reduce(&limits)
			q := h.NewQuery(s.Snapshot(), limits)
			r, err := q.LookupJSON(t.Context(), metricMatchers("multipolygon"), 2000, proto.Int64(0), nil)
			require.ErrorIs(t, err, ErrQueryLimit)
			require.Nil(t, r)
			require.Equal(t, limits.MaxBytes, q.memoryLeft)
		}
		q := h.NewQuery(s.Snapshot(), DefaultQueryLimits())
		ctx, cancel := context.WithCancel(t.Context())
		p, err := q.PrepareSelection(ctx, metricMatchers("multipolygon"), 2000, proto.Int64(0), nil)
		require.NoError(t, err)
		cancel()
		_, err = p.ShapeValues("geo_area", nil, 1)
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, DefaultQueryLimits().MaxBytes, q.memoryLeft)
		checkShapeRead(t, q, "linestring", 1000, `[[0,0],[3,0],[3,4]]`, 7)
	}
	before := h.NewQuery(s.Snapshot(), DefaultQueryLimits())
	other, _ := shapeFixture()
	schema := other.Metrics["linestring"]
	schema.DefaultCRS = "EPSG:32610"
	other.Metrics["linestring"] = schema
	require.NoError(t, h.ApplyOptions(other))
	sendShape(t, h, in, 204)
	checkShapeRead(t, before, "linestring", 1000, `[[0,0],[3,0],[3,4]]`, 7)
	q := h.NewQuery(s.Snapshot(), DefaultQueryLimits())
	sel, err := q.PrepareSelection(t.Context(), metricMatchers("linestring"), 1000, proto.Int64(0), nil)
	require.NoError(t, err)
	_, err = sel.ShapeValues("geo_length", nil, 1)
	require.ErrorIs(t, err, ErrQuery)
	require.Equal(t, DefaultQueryLimits().MaxBytes, q.memoryLeft)
	other, _ = shapeFixture()
	other.Metrics["linestring"] = other.Metrics["polygon"]
	require.NoError(t, h.ApplyOptions(other))
	q = h.NewQuery(s.Snapshot(), DefaultQueryLimits())
	_, err = q.LookupJSON(t.Context(), metricMatchers("linestring"), 1000, proto.Int64(0), nil)
	require.ErrorIs(t, err, ErrQuery)
	require.Equal(t, DefaultQueryLimits().MaxBytes, q.memoryLeft)
}
