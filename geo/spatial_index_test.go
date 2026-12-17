// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/model"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo/geotest"
	v2 "github.com/prometheus/prometheus/geo/writepb/v2"
	"github.com/prometheus/prometheus/model/labels"
)

func spatialConfig(scope string) *MetricIndexes {
	if scope == "" {
		return nil
	}
	if scope == "all" || scope == "latest" {
		return &MetricIndexes{Spatial: SpatialIndexConfig{Scope: scope}}
	}
	return &MetricIndexes{Spatial: SpatialIndexConfig{Scope: "window", Window: scope}}
}

func spatialCarConfig(scope string) ReceiverOptions {
	cfg := DefaultReceiverOptions()
	age := model.Duration(5 * time.Minute)
	cfg.Metrics = map[string]MetricSchema{
		"car": {Geometry: "point", DefaultCRS: "EPSG:5070", IdentityLabels: []string{"id"}, MaxAge: &age, Indexes: spatialConfig(scope), PointAttributes: map[string]string{"speed": "float64"}},
	}
	return cfg
}

func spatialCar(id string, ts int64, x float64) *v2.Batch {
	return &v2.Batch{
		Metric: "car", Geometry: v2.Geometry_POINT, Count: 1, SeriesCount: 1, Series: []uint32{0},
		Labels: []*v2.Column{v2.Strings("id", []string{id})}, TimestampMs: proto.Int64(ts),
		X: []float64{x}, Y: []float64{5}, PointAttrs: []*v2.Column{v2.Numbers("speed", []float64{x * 2})},
	}
}

func spatialArea(lo, hi float64) []Predicate {
	return []Predicate{{Op: "geo_contain", Coordinates: []float64{lo, lo, hi, lo, hi, hi, lo, hi, lo, lo}}}
}

func awaitSpatial(t testing.TB, s *Store, name string, rows uint64) *spatialIndex {
	t.Helper()
	x := (*s.spatial.Load())[name]
	require.NotNil(t, x)
	require.Eventually(t, func() bool {
		v := s.Snapshot()
		x.mu.RLock()
		defer x.mu.RUnlock()
		return x.ready(v) && x.rows == rows
	}, 5*time.Second, 5*time.Millisecond)
	return x
}

func TestSpatialWindowCoverage(t *testing.T) {
	const minute = int64(60000)
	const noon = 12 * 60 * minute
	const at = noon + 10*minute
	var now atomic.Int64
	now.Store(at)
	d := t.TempDir()
	s, err := Open(d, parallelOptions("wal"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	s.spatialClock = now.Load
	h, err := NewReceiver(s, spatialCarConfig(""))
	require.NoError(t, err)
	require.Nil(t, s.spatial.Load())
	in := &v2.Request{Batches: []*v2.Batch{
		spatialCar("B", noon-30*minute, 1),
		spatialCar("A", noon-20*minute-1, 20),
		spatialCar("A", noon-20*minute, 10),
		spatialCar("A", noon-1, 4),
		spatialCar("A", noon+4*minute, 13),
	}}
	sendShape(t, h, in, 204)
	age := 60 * minute
	for _, test := range []struct {
		scope string
		rows  uint64
	}{
		{"latest", 2}, {"30m", 3}, {"all", 5}, {"15m", 2}, {"1h", 5}, {"30m", 3},
	} {
		require.NoError(t, h.ApplyOptions(spatialCarConfig(test.scope)))
		x := awaitSpatial(t, s, "car", test.rows)
		// Check every covered version, including the exact lower bound.
		var covered []uint64
		x.mu.RLock()
		for _, entry := range x.ordered {
			if entry.history == nil {
				covered = append(covered, entry.latest.lsn)
				continue
			}
			for _, r := range entry.history.rows {
				covered = append(covered, r.lsn)
			}
		}
		x.mu.RUnlock()
		want := map[string][]uint64{
			"latest": {1, 5}, "30m": {3, 4, 5}, "all": {1, 2, 3, 4, 5}, "15m": {4, 5}, "1h": {1, 2, 3, 4, 5},
		}
		require.ElementsMatch(t, want[test.scope], covered)
		for _, tc := range []struct {
			at  int64
			pts int
			a   int64
		}{
			{noon - 20*minute - 1, 1, 0}, {noon - 18*minute, 2, noon - 20*minute}, {noon, 2, noon - 1}, {at, 1, 0},
		} {
			q := h.NewQuery(s.Snapshot(), DefaultQueryLimits())
			g, err := q.ReadFiltered(t.Context(), metricMatchers("car"), tc.at, &age, spatialArea(0, 10))
			require.NoError(t, err)
			require.Len(t, g.Observations, tc.pts)
			require.Empty(t, g.Diagnostics)
			if tc.a != 0 {
				require.Equal(t, tc.a, g.Observations[0].Time)
			}
			require.Equal(t, "B", g.Observations[tc.pts-1].Labels.Get("id"))
			g.Release()
			require.Equal(t, DefaultQueryLimits().MaxBytes, q.memoryLeft)
		}
		require.Positive(t, x.stats.selections[spatialUsed].Load())
	}
	now.Add(1)
	awaitSpatial(t, s, "car", 2)
	// The earlier scan has left the window but a query can still see it.
	sendShape(t, h, &v2.Request{Batches: []*v2.Batch{
		spatialCar("A", at+100, 4), spatialCar("A", at-minute, 5), spatialCar("A", at-31*minute, 6),
	}}, 204)
	awaitSpatial(t, s, "car", 3)
	now.Store(at + 100)
	awaitSpatial(t, s, "car", 4)
	now.Store(at + 30*minute + 100)
	awaitSpatial(t, s, "car", 1)
	now.Add(1)
	awaitSpatial(t, s, "car", 0)
	now.Store(at)
	awaitSpatial(t, s, "car", 4)
	require.NoError(t, s.Close())
	now.Add(1)
	s, err = Open(d, parallelOptions("wal"))
	require.NoError(t, err)
	s.spatialClock = now.Load
	h, err = NewReceiver(s, spatialCarConfig("30m"))
	require.NoError(t, err)
	x := awaitSpatial(t, s, "car", 3)
	require.NoError(t, h.ApplyOptions(spatialCarConfig("")))
	require.Nil(t, s.spatial.Load())
	require.Zero(t, x.held.Load())
}

func TestSpatialLatestAndFresh(t *testing.T) {
	const minute = int64(60000)
	for _, scope := range []string{"", "latest", "30m", "all"} {
		t.Run(scope, func(t *testing.T) {
			s, err := Open(t.TempDir(), parallelOptions("memory"))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, s.Close()) })
			s.spatialClock = func() int64 { return 10 * minute }
			cfg := spatialCarConfig(scope)
			h, err := NewReceiver(s, cfg)
			require.NoError(t, err)
			sendShape(t, h, &v2.Request{Batches: []*v2.Batch{spatialCar("A", 0, 5), spatialCar("A", 4*minute, 12)}}, 204)
			before := s.Snapshot()
			sendShape(t, h, &v2.Request{Batches: []*v2.Batch{spatialCar("A", 2*minute, 10)}}, 204)
			after := s.Snapshot()
			if scope != "" {
				rows := uint64(3)
				if scope == "latest" {
					rows = 1
				}
				awaitSpatial(t, s, "car", rows)
			}
			for _, tc := range []struct {
				v        View
				at       int64
				age      *int64
				observed int64
				x        float64
				count    int
			}{
				{before, 3 * minute, nil, 0, 5, 1},
				{after, 3 * minute, nil, 2 * minute, 10, 1},
				{before, 4 * minute, nil, 4 * minute, 0, 0},
				{after, 4 * minute, nil, 4 * minute, 0, 0},
				{after, 9 * minute, nil, 4 * minute, 0, 0},
				{after, 9*minute + 1, nil, 4 * minute, 0, -1},
				{after, 10 * minute, proto.Int64(30 * minute), 4 * minute, 0, 0},
				{after, 4 * minute, proto.Int64(0), 4 * minute, 0, 0},
				{after, 4*minute + 1, proto.Int64(0), 4 * minute, 0, -1},
			} {
				q := h.NewQuery(tc.v, DefaultQueryLimits())
				m, p := metricMatchers("car"), spatialArea(0, 10)
				g, err := q.ReadFiltered(t.Context(), m, tc.at, tc.age, p)
				require.NoError(t, err)
				require.Len(t, g.Observations, max(0, tc.count))
				switch tc.count {
				case -1:
					require.Len(t, g.Diagnostics, 1)
					require.Equal(t, "stale", g.Diagnostics[0].Code)
					require.Equal(t, tc.observed, *g.Diagnostics[0].ObservationTime)
				case 1:
					require.Equal(t, tc.observed, g.Observations[0].Time)
					require.Equal(t, tc.x, g.Observations[0].Points[0].X)
					require.Equal(t, tc.x*2, g.Observations[0].Points[0].Attrs["speed"].Number)
				default:
					require.Empty(t, g.Diagnostics)
				}
				values, err := q.CountValues(t.Context(), g, 1)
				require.NoError(t, err)
				fused, err := q.ReadProjected(t.Context(), m, tc.at, tc.age, p, nil, 1)
				require.NoError(t, err)
				require.Equal(t, values, fused)
				if tc.count >= 0 {
					require.Len(t, fused, 1)
					require.Equal(t, float64(tc.count), fused[0].Value)
				} else {
					require.Empty(t, fused)
				}
				speed, err := q.ReadProjected(t.Context(), m, tc.at, tc.age, p, proto.String("speed"), 1)
				require.NoError(t, err)
				require.Len(t, speed, max(0, tc.count))
				q.ReleaseSamples(values)
				q.ReleaseSamples(fused)
				q.ReleaseSamples(speed)
				g.Release()
				require.Equal(t, DefaultQueryLimits().MaxBytes, q.memoryLeft)
			}
			q := h.NewQuery(after, DefaultQueryLimits())
			m := append(metricMatchers("car"), labels.MustNewMatcher(labels.MatchEqual, "id", "absent"))
			g, err := q.ReadFiltered(t.Context(), m, 10, nil, spatialArea(0, 1))
			require.NoError(t, err)
			require.Len(t, g.Diagnostics, 1)
			require.Equal(t, "missing", g.Diagnostics[0].Code)
			g.Release()
		})
	}
}

func TestSpatialHistoryPagesAndRecovery(t *testing.T) {
	const base = int64(1700000000000)
	for _, mode := range []string{"wal", "memory"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			s, err := Open(dir, parallelOptions(mode))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, s.Close()) })
			h, err := NewReceiver(s, spatialCarConfig(""))
			require.NoError(t, err)
			const n = 145
			order := rand.New(rand.NewPCG(51, 178)).Perm(n)
			in := &v2.Request{}
			for _, i := range order {
				in.Batches = append(in.Batches, spatialCar("A", base+int64(i)*3600000, float64(i%20)))
			}
			sendShape(t, h, &v2.Request{Batches: in.Batches[:97]}, 204)
			old := s.Snapshot()
			require.NoError(t, s.Drain(t.Context()))
			require.NoError(t, h.ApplyOptions(spatialCarConfig("all")))
			sendShape(t, h, &v2.Request{Batches: in.Batches[97:]}, 204)
			require.NoError(t, s.Drain(t.Context()))
			check := func() {
				x := awaitSpatial(t, s, "car", n)
				x.mu.RLock()
				disk := x.diskBytes
				x.mu.RUnlock()
				require.Positive(t, disk)
				cfg := spatialCarConfig("")
				checkView := func(v View) {
					for k := -1; k < n; k++ {
						at := base + int64(k)*3600000 + 1000
						run := func(q *Query) string {
							g, err := q.ReadFiltered(t.Context(), metricMatchers("car"), at, proto.Int64(24*3600000), spatialArea(0, 10))
							require.NoError(t, err)
							defer g.Release()
							data, err := json.Marshal(g)
							require.NoError(t, err)
							return string(data)
						}
						want := run(NewQuery(v, cfg.Metrics, DefaultQueryLimits()))
						require.Equal(t, want, run(h.NewQuery(v, DefaultQueryLimits())), "instant %d", k)
					}
				}
				checkView(s.Snapshot())
				checkView(old)
				require.GreaterOrEqual(t, x.stats.selections[spatialUsed].Load(), uint64(n))
			}
			check()
			require.NoError(t, s.Close())
			s, err = Open(dir, parallelOptions(mode))
			require.NoError(t, err)
			old.s = s
			h, err = NewReceiver(s, spatialCarConfig("all"))
			require.NoError(t, err)
			check()
			x := (*s.spatial.Load())["car"]
			x.mu.Lock()
			err = x.file.Truncate(0)
			x.mu.Unlock()
			require.NoError(t, err)
			first := in.Batches[0]
			v, err := h.NewQuery(s.Snapshot(), DefaultQueryLimits()).ReadProjected(t.Context(), metricMatchers("car"), *first.TimestampMs, nil, spatialArea(0, 20), nil, 1)
			require.NoError(t, err)
			require.Len(t, v, 1)
			require.Equal(t, 1., v[0].Value)
			require.Eventually(t, func() bool { return x.stats.faults.Load() > 0 }, 3*time.Second, time.Millisecond)
			check()
		})
	}
}

func TestSpatialGridOrderAndSparseAttributes(t *testing.T) {
	cfg, in := receiverFixture()
	const n = 4096
	series := in.Series[0]
	scan := series.Observations[0].GetMultipoint()
	scan.Points = nil
	for i := range n {
		p := &geotest.Point{X: proto.Float64(float64(i * 31 % 128)), Y: proto.Float64(float64(i * 17 % 64))}
		if i%3 != 0 {
			p.Attrs = map[string]*geotest.Attribute{"confidence": attributeNumber(float64(i)), "cluster_id": attributeText(strconv.Itoa(i))}
		}
		scan.Points = append(scan.Points, p)
	}
	s, err := Open(t.TempDir(), parallelOptions("wal"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	s.spatialClock = func() int64 { return 10 }
	h, err := NewReceiver(s, cfg)
	require.NoError(t, err)
	postStoreObservations(t, h, series, 204)
	require.NoError(t, s.Drain(t.Context()))
	schema := cfg.Metrics["fire_hotspots"]
	base := map[string]MetricSchema{"fire_hotspots": schema}
	for _, scope := range []string{"30m", "all", "latest"} {
		t.Run(scope, func(t *testing.T) {
			schema.Indexes = spatialConfig(scope)
			cfg.Metrics["fire_hotspots"] = schema
			require.NoError(t, h.ApplyOptions(cfg))
			if scope == "latest" {
				// Keep only the non-empty scan as the latest observation.
				*series.Observations[0].TimestampMs = 2
				series.Observations = series.Observations[:1]
				postStoreObservations(t, h, series, 204)
				awaitSpatial(t, s, "fire_hotspots", 1)
			} else {
				awaitSpatial(t, s, "fire_hotspots", 2)
			}
			v := s.Snapshot()
			at := *series.Observations[0].TimestampMs
			m := metricMatchers("fire_hotspots")
			for _, ps := range [][]Predicate{
				spatialArea(0, 10), spatialArea(-1, 200), spatialArea(200, 300),
				append(spatialArea(0, 10), Predicate{Op: "geo_attr_ge", Field: "confidence", Number: 2000}),
				append([]Predicate{{Op: "geo_attr_ge", Field: "confidence", Number: 100}}, spatialArea(0, 10)...),
			} {
				g, err := NewQuery(v, base, DefaultQueryLimits()).ReadFiltered(t.Context(), m, at, proto.Int64(0), ps)
				require.NoError(t, err)
				reads := &s.metrics.spatialReads[scanBody]
				start := reads.members.Load()
				q := h.NewQuery(v, DefaultQueryLimits())
				actual, err := q.ReadFiltered(t.Context(), m, at, proto.Int64(0), ps)
				require.NoError(t, err)
				require.Equal(t, g.Observations, actual.Observations)
				if len(g.Observations[0].Points) < n/2 {
					require.Less(t, reads.members.Load()-start, uint64(n/2))
				}
				actual.Release()
				g.Release()
				require.Equal(t, DefaultQueryLimits().MaxBytes, q.memoryLeft)
			}
		})
	}
}

func TestSpatialGridExtremeCoordinates(t *testing.T) {
	for _, axis := range [][]float64{{0, 0, 0}, {0, math.SmallestNonzeroFloat64, 2 * math.SmallestNonzeroFloat64}, {-math.MaxFloat64, 0, math.MaxFloat64}, {-1e250, -1, 1e250}} {
		m := &memberColumns{}
		for i := range 256 {
			m.x = append(m.x, axis[i%3])
			m.y = append(m.y, float64(i%11))
		}
		box, err := columnBounds(t.Context(), m)
		require.NoError(t, err)
		g := newSpatialGrid(box, m.len())
		grid := make([]uint32, g.words(m.len()))
		require.NoError(t, g.fill(t.Context(), m, grid))
		for i, x := range m.x {
			y := m.y[i]
			ids, err := g.selectMembers(t.Context(), NewQuery(View{}, nil, DefaultQueryLimits()), spatialBox{x, y, x, y}, grid)
			require.NoError(t, err)
			if ids != nil {
				require.Contains(t, ids, uint32(i))
			}
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		require.ErrorIs(t, g.fill(ctx, m, grid), context.Canceled)
	}
}

func spatialFleet(n int, at int64) *v2.Request {
	b := &v2.Batch{
		Metric: "car", Geometry: v2.Geometry_POINT, Count: uint32(n), SeriesCount: uint32(n),
		TimestampMs: proto.Int64(at), Series: make([]uint32, n), X: make([]float64, n), Y: make([]float64, n),
	}
	names := make([]string, n)
	speed := make([]float64, n)
	for i := range n {
		names[i] = fmt.Sprintf("V%05d", i)
		b.Series[i] = uint32(i)
		b.X[i], b.Y[i] = float64(i%32)+float64(at)*8, float64(i/32)-float64(at)*5
		speed[i] = float64(i) + .5
	}
	b.Labels = []*v2.Column{v2.Strings("id", names)}
	b.PointAttrs = []*v2.Column{v2.Numbers("speed", speed)}
	return &v2.Request{Batches: []*v2.Batch{b}}
}

func TestSpatialMovingGridAndSnapshots(t *testing.T) {
	s, err := Open(t.TempDir(), parallelOptions("memory"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	cfg := spatialCarConfig("latest")
	h, err := NewReceiver(s, cfg)
	require.NoError(t, err)
	// A caller changing its copy must not mutate an installed generation.
	cfg.Metrics["car"].Indexes.Spatial.Scope = "broken"
	require.Error(t, h.ApplyOptions(cfg))
	m := metricMatchers("car")
	base := spatialCarConfig("")
	const n = 1024
	sendShape(t, h, spatialFleet(n, 0), 204)
	x := awaitSpatial(t, s, "car", n)
	frozen := s.Snapshot()
	q := h.NewQuery(frozen, DefaultQueryLimits())
	prepared, err := q.PrepareSelection(t.Context(), m, 100, nil, spatialArea(0, 2))
	require.NoError(t, err)
	require.Len(t, prepared.iterator.points, n)
	check := func(v View, at int64, lo, hi float64) {
		t.Helper()
		ps := spatialArea(lo, hi)
		a := h.NewQuery(v, DefaultQueryLimits())
		b := NewQuery(v, base.Metrics, DefaultQueryLimits())
		g, err := a.ReadFiltered(t.Context(), m, at, nil, ps)
		require.NoError(t, err)
		want, err := b.ReadFiltered(t.Context(), m, at, nil, ps)
		require.NoError(t, err)
		require.Equal(t, want.Observations, g.Observations)
		require.Equal(t, want.Diagnostics, g.Diagnostics)
		require.Equal(t, want.zeroPoints, g.zeroPoints)
		g.Release()
		want.Release()
		require.Equal(t, DefaultQueryLimits().MaxBytes, a.memoryLeft)
	}
	for _, at := range []int64{1, 3, 2, 4, 5} {
		sendShape(t, h, spatialFleet(n, at), 204)
		// The first read has no grace period, even during a grid update.
		check(s.Snapshot(), at, 0, 9)
		awaitSpatial(t, s, "car", n)
		check(s.Snapshot(), at, -1000, 1000)
		check(s.Snapshot(), at, 100, 200)
		check(s.Snapshot(), 10, 0, 8)
		check(s.Snapshot(), at+300001, 0, 8)
	}
	check(frozen, 100, 0, 5)
	sendShape(t, h, &v2.Request{Batches: []*v2.Batch{spatialCar("A", 6, 2)}}, 204)
	check(s.Snapshot(), 6, 0, 10)
	awaitSpatial(t, s, "car", n+1)
	check(frozen, 10, 0, 5)
	require.NoError(t, h.ApplyOptions(base))
	require.Zero(t, x.held.Load())
	g, err := prepared.Geometry()
	require.NoError(t, err)
	require.Len(t, g.Observations, 9)
	require.Len(t, g.zeroPoints, n-9)
	g.Release()
	require.Equal(t, DefaultQueryLimits().MaxBytes, q.memoryLeft)
}

func TestSpatialValidationAndLimits(t *testing.T) {
	s, err := Open(t.TempDir(), parallelOptions("memory"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	cfg := spatialCarConfig("latest")
	h, err := NewReceiver(s, cfg)
	require.NoError(t, err)
	const n = 512
	sendShape(t, h, spatialFleet(n, 0), 204)
	awaitSpatial(t, s, "car", n)
	ps, match := spatialArea(-100, -5), metricMatchers("car")
	for _, limit := range []string{"series", "bytes", "observations", "rows", "samples", "cancel"} {
		t.Run(limit, func(t *testing.T) {
			l := DefaultQueryLimits()
			samples := n
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			want := ErrQueryLimit
			switch limit {
			case "series":
				l.MaxSeries = n - 1
			case "bytes":
				l.MaxBytes = 1 << 10
			case "observations":
				l.MaxObservations = n - 1
			case "rows":
				l.MaxResults = n - 1
			case "samples":
				samples = n - 1
			case "cancel":
				cancel()
				want = context.Canceled
			}
			q := h.NewQuery(s.Snapshot(), l)
			got, err := q.ReadProjected(ctx, match, 0, nil, ps, nil, samples)
			require.ErrorIs(t, err, want)
			require.Nil(t, got)
			require.Equal(t, l.MaxBytes, q.memoryLeft)
		})
	}
	q := h.NewQuery(s.Snapshot(), DefaultQueryLimits())
	bad := []Predicate{{Op: "geo_contain", Coordinates: []float64{-9, -9, -1, -1, -9, -1, -1, -9, -9, -9}}}
	_, err = q.ReadFiltered(t.Context(), match, 0, nil, bad)
	require.ErrorIs(t, err, ErrInvalidArgument)
	got, err := q.ReadProjected(t.Context(), match, 0, nil, ps, nil, n)
	require.NoError(t, err)
	require.Len(t, got, n)
	for _, sample := range got {
		require.Zero(t, sample.Value)
	}
	q.ReleaseSamples(got)
	require.Equal(t, DefaultQueryLimits().MaxBytes, q.memoryLeft)
	delete(cfg.Metrics["car"].PointAttributes, "speed")
	require.NoError(t, h.ApplyOptions(cfg))
	x := awaitSpatial(t, s, "car", n)
	q = h.NewQuery(s.Snapshot(), DefaultQueryLimits())
	_, err = q.ReadFiltered(t.Context(), match, 0, nil, ps)
	require.ErrorIs(t, err, ErrQuery)
	require.ErrorContains(t, err, "speed")
	require.Positive(t, x.stats.selections[spatialConflict].Load())
	require.Equal(t, DefaultQueryLimits().MaxBytes, q.memoryLeft)
}

func TestSpatialMetricsGeneration(t *testing.T) {
	opts := parallelOptions("memory")
	reg := prometheus.NewPedanticRegistry()
	opts.Registerer = reg
	s, err := Open(t.TempDir(), opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	s.spatialClock = func() int64 { return 10 }
	cfg := spatialCarConfig("30m")
	h, err := NewReceiver(s, cfg)
	require.NoError(t, err)
	sendShape(t, h, spatialFleet(128, 0), 204)
	x := awaitSpatial(t, s, "car", 128)
	q := h.NewQuery(s.Snapshot(), DefaultQueryLimits())
	ms := metricMatchers("car")
	g, err := q.ReadFiltered(t.Context(), ms, 10, nil, spatialArea(0, 2))
	require.NoError(t, err)
	require.Len(t, g.Observations, 9)
	g.Release()

	// A freshness-only reload must keep the physical generation and
	// immediately apply the new age to queries created after it.
	*cfg.Metrics["car"].MaxAge = 0
	require.NoError(t, h.ApplyOptions(cfg))
	require.Same(t, x, awaitSpatial(t, s, "car", 128))
	g, err = h.NewQuery(s.Snapshot(), DefaultQueryLimits()).ReadFiltered(t.Context(), ms, 10, nil, spatialArea(0, 2))
	require.NoError(t, err)
	require.Len(t, g.Diagnostics, 128)
	g.Release()
	label := []string{"metric", "car", "scope", "window"}
	for name, want := range map[string]float64{
		"ready": 1, "window_seconds": 1800, "observations": 128, "through_lsn": 128,
		"disk_bytes": 0, "memory_bytes": float64(x.held.Load()),
	} {
		require.Equal(t, want, geoMetric(t, reg, "spatial_index_"+name, label...).GetGauge().GetValue(), name)
	}
	used := geoMetric(t, reg, "spatial_index_selections_total", append(label, "result", "index")...)
	require.Equal(t, 256., used.GetCounter().GetValue())
	bodies := geoMetric(t, reg, "spatial_query_reads_total", "geometry", "point", "kind", "body")
	require.Equal(t, 9., bodies.GetCounter().GetValue())
	families, err := reg.Gather()
	require.NoError(t, err)
	for _, f := range families {
		if strings.HasPrefix(f.GetName(), "prometheus_geo_spatial_") {
			for _, sample := range f.Metric {
				for _, l := range sample.Label {
					require.Contains(t, []string{"metric", "scope", "geometry", "kind", "result", "reason"}, l.GetName())
				}
			}
		}
	}
	require.NoError(t, h.ApplyOptions(spatialCarConfig("")))
	require.Zero(t, x.held.Load())
	families, err = reg.Gather()
	require.NoError(t, err)
	for _, f := range families {
		require.NotContains(t, f.GetName(), "prometheus_geo_spatial_index_")
	}
	require.NoError(t, s.Close())
	families, err = reg.Gather()
	require.NoError(t, err)
	require.Empty(t, families)
}

func TestSpatialWindowChurnAndIndependentDurations(t *testing.T) {
	var now atomic.Int64
	now.Store(100)
	s, err := Open(t.TempDir(), parallelOptions("memory"))
	require.NoError(t, err)
	s.spatialClock = now.Load
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	cfg := spatialCarConfig("10ms")
	cfg.Metrics["bus"] = spatialCarConfig("20ms").Metrics["car"]
	h, err := NewReceiver(s, cfg)
	require.NoError(t, err)
	const n = 128
	for step := range 12 {
		at := int64(100 + step*11)
		now.Store(at)
		in := &v2.Request{}
		for _, name := range []string{"car", "bus"} {
			b := spatialFleet(n, at).Batches[0]
			b.Metric = name
			ids := make([]string, n)
			for i := range ids {
				ids[i] = fmt.Sprintf("%d-%d", step, i)
			}
			b.Labels = []*v2.Column{v2.Strings("id", ids)}
			in.Batches = append(in.Batches, b)
		}
		sendShape(t, h, in, 204)
		car := awaitSpatial(t, s, "car", n)
		bus := awaitSpatial(t, s, "bus", uint64(n*min(2, step+1)))
		for _, x := range []*spatialIndex{car, bus} {
			x.mu.RLock()
			count := len(x.series)
			x.mu.RUnlock()
			require.LessOrEqual(t, count, 2*n)
		}
		// Expired index entries remain known to the store. Every stale
		// identity must still be represented exactly once.
		q := h.NewQuery(s.Snapshot(), DefaultQueryLimits())
		g, err := q.ReadFiltered(t.Context(), metricMatchers("car"), at, proto.Int64(0), spatialArea(-10, 10))
		require.NoError(t, err)
		require.Len(t, g.Diagnostics, n*step)
		require.Len(t, g.zeroPoints, n)
		g.Release()
	}
	now.Add(21)
	for _, name := range []string{"car", "bus"} {
		x := awaitSpatial(t, s, name, 0)
		x.mu.RLock()
		empty := len(x.ordered) == 0 && len(x.series) == 0
		x.mu.RUnlock()
		require.True(t, empty)
	}
	q := h.NewQuery(s.Snapshot(), DefaultQueryLimits())
	m := []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, labels.MetricName, "car|bus")}
	g, err := q.ReadFiltered(t.Context(), m, now.Load(), nil, spatialArea(-3000, 3000))
	require.NoError(t, err)
	require.Len(t, g.Observations, 24*n)
	g.Release()
	_, err = q.ReadProjected(t.Context(), m, now.Load(), nil, spatialArea(-1, 1), nil, 24*n)
	require.ErrorIs(t, err, ErrQuery)
	require.Equal(t, DefaultQueryLimits().MaxBytes, q.memoryLeft)
}

// Replacing a scan and sliding across many windows must not accumulate
// member grids. Use observation-sized allocations larger than a quantum
// so even one forgotten grid is visible to the ledger.
func TestSpatialGridBudgetPlateau(t *testing.T) {
	s, err := Open(t.TempDir(), parallelOptions("memory"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	var now atomic.Int64
	s.spatialClock = now.Load
	cfg := spatialCarConfig("")
	schema := cfg.Metrics["car"]
	delete(cfg.Metrics, "car")
	var in v2.Request
	const n = 32768
	for name, policy := range map[string]string{"scene": "latest", "replay": "4s"} {
		schema.Geometry, schema.Indexes = "multipoint", spatialConfig(policy)
		cfg.Metrics[name] = schema
		b := spatialCar("sat", 0, 0)
		b.Metric, b.Geometry, b.Offsets = name, v2.Geometry_MULTIPOINT, []uint32{0, n}
		b.X, b.Y, b.PointAttrs = make([]float64, n), make([]float64, n), nil
		for i := range n {
			b.X[i], b.Y[i] = float64(i%256), float64(i/256)
		}
		in.Batches = append(in.Batches, b)
	}
	h, err := NewReceiver(s, cfg)
	require.NoError(t, err)
	held := map[string]int64{}
	for step := range 32 {
		now.Store(int64(step * 1000))
		for _, b := range in.Batches {
			*b.TimestampMs = now.Load()
			b.X[0] = float64(step)
		}
		sendShape(t, h, &in, 204)
		for name, rows := range map[string]int{"scene": 1, "replay": min(5, step+1)} {
			x := awaitSpatial(t, s, name, uint64(rows))
			if step < 6 {
				continue
			}
			bytes := x.held.Load()
			if step == 6 {
				held[name] = bytes
			}
			require.GreaterOrEqual(t, bytes, int64(rows*n*4))
			require.LessOrEqual(t, bytes, held[name]+spatialQuantum)
			require.Zero(t, x.stats.pressure.Load()+x.stats.faults.Load())
		}
	}
	now.Add(5000)
	replay := awaitSpatial(t, s, "replay", 0)
	require.LessOrEqual(t, replay.held.Load(), int64(2*spatialQuantum))
	awaitSpatial(t, s, "scene", 1)
	require.NoError(t, h.ApplyOptions(spatialCarConfig("")))
	s.budget.mu.Lock()
	reserved := s.budget.spatialBytes
	s.budget.mu.Unlock()
	require.Zero(t, reserved)
}

func TestSpatialPressureRecovery(t *testing.T) {
	s, err := Open(t.TempDir(), parallelOptions("memory"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	h, err := NewReceiver(s, spatialCarConfig(""))
	require.NoError(t, err)
	sendShape(t, h, spatialFleet(512, 0), 204)
	b := s.budget
	b.mu.Lock()
	fill := min(b.room(metadataStage), b.longRoom(metadataStage)) - 4096
	b.mu.Unlock()
	require.Positive(t, fill)
	require.True(t, b.take(metadataStage, fill))
	held := true
	defer func() {
		if held {
			b.take(metadataStage, -fill)
		}
	}()
	require.NoError(t, h.ApplyOptions(spatialCarConfig("latest")))
	x := (*s.spatial.Load())["car"]
	require.Eventually(t, func() bool { return x.stats.pressure.Load() > 0 }, 3*time.Second, time.Millisecond)
	check := func() {
		q := h.NewQuery(s.Snapshot(), DefaultQueryLimits())
		g, err := q.ReadFiltered(t.Context(), metricMatchers("car"), 0, nil, spatialArea(0, 5))
		require.NoError(t, err)
		require.Len(t, g.Observations, 36)
		require.Len(t, g.zeroPoints, 512-36)
		g.Release()
		require.Equal(t, DefaultQueryLimits().MaxBytes, q.memoryLeft)
	}
	check()
	require.Positive(t, x.stats.selections[spatialPressure].Load())
	b.take(metadataStage, -fill)
	held = false
	awaitSpatial(t, s, "car", 512)
	check()
	require.Positive(t, x.stats.selections[spatialUsed].Load())
	require.NoError(t, h.ApplyOptions(spatialCarConfig("")))
	require.Zero(t, x.held.Load())
}

func TestSpatialConcurrentReadersAndReload(t *testing.T) {
	for _, mode := range []string{"memory", "wal"} {
		t.Run(mode, func(t *testing.T) {
			s, err := Open(t.TempDir(), parallelOptions(mode))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, s.Close()) })
			s.spatialClock = func() int64 { return 60 }
			h, err := NewReceiver(s, spatialCarConfig("latest"))
			require.NoError(t, err)
			const n = 96
			sendShape(t, h, spatialFleet(n, 0), 204)
			awaitSpatial(t, s, "car", n)
			m := metricMatchers("car")
			base := spatialCarConfig("")
			var group errgroup.Group
			for i := range 4 {
				group.Go(func() error {
					for step := range 60 {
						v := s.Snapshot()
						tm := int64(60)
						if i%2 == 0 {
							tm = int64(step % 30)
						}
						a := h.NewQuery(v, DefaultQueryLimits())
						b := NewQuery(v, base.Metrics, DefaultQueryLimits())
						ps := spatialArea(-200, float64(11+step*4))
						read := func(q *Query) ([]byte, error) {
							g, err := q.ReadFiltered(t.Context(), m, tm, nil, ps)
							if err != nil {
								return nil, err
							}
							defer g.Release()
							return json.Marshal([]any{g, g.zeroPoints})
						}
						got, err := read(a)
						if err != nil {
							return err
						}
						ref, err := read(b)
						if err != nil {
							return err
						}
						if !bytes.Equal(got, ref) {
							return fmt.Errorf("different snapshots at step %d through %d", step, v.lsn)
						}
					}
					return nil
				})
			}
			group.Go(func() error {
				for i := range 30 {
					if err := h.ApplyOptions(spatialCarConfig([]string{"30ms", "all", "", "latest"}[i%4])); err != nil {
						return err
					}
					if i%6 == 0 {
						if err := s.Drain(t.Context()); err != nil {
							return err
						}
					}
				}
				return nil
			})
			for step := 1; step <= 28; step++ {
				sendShape(t, h, spatialFleet(n, int64(step)), 204)
				if step%4 == 0 {
					sendShape(t, h, spatialFleet(n, int64(step)), 204)
				}
				q := h.NewQuery(s.Snapshot(), DefaultQueryLimits())
				g, err := q.ReadFiltered(t.Context(), m, 60, nil, spatialArea(-500, 500))
				require.NoError(t, err)
				require.Len(t, g.Observations, n)
				for _, o := range g.Observations {
					require.Equal(t, int64(step), o.Time)
				}
				g.Release()
			}
			require.NoError(t, group.Wait())
			require.NoError(t, h.ApplyOptions(spatialCarConfig("all")))
			awaitSpatial(t, s, "car", n*29)
		})
	}
}

// Only the third page and a short final page intersect. The first page
// carries metadata, and skipped pages must not shift a sparse attribute.
func TestSpatialScanPageProjection(t *testing.T) {
	cfg, in := receiverFixture()
	const n = 7*scanPageMembers + 13
	series := in.Series[0]
	series.Observations = series.Observations[:1]
	scan := series.Observations[0].GetMultipoint()
	scan.Points = nil
	for i := range n {
		p := &geotest.Point{X: proto.Float64(50), Y: proto.Float64(50)}
		if i == 2*scanPageMembers+17 || i == 3*scanPageMembers-1 || i >= n-3 {
			p.X, p.Y = proto.Float64(5), proto.Float64(5)
		}
		if i%4 != 1 {
			p.Attrs = map[string]*geotest.Attribute{"cluster_id": attributeText(strconv.Itoa(i)), "confidence": attributeNumber(float64(i))}
		}
		scan.Points = append(scan.Points, p)
	}
	s, err := Open(t.TempDir(), parallelOptions("wal"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	s.spatialClock = func() int64 { return 1 }
	h, err := NewReceiver(s, cfg)
	require.NoError(t, err)
	postStoreObservations(t, h, series, 204)
	require.NoError(t, s.Drain(t.Context()))
	m, age := metricMatchers("fire_hotspots"), proto.Int64(0)
	ps := spatialArea(0, 10)
	limits := DefaultQueryLimits()
	full := h.NewQuery(s.Snapshot(), limits)
	want, err := full.ReadFiltered(t.Context(), m, 0, age, ps)
	require.NoError(t, err)
	defer want.Release()
	require.Len(t, want.Observations[0].Points, 5)
	require.Positive(t, full.columnStats.values)
	require.GreaterOrEqual(t, limits.MaxMembers-full.left.MaxMembers, n)
	for _, scope := range []string{"latest", "30m", "all"} {
		schema := cfg.Metrics["fire_hotspots"]
		schema.Indexes = spatialConfig(scope)
		cfg.Metrics["fire_hotspots"] = schema
		require.NoError(t, h.ApplyOptions(cfg))
		awaitSpatial(t, s, "fire_hotspots", 1)
		q := h.NewQuery(s.Snapshot(), limits)
		got, err := q.ReadFiltered(t.Context(), m, 0, age, ps)
		require.NoError(t, err)
		require.Equal(t, want.Observations, got.Observations)
		got.Release()
		require.Positive(t, q.columnStats.values)
		require.Less(t, q.columnStats.values, full.columnStats.values/2)
		require.GreaterOrEqual(t, limits.MaxMembers-q.left.MaxMembers, n)
		require.Nil(t, q.scanOrdinals)
		require.Equal(t, limits.MaxBytes, q.memoryLeft)

		small := limits
		small.MaxMembers = n - 1
		q = h.NewQuery(s.Snapshot(), small)
		got, err = q.ReadFiltered(t.Context(), m, 0, age, ps)
		require.ErrorIs(t, err, ErrQueryLimit)
		require.Nil(t, got)
		require.Nil(t, q.scanOrdinals)
		require.Equal(t, limits.MaxBytes, q.memoryLeft)
	}
}

// A large index can exceed the metadata target on its own. It must not
// prevent a repeated batch from caching its header or make concurrent
// writers wait for the optional reservation to be released.
func TestSpatialWriteMetadata(t *testing.T) {
	for _, policy := range []string{"fixed", "adaptive"} {
		t.Run(policy, func(t *testing.T) {
			o := parallelOptions("wal")
			o.MemoryBytes = 256 << 20
			o.MemoryPolicy = policy
			s, err := Open(t.TempDir(), o)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, s.Close()) })
			h, err := NewReceiver(s, spatialCarConfig("latest"))
			require.NoError(t, err)
			batch := fixedBatch(256, "car")
			req := &v2.Request{Batches: []*v2.Batch{batch}}
			sendShape(t, h, req, 204)
			awaitSpatial(t, s, "car", 256)
			s.labels.clear()

			// Simulate another indexed metric, with plenty of hard room.
			b := s.budget
			b.mu.Lock()
			size := b.goal(metadataStage) + spatialQuantum
			before := b.accounts[metadataStage].used()
			b.mu.Unlock()
			require.True(t, b.takeSpatial(size))
			defer b.takeSpatial(-size)
			require.Equal(t, before+size, b.snapshot()[metadataStage].used())
			*batch.TimestampMs = 2
			sendShape(t, h, req, 204)
			awaitSpatial(t, s, "car", 256)
			raw, err := proto.Marshal(batch)
			require.NoError(t, err)
			var decoded v2.Batch
			xy, err := decodeBatchHeader(raw, &decoded, s.labels)
			require.NoError(t, err)
			require.NotNil(t, xy.header)
			require.True(t, b.tryReceipt())
			defer b.releaseReceipt()
			require.True(t, b.tryReceipt())
			defer b.releaseReceipt()
			// The ordinary target and hard ceiling still bind.
			b.mu.Lock()
			extra := b.goal(metadataStage) - (b.accounts[metadataStage].used() - b.spatialBytes)
			hard := b.accounts[metadataStage].left()
			b.mu.Unlock()
			require.Positive(t, extra)
			require.Less(t, extra, hard)
			require.False(t, b.takeNew(metadataStage, extra+1))
			require.False(t, b.take(metadataStage, hard+1))
			require.False(t, b.takeSpatial(hard+1))
			checkQuotaLedger(t, b)
		})
	}
}

// A mandatory series definition must be able to reclaim optional metadata
// in the same request, including the receiver's pre-paid receipt.
func TestSpatialYieldForDefinitions(t *testing.T) {
	for _, direct := range []bool{false, true} {
		t.Run(strconv.FormatBool(direct), func(t *testing.T) {
			s, err := Open(t.TempDir(), parallelOptions("memory"))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, s.Close()) })
			h, err := NewReceiver(s, spatialCarConfig("latest"))
			require.NoError(t, err)
			sendShape(t, h, spatialFleet(512, 0), 204)
			x := awaitSpatial(t, s, "car", 512)
			s.labels.clear()
			b := s.budget
			b.mu.Lock()
			fill := min(b.room(metadataStage), b.longRoom(metadataStage)) - 1
			b.mu.Unlock()
			require.True(t, b.take(metadataStage, fill))
			held := true
			defer func() {
				if held {
					b.take(metadataStage, -fill)
				}
			}()
			if direct {
				r := testPoint(`{"__name__":"car","id":"new"}`, 0, 4)
				r.CRS = "EPSG:5070"
				require.NoError(t, s.Write(t.Context(), []Record{r}))
			} else {
				sendShape(t, h, &v2.Request{Batches: []*v2.Batch{spatialCar("new", 0, 4)}}, 204)
			}
			require.Positive(t, x.stats.pressure.Load())
			require.Equal(t, uint64(513), s.Snapshot().lsn)
			b.take(metadataStage, -fill)
			held = false
			awaitSpatial(t, s, "car", 513)
			require.NoError(t, h.ApplyOptions(spatialCarConfig("")))
			b.mu.Lock()
			reserved, receipts := b.spatialBytes, b.receipts
			b.mu.Unlock()
			require.Zero(t, reserved)
			require.Zero(t, receipts)
		})
	}
}

// Publication can expose part of a request. During a directory rebuild
// the visible LSN is also an independent count of these unique identities.
func TestSpatialGrowthWhileReading(t *testing.T) {
	o := parallelOptions("memory")
	o.MemoryBytes = 512 << 20
	s, err := Open(t.TempDir(), o)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	h, err := NewReceiver(s, spatialCarConfig("latest"))
	require.NoError(t, err)
	const fleets, n = 16, 128
	write := func(fleet int) {
		req := spatialFleet(n, 0)
		b := req.Batches[0]
		names := make([]string, n)
		for i := range names {
			names[i] = strconv.Itoa(fleet)
		}
		b.Labels = append(b.Labels, v2.Strings("fleet", names))
		sendShape(t, h, req, 204)
	}
	write(0)
	awaitSpatial(t, s, "car", n)
	var group errgroup.Group
	for i := range 3 {
		group.Go(func() error {
			for j := range 48 {
				v := s.Snapshot()
				q := h.NewQuery(v, DefaultQueryLimits())
				ms := metricMatchers("car")
				want := int(v.lsn)
				if i == 1 {
					ms = append(ms, labels.MustNewMatcher(labels.MatchEqual, "fleet", "0"))
					want = n
				}
				g, err := q.ReadFiltered(t.Context(), ms, 0, nil, spatialArea(0, float64(j%8+1)))
				if err != nil {
					return err
				}
				got := len(g.Observations) + len(g.zeroPoints)
				g.Release()
				if got != want {
					return fmt.Errorf("LSN %d yielded %d identities, expected %d", v.lsn, got, want)
				}
			}
			return nil
		})
	}
	for i := 1; i < fleets; i++ {
		write(i)
	}
	require.NoError(t, group.Wait())
	awaitSpatial(t, s, "car", n*fleets)
}
