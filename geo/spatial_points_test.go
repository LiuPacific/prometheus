// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"

	v2 "github.com/prometheus/prometheus/geo/writepb/v2"
	"github.com/prometheus/prometheus/model/labels"
)

// Repeated moves can change the head, middle or tail of a bucket. Use a
// direct scan of the final coordinates as the oracle, including points
// clamped to edge cells and selectors spanning only part of the directory.
func FuzzSpatialPointMovements(f *testing.F) {
	f.Add([]byte{0, 0, 0, 1, 0, 0, 0, 15, 15}, byte(0), byte(0), byte(15), byte(15))
	f.Add([]byte{255, 255, 255, 254, 255, 255, 255, 2, 2}, byte(255), byte(255), byte(255), byte(255))
	f.Add([]byte{100, 80, 70, 100, 16, 16, 100, 95, 70}, byte(80), byte(60), byte(96), byte(72))
	f.Fuzz(func(t *testing.T, moves []byte, x0, y0, x1, y1 byte) {
		const n = 256
		grid := newSpatialGrid(spatialBox{0, 0, 15, 15}, n)
		d := pointDirectory{
			grid: grid, heads: make([]uint32, grid.side*grid.side),
			links: make([]pointLink, n), keys: make([]pointChoice, n),
		}
		var positions [n]spatialBox
		var summary seriesSummary
		move := func(id int, x, y float64) {
			positions[id] = spatialBox{x, y, x, y}
			d.place(&spatialSeries{summary: &summary, slot: uint32(id + 1), latest: spatialRow{box: positions[id]}})
		}
		for i := range n {
			move(i, float64(i%16), float64(i/16))
		}
		coord := func(b byte) float64 { return float64(b%48) - 16 }
		for i := 0; i+2 < len(moves) && i < 3*1024; i += 3 {
			move(int(moves[i]), coord(moves[i+1]), coord(moves[i+2]))
		}
		ax, ay, bx, by := coord(x0), coord(y0), coord(x1), coord(y1)
		region := spatialBox{min(ax, bx), min(ay, by), max(ax, bx), max(ay, by)}
		for _, first := range []int{0, n / 2} {
			it := ObservationIterator{ctx: t.Context(), region: region, points: make([]pointChoice, n/2)}
			require.NoError(t, d.mark(&it, first))
			for i, k := range it.points {
				p := positions[first+i]
				if !it.broad && !k.check && region.overlaps(p) {
					t.Fatalf("missed slot %d at %v in %v", first+i, p, region)
				}
			}
		}
	})
}

func TestSpatialBroadSeriesPages(t *testing.T) {
	o := parallelOptions("wal")
	o.SeriesPages = true
	o.QueryCacheBytes = 24 << 20
	s, err := Open(t.TempDir(), o)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	h, err := NewReceiver(s, spatialCarConfig("latest"))
	require.NoError(t, err)
	const n = 256
	sendShape(t, h, spatialFleet(n, 0), 204)
	require.NoError(t, s.Drain(t.Context()))
	x := awaitSpatial(t, s, "car", n)
	old := s.Snapshot()
	check := func(v View, hi float64, count, reason int) float64 {
		t.Helper()
		ps, ms := spatialArea(-1, hi), metricMatchers("car")
		start := x.stats.selections[reason].Load()
		hits := testutil.ToFloat64(s.metrics.seriesHits)
		q := h.NewQuery(v, DefaultQueryLimits())
		got, err := q.ReadFiltered(t.Context(), ms, 10, nil, ps)
		require.NoError(t, err)
		hits = testutil.ToFloat64(s.metrics.seriesHits) - hits
		require.Equal(t, uint64(n), x.stats.selections[reason].Load()-start)
		require.Len(t, got.Observations, count)
		base := NewQuery(v, spatialCarConfig("").Metrics, DefaultQueryLimits())
		want, err := base.ReadFiltered(t.Context(), ms, 10, nil, ps)
		require.NoError(t, err)
		require.Equal(t, want.Observations, got.Observations)
		require.Equal(t, want.Diagnostics, got.Diagnostics)
		require.Equal(t, want.zeroPoints, got.zeroPoints)
		got.Release()
		want.Release()
		require.Equal(t, DefaultQueryLimits().MaxBytes, q.memoryLeft)
		return hits
	}
	check(old, 40, n, spatialBroad)
	awaitSeriesPages(t, s, n)
	require.Equal(t, float64(n), check(old, 40, n, spatialBroad))
	// The original bounds still fit, but one vehicle has moved outside.
	sendShape(t, h, &v2.Request{Batches: []*v2.Batch{spatialCar("V00000", 10, 200)}}, 204)
	awaitSpatial(t, s, "car", n)
	check(old, 40, n, spatialBroad)
	check(s.Snapshot(), 40, n-1, spatialBroad)
	check(s.Snapshot(), 5, 35, spatialUsed)
}

func TestSpatialPointLabelRanges(t *testing.T) {
	s, err := Open(t.TempDir(), parallelOptions("memory"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	opts := spatialCarConfig("latest")
	car := opts.Metrics["car"]
	car.IdentityLabels = []string{"fleet", "id"}
	opts.Metrics["car"] = car
	h, err := NewReceiver(s, opts)
	require.NoError(t, err)
	car.Indexes = nil
	base := map[string]MetricSchema{"car": car}
	const n = 128
	for _, fleet := range []string{"9", "10", "1"} {
		req := spatialFleet(n, 0)
		names := make([]string, n)
		for i := range names {
			names[i] = fleet
		}
		b := req.Batches[0]
		b.Labels = append(b.Labels, v2.Strings("fleet", names))
		sendShape(t, h, req, 204)
	}
	awaitSpatial(t, s, "car", 3*n)
	by := func(label, value string) *labels.Matcher {
		return labels.MustNewMatcher(labels.MatchEqual, label, value)
	}
	check := func(count int, ms ...*labels.Matcher) {
		t.Helper()
		m := append(metricMatchers("car"), ms...)
		v := s.Snapshot()
		q := h.NewQuery(v, DefaultQueryLimits())
		stage, err := q.PrepareSelection(t.Context(), m, 0, nil, spatialArea(0, 2))
		require.NoError(t, err)
		require.Len(t, stage.iterator.points, count)
		got, err := stage.Geometry()
		require.NoError(t, err)
		want, err := NewQuery(v, base, DefaultQueryLimits()).ReadFiltered(t.Context(), m, 0, nil, spatialArea(0, 2))
		require.NoError(t, err)
		require.Equal(t, want.Observations, got.Observations)
		require.Equal(t, want.Diagnostics, got.Diagnostics)
		require.Equal(t, want.zeroPoints, got.zeroPoints)
		got.Release()
		want.Release()
		require.Equal(t, DefaultQueryLimits().MaxBytes, q.memoryLeft)
	}
	for _, fleet := range []string{"1", "10", "9"} {
		check(n, by("fleet", fleet))
		check(0, by("fleet", fleet), by("id", "V00000"))
	}
	check(0, by("fleet", "missing"), by("id", "V00000"))
	check(0, by("id", "V00000"))
	check(0, labels.MustNewMatcher(labels.MatchRegexp, "fleet", "1|9"))
	check(0, by("fleet", "9"), by("fleet", "10"))
	limits := DefaultQueryLimits()
	limits.MaxSeries = n
	_, err = h.NewQuery(s.Snapshot(), limits).ReadFiltered(t.Context(), metricMatchers("car"), 0, nil, spatialArea(200, 201))
	require.ErrorIs(t, err, ErrQueryLimit)

	// Old or additional identities can break the apparent leading label
	// ordering. A rebuild must disable the range shortcut in that case.
	req := spatialFleet(1, 0)
	b := req.Batches[0]
	b.Labels = append(b.Labels, v2.Strings("area", []string{"foo"}), v2.Strings("fleet", []string{"9"}))
	sendShape(t, h, req, 204)
	awaitSpatial(t, s, "car", 3*n+1)
	check(0, by("fleet", "9"))
	check(0, by("fleet", "1"))
}

// Advance a metric explicitly to exercise the gap between publication
// or a clock tick and the worker's next catch-up, even on a single CPU.
type pausedCars struct {
	x *spatialIndex
	h *Receiver
}

func newPausedCars(t *testing.T, scope string) pausedCars {
	t.Helper()
	s, err := Open(t.TempDir(), parallelOptions("wal"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	h, err := NewReceiver(s, spatialCarConfig(""))
	require.NoError(t, err)
	schema := spatialCarConfig(scope).Metrics["car"]
	cfg := schema.Indexes.Spatial
	d, err := cfg.duration()
	require.NoError(t, err)
	x := &spatialIndex{
		store: s, name: "car", scope: cfg.Scope, schema: schema, kind: pointBody,
		window: d.Milliseconds(), ctx: t.Context(),
	}
	s.spatial.Store(&spatialIndexes{"car": x})
	t.Cleanup(func() {
		s.spatial.Store(nil)
		x.drop()
	})
	return pausedCars{x, h}
}

func (p pausedCars) check(t *testing.T, v View, at int64, reason int, count uint64) {
	t.Helper()
	ms, ps := metricMatchers("car"), spatialArea(0, 5)
	before := p.x.stats.selections[reason].Load()
	q := NewQuery(v, map[string]MetricSchema{"car": p.x.schema}, DefaultQueryLimits())
	got, err := q.ReadFiltered(t.Context(), ms, at, nil, ps)
	require.NoError(t, err)
	want, err := p.h.NewQuery(v, DefaultQueryLimits()).ReadFiltered(t.Context(), ms, at, nil, ps)
	require.NoError(t, err)
	require.Equal(t, want.Observations, got.Observations)
	require.Equal(t, want.Diagnostics, got.Diagnostics)
	require.Equal(t, want.zeroPoints, got.zeroPoints)
	require.Equal(t, count, p.x.stats.selections[reason].Load()-before)
	got.Release()
	want.Release()
	require.Equal(t, DefaultQueryLimits().MaxBytes, q.memoryLeft)
}

func TestSpatialLagAtPublication(t *testing.T) {
	p := newPausedCars(t, "latest")
	x, s, h := p.x, p.x.store, p.h
	const n = 128
	sendShape(t, h, spatialFleet(n, 0), 204)
	old := s.Snapshot()
	p.check(t, old, 10, spatialBuilding, n)
	require.NoError(t, x.catchUp())
	p.check(t, old, 10, spatialUsed, n)
	// One car leaves the view and a different car enters it.
	sendShape(t, h, &v2.Request{Batches: []*v2.Batch{
		spatialCar("V00000", 10, 200), spatialCar("V00010", 10, 2),
	}}, 204)
	v := s.Snapshot()
	require.False(t, x.ready(v))
	p.check(t, v, 10, spatialBehind, 2)
	p.check(t, old, 10, spatialUsed, n)
	require.NoError(t, x.catchUp())
	p.check(t, v, 10, spatialUsed, n)
	p.check(t, old, 10, spatialSnapshot, 2)
	p.check(t, v, 0, spatialOutside, 2)

	// A new identity needs the full directory before it can be pruned.
	sendShape(t, h, &v2.Request{Batches: []*v2.Batch{spatialCar("new", 20, 3)}}, 204)
	p.check(t, s.Snapshot(), 20, spatialBehind, 1)
	require.NoError(t, x.catchUp())
	p.check(t, s.Snapshot(), 20, spatialUsed, n+1)
}

// None of these clock changes publish a new LSN. At the exact boundary
// an earlier in-area location must never hide a later departure, or vice versa.
func TestSpatialClockAndSnapshotLag(t *testing.T) {
	p := newPausedCars(t, "100ms")
	x, s := p.x, p.x.store
	var now atomic.Int64
	now.Store(1000)
	s.spatialClock = now.Load
	sendShape(t, p.h, &v2.Request{Batches: []*v2.Batch{
		spatialCar("A", 900, 1), spatialCar("A", 999, 2), spatialCar("A", 1000, 20),
		spatialCar("A", 1001, 3), spatialCar("A", 1100, 4), spatialCar("A", 1101, 30),
	}}, 204)
	before := s.Snapshot()
	require.NoError(t, x.catchUp())
	require.True(t, x.ready(before))
	p.check(t, before, 900, spatialUsed, 1)
	p.check(t, before, 1000, spatialUsed, 1)
	p.check(t, before, 1001, spatialOutside, 1)

	now.Store(1001)
	entered := s.Snapshot()
	require.False(t, x.ready(entered))
	p.check(t, entered, 1001, spatialOutside, 1)
	require.NoError(t, x.catchUp())
	p.check(t, entered, 1001, spatialUsed, 1)
	p.check(t, before, 900, spatialOutside, 1)

	now.Store(1101)
	left := s.Snapshot()
	p.check(t, left, 1101, spatialOutside, 1)
	require.NoError(t, x.catchUp())
	p.check(t, left, 1101, spatialUsed, 1)
	p.check(t, entered, 1001, spatialUsed, 1)
	p.check(t, before, 1000, spatialOutside, 1)

	now.Store(999)
	rewound := s.Snapshot()
	require.False(t, x.ready(rewound))
	p.check(t, rewound, 999, spatialOutside, 1)
	require.NoError(t, x.catchUp())
	p.check(t, rewound, 999, spatialUsed, 1)
	p.check(t, before, 1000, spatialOutside, 1)
	p.check(t, left, 1101, spatialOutside, 1)
}

// A frozen reader may have to pass both the in-memory tail and many
// historical pages before it encounters its last visible observation.
func TestSpatialSnapshotHistoryBudgets(t *testing.T) {
	p := newPausedCars(t, "all")
	x, s := p.x, p.x.store
	sendShape(t, p.h, &v2.Request{Batches: []*v2.Batch{spatialCar("A", 0, 1)}}, 204)
	old := s.Snapshot()
	const at = 3 * spatialPageRows
	in := new(v2.Request)
	for i := range at {
		in.Batches = append(in.Batches, spatialCar("A", int64(i+1), 20))
	}
	sendShape(t, p.h, in, 204)
	require.NoError(t, x.catchUp())
	require.Equal(t, int64(at*spatialPointWidth), x.diskBytes)
	for _, tc := range []struct {
		observations, bytes int
		failure             string
	}{
		{1, 1 << 20, "spatial observation candidates"},
		{at, 1 << 20, "observation candidates"},
		{at + 1, 1024, "live bytes"},
		{at + 1, at * spatialPointWidth, "spatial index bytes"},
		{at + 1, 1 << 20, ""},
	} {
		limits := DefaultQueryLimits()
		limits.MaxObservations, limits.MaxBytes = tc.observations, tc.bytes
		q := NewQuery(old, map[string]MetricSchema{"car": x.schema}, limits)
		g, err := q.ReadFiltered(t.Context(), metricMatchers("car"), at, nil, spatialArea(0, 5))
		if tc.failure != "" {
			require.ErrorIs(t, err, ErrQueryLimit)
			require.ErrorIs(t, err, queryLimitError(tc.failure))
			require.Nil(t, g)
		} else {
			require.NoError(t, err)
			require.Len(t, g.Observations, 1)
			require.Zero(t, g.Observations[0].Time)
			require.Zero(t, q.left.MaxObservations)
			g.Release()
		}
		require.Equal(t, limits.MaxBytes, q.memoryLeft)
		require.True(t, x.ready(s.Snapshot()))
	}
	p.check(t, s.Snapshot(), at, spatialUsed, 1)
}
