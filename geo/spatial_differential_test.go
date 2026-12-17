// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"math/rand/v2"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo/geotest"
	readv1 "github.com/prometheus/prometheus/geo/readpb/v1"
	v2 "github.com/prometheus/prometheus/geo/writepb/v2"
	"github.com/prometheus/prometheus/model/labels"
)

// Backfills straddle page boundaries, the sliding window and a frozen
// view. Compare both the JSON-facing geometry and fused numeric paths
// with unindexed reads from the very same published prefix.
func TestSpatialTemporalDifferential(t *testing.T) {
	opts := parallelOptions("wal")
	opts.MemoryBytes = 512 << 20
	s, err := Open(t.TempDir(), opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	const now, n, steps = 1000, 96, 84
	s.spatialClock = func() int64 { return now }
	h, err := NewReceiver(s, spatialCarConfig("all"))
	require.NoError(t, err)
	rng := rand.New(rand.NewPCG(20261216, 33))
	times := rng.Perm(steps)
	var views []View
	for start := 0; start < steps; start += steps / 3 {
		req := new(v2.Request)
		for _, i := range times[start : start+steps/3] {
			b := spatialFleet(n, now-80+int64(i)).Batches[0]
			for j := range n {
				b.X[j], b.Y[j] = float64(rng.IntN(30)-10), float64(rng.IntN(30)-10)
			}
			if i%3 == 0 {
				b.PointAttrs = nil
			}
			req.Batches = append(req.Batches, b)
		}
		sendShape(t, h, req, 204)
		views = append(views, s.Snapshot())
	}
	awaitSpatial(t, s, "car", n*steps)
	require.NoError(t, s.Drain(t.Context()))
	base := spatialCarConfig("")
	limits := DefaultQueryLimits()
	for _, tc := range []struct {
		scope string
		rows  uint64
	}{
		{"all", steps * n}, {"latest", n}, {"50ms", 51 * n},
	} {
		t.Run(tc.scope, func(t *testing.T) {
			require.NoError(t, h.ApplyOptions(spatialCarConfig(tc.scope)))
			x := awaitSpatial(t, s, "car", tc.rows)
			for i := range 72 {
				view := views[i%len(views)]
				at := int64(now - 90 + rng.IntN(115))
				if i == 2 {
					at = now
				}
				age := int64(rng.IntN(20))
				lo := float64(rng.IntN(30) - 12)
				filters := spatialArea(lo, lo+float64(rng.IntN(16)+1))
				speed := Predicate{Op: "geo_attr_ge", Field: "speed", Number: float64(rng.IntN(n))}
				switch i % 4 {
				case 1:
					filters = append(filters, speed)
				case 2:
					filters = append([]Predicate{speed}, filters...)
				case 3:
					filters = append(filters, spatialArea(-5, 10)...)
				}
				ms := metricMatchers("car")
				if i%5 == 1 {
					ms = append(ms, labels.MustNewMatcher(labels.MatchRegexp, "id", "V0000[123]"))
				}
				if i%5 == 2 {
					ms = append(ms, labels.MustNewMatcher(labels.MatchEqual, "id", "V00023"))
				}
				a, b := h.NewQuery(view, limits), NewQuery(view, base.Metrics, limits)
				got, err := a.ReadFiltered(t.Context(), ms, at, &age, filters)
				require.NoError(t, err)
				want, err := b.ReadFiltered(t.Context(), ms, at, &age, filters)
				require.NoError(t, err)
				require.Equal(t, want.Observations, got.Observations, "query %d at %d LSN %d", i, at, view.lsn)
				require.Equal(t, want.Diagnostics, got.Diagnostics)
				require.Equal(t, want.zeroPoints, got.zeroPoints)
				got.Release()
				want.Release()
				var field *string
				if i%2 == 1 {
					field = proto.String("speed")
				}
				left, err := a.ReadProjected(t.Context(), ms, at, &age, filters, field, n)
				require.NoError(t, err)
				right, err := b.ReadProjected(t.Context(), ms, at, &age, filters, field, n)
				require.NoError(t, err)
				require.Equal(t, right, left)
				a.ReleaseSamples(left)
				b.ReleaseSamples(right)
				require.Equal(t, limits.MaxBytes, a.memoryLeft)
				require.Equal(t, limits.MaxBytes, b.memoryLeft)
			}
			require.Positive(t, x.stats.selections[spatialUsed].Load())
		})
	}
}

// Lookup v1 must keep its non-spatial, per-step semantics even when the
// same metric is indexed. Reuse one reader across projections, a late
// arrival, an immutable view, a flush and all three configuration changes.
func TestSpatialLookup(t *testing.T) {
	s, err := Open(t.TempDir(), parallelOptions("wal"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	s.spatialClock = func() int64 { return 2 }
	base, data := receiverFixture()
	h, err := NewReceiver(s, base)
	require.NoError(t, err)
	postStoreObservations(t, h, data.Series[0], 204)
	postStoreObservations(t, h, vehicleSeries(0, 3), 204)
	postStoreObservations(t, h, vehicleSeries(2, 7), 204)
	old := s.Snapshot()
	postStoreObservations(t, h, vehicleSeries(1, 5), 204)
	require.NoError(t, s.Drain(t.Context()))
	var buf LookupBuffer
	for _, scope := range []string{"latest", "30m", "all"} {
		cfg, _ := receiverFixture()
		for name, schema := range cfg.Metrics {
			schema.Indexes = spatialConfig(scope)
			cfg.Metrics[name] = schema
		}
		require.NoError(t, h.ApplyOptions(cfg))
		n := uint64(1)
		if scope != "latest" {
			n = 3
		}
		awaitSpatial(t, s, "vehicle_position", n)
		awaitSpatial(t, s, "fire_hotspots", min(n, 2))
		for _, view := range []View{old, s.Snapshot()} {
			for _, req := range []*readv1.LookupRequest{
				{Metric: "vehicle_position", Label: "vehicle", Values: []string{"A"}},
				{Metric: "fire_hotspots", Label: "region", Values: []string{"forest_17", "unknown", "forest_17"}},
			} {
				req.StartMs, req.Steps, req.StepMs, req.MaxAgeMs = -1, 5, 1, proto.Int64(0)
				for _, proj := range []*readv1.Count{nil, {}} {
					req.Count = proj
					q := NewQuery(view, base.Metrics, DefaultQueryLimits())
					want := decodeLookup(t, q, req)
					got := decodeBufferedLookup(t, h.NewQuery(view, DefaultQueryLimits()), req, &buf)
					require.Len(t, want, 5)
					require.Len(t, got, len(want))
					for i, row := range want {
						require.True(t, proto.Equal(row, got[i]), "%s %s step %d, want %v, got %v", scope, req.Metric, i, row, got[i])
					}
				}
			}
		}
	}
}

// The only conflicting field lives on a page outside the selected
// rectangle. A replacement declaration must still surface its error.
func TestSpatialSkippedPageSchemaConflict(t *testing.T) {
	cfg, in := receiverFixture()
	series := in.Series[0]
	series.Observations = series.Observations[:1]
	scan := series.Observations[0].GetMultipoint()
	scan.Points = nil
	for i := range 5 * scanPageMembers {
		p := &geotest.Point{X: proto.Float64(50), Y: proto.Float64(50)}
		if i == 0 {
			p.X, p.Y = proto.Float64(5), proto.Float64(5)
		}
		if i == 3*scanPageMembers {
			p.Attrs = map[string]*geotest.Attribute{"confidence": attributeNumber(.95)}
		}
		scan.Points = append(scan.Points, p)
	}
	s, err := Open(t.TempDir(), parallelOptions("memory"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	s.spatialClock = func() int64 { return 1 }
	h, err := NewReceiver(s, cfg)
	require.NoError(t, err)
	postStoreObservations(t, h, series, 204)
	require.NoError(t, s.Drain(t.Context()))
	schema := cfg.Metrics["fire_hotspots"]
	delete(schema.PointAttributes, "confidence")
	for _, scope := range []string{"", "latest", "30m", "all"} {
		schema.Indexes = spatialConfig(scope)
		cfg.Metrics["fire_hotspots"] = schema
		require.NoError(t, h.ApplyOptions(cfg))
		if scope != "" {
			awaitSpatial(t, s, "fire_hotspots", 1)
		}
		q := h.NewQuery(s.Snapshot(), DefaultQueryLimits())
		g, err := q.ReadFiltered(t.Context(), metricMatchers("fire_hotspots"), 0, proto.Int64(0), spatialArea(0, 10))
		require.Nil(t, g)
		require.ErrorIs(t, err, ErrQuery, scope)
		require.ErrorContains(t, err, "confidence")
		require.Equal(t, DefaultQueryLimits().MaxBytes, q.memoryLeft)
	}
}

// A history page may refer to any of many on-disk member grids. Exercise
// overlapping time ranges, partial final pages and a damaged grid payload.
func TestSpatialHistoricalScanGrids(t *testing.T) {
	s, err := Open(t.TempDir(), parallelOptions("wal"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	cfg := spatialCarConfig("")
	schema := cfg.Metrics["car"]
	schema.Geometry = "multipoint"
	cfg.Metrics["car"] = schema
	h, err := NewReceiver(s, cfg)
	require.NoError(t, err)
	const n, versions = scanPageMembers*3 + 13, 2*spatialPageRows + 3
	order := rand.New(rand.NewPCG(33, 2)).Perm(versions)
	in := new(v2.Request)
	for _, step := range order {
		b := spatialCar("sat", int64(step), 0)
		b.Geometry, b.Offsets = v2.Geometry_MULTIPOINT, []uint32{0, n}
		b.X, b.Y = make([]float64, n), make([]float64, n)
		speeds := make([]float64, n)
		for i := range n {
			b.X[i], b.Y[i] = float64((i*17+step)%32), float64((i/32+step)%24)
			speeds[i] = float64(i + step*n)
		}
		b.PointAttrs = []*v2.Column{v2.Numbers("speed", speeds)}
		in.Batches = append(in.Batches, b)
	}
	sendShape(t, h, in, 204)
	require.NoError(t, s.Drain(t.Context()))
	base := map[string]MetricSchema{"car": schema}
	schema.Indexes = spatialConfig("all")
	cfg.Metrics["car"] = schema
	require.NoError(t, h.ApplyOptions(cfg))
	x := awaitSpatial(t, s, "car", versions)
	v := s.Snapshot()
	// A historical grid needs room for the checksummed bytes and decoded
	// ordinals. A short query budget must not invalidate the file.
	limits := DefaultQueryLimits()
	limits.MaxBytes = 4096
	short := h.NewQuery(v, limits)
	g, err := short.ReadFiltered(t.Context(), metricMatchers("car"), int64(order[versions-1]), nil, spatialArea(0, 4))
	require.ErrorIs(t, err, queryLimitError("live bytes"))
	require.Nil(t, g)
	require.Equal(t, limits.MaxBytes, short.memoryLeft)
	require.False(t, x.invalid.Load())
	check := func(at int64) {
		t.Helper()
		ms, ps := metricMatchers("car"), spatialArea(0, 4)
		q := h.NewQuery(v, DefaultQueryLimits())
		got, err := q.ReadFiltered(t.Context(), ms, at, nil, ps)
		require.NoError(t, err)
		want, err := NewQuery(v, base, DefaultQueryLimits()).ReadFiltered(t.Context(), ms, at, nil, ps)
		require.NoError(t, err)
		require.Len(t, want.Observations, 1)
		require.NotEmpty(t, want.Observations[0].Points)
		require.Equal(t, want.Observations, got.Observations)
		got.Release()
		want.Release()
		require.Equal(t, DefaultQueryLimits().MaxBytes, q.memoryLeft)
	}
	for i := range versions {
		check(int64(i))
	}
	require.Equal(t, uint64(versions), x.stats.selections[spatialUsed].Load())
	// The first word of the first grid is an offset of zero. Keep the
	// file length intact so only its checksum can detect this change.
	x.mu.Lock()
	_, err = x.file.WriteAt([]byte{1}, 0)
	x.mu.Unlock()
	require.NoError(t, err)
	check(int64(order[0]))
	require.Equal(t, uint64(1), x.stats.selections[spatialDamaged].Load())
	require.Eventually(t, func() bool { return x.stats.faults.Load() > 0 }, 3*time.Second, time.Millisecond)
	awaitSpatial(t, s, "car", versions)
	check(int64(order[0]))
	require.Equal(t, uint64(versions+1), x.stats.selections[spatialUsed].Load())
}
