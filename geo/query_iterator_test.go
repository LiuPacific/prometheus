// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo/geotest"
)

func TestObservationIteratorPreparationAndConsumption(t *testing.T) {
	s, err := Open(t.TempDir(), DefaultStoreOptions())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	cfg, input := receiverFixture()
	h, err := NewReceiver(s, cfg)
	require.NoError(t, err)
	scan := input.Series[0].Observations[0].GetMultipoint()
	scan.Points = nil
	for _, v := range []float64{0.60, 0.95, 0.91} {
		scan.Points = append(scan.Points, &geotest.Point{
			X: proto.Float64(0), Y: proto.Float64(0),
			Attrs: map[string]*geotest.Attribute{"confidence": attributeNumber(v)},
		})
	}
	postStoreObservations(t, h, input.Series[0], 204)

	for _, mode := range []string{"prepare-only", "consume", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			limits := DefaultQueryLimits()
			q := NewQuery(s.Snapshot(), h.QuerySchemas(), limits)
			it, err := q.Select(ctx, metricMatchers("fire_hotspots"), 0, proto.Int64(0))
			require.NoError(t, err)
			t.Cleanup(it.Close)
			require.Equal(t, limits.MaxObservations, q.left.MaxObservations)
			require.Equal(t, limits.MaxMembers, q.left.MaxMembers)
			switch mode {
			case "consume":
				require.True(t, it.Next())
				count, visited := 0, 0
				points := it.At().Points()
				for points.Next() {
					v, ok := points.At().Number("confidence")
					require.True(t, ok)
					visited++
					if v >= 0.9 {
						count++
					}
				}
				require.Equal(t, 3, visited)
				require.Equal(t, 2, count)
				require.False(t, it.Next())
				require.NoError(t, it.Err())
			case "cancel":
				require.True(t, it.Next())
				cancel()
				require.False(t, it.Next())
				require.ErrorIs(t, it.Err(), context.Canceled)
			}
			it.Close()
			it.Close()
			require.False(t, it.Next())
			require.Equal(t, limits.MaxBytes, q.memoryLeft)
			require.Zero(t, q.readBuffers)
		})
	}
	// Run the same input through the evaluator, including the known empty scan
	// at time 1 and the expired scan at time 2.
	for _, tc := range []struct {
		at   int64
		want []float64
	}{{0, []float64{2}}, {1, []float64{0}}, {2, nil}} {
		q := NewQuery(s.Snapshot(), h.QuerySchemas(), DefaultQueryLimits())
		stage, err := q.PrepareSelection(t.Context(), metricMatchers("fire_hotspots"), tc.at, proto.Int64(0),
			[]Predicate{{Op: "geo_attr_ge", Field: "confidence", Number: 0.9}})
		require.NoError(t, err)
		t.Cleanup(stage.Close)
		values, err := stage.Projected(nil, 1)
		require.NoError(t, err)
		require.Len(t, values, len(tc.want))
		for i, value := range values {
			require.Equal(t, tc.want[i], value.Value)
		}
		q.ReleaseSamples(values)
		stage.Close()
		require.Equal(t, DefaultQueryLimits().MaxBytes, q.memoryLeft)
	}
}

func TestObservationIteratorAcrossFlush(t *testing.T) {
	opts := DefaultStoreOptions()
	opts.Durability = "memory"
	opts.FlushInterval = time.Hour
	s, err := Open(t.TempDir(), opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	cfg, _ := receiverFixture()
	h, err := NewReceiver(s, cfg)
	require.NoError(t, err)
	write := func(id string, ts int64, x float64) {
		series := vehicleSeries(ts, x)
		series.Labels["vehicle"] = id
		postStoreObservations(t, h, series, 204)
	}
	write("A", 10, 1)
	write("B", 10, 2)
	q := NewQuery(s.Snapshot(), h.QuerySchemas(), DefaultQueryLimits())
	it, err := q.Select(t.Context(), metricMatchers("vehicle_position"), 20, proto.Int64(100))
	require.NoError(t, err)
	t.Cleanup(it.Close)
	require.True(t, it.Next())
	first := it.At()
	require.Equal(t, "A", first.Labels.Get("vehicle"))
	write("B", 12, 3)
	write("C", geoWindowWidth, 4)
	require.Eventually(t, func() bool { return s.budget.snapshot()[retiredStage].held > 0 }, 5*time.Second, time.Millisecond)
	points := first.Points()
	require.True(t, points.Next())
	require.Equal(t, 1., points.At().X)
	require.True(t, it.Next())
	require.Equal(t, "B", it.At().Labels.Get("vehicle"))
	require.Equal(t, int64(10), it.At().Time)
	points = it.At().Points()
	require.True(t, points.Next())
	require.Equal(t, 2., points.At().X)
	require.Zero(t, s.budget.snapshot()[retiredStage].owned)
	it.Close()
	require.Zero(t, s.budget.snapshot()[retiredStage].held)
	require.False(t, it.Next())
	require.NoError(t, it.Err())
	require.Equal(t, DefaultQueryLimits().MaxBytes, q.memoryLeft)
}

func TestObservationIteratorDeferredDiskReadAndCleanup(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultStoreOptions()
	s, err := Open(dir, opts)
	require.NoError(t, err)
	cfg, _ := receiverFixture()
	h, err := NewReceiver(s, cfg)
	require.NoError(t, err)
	postStoreObservations(t, h, vehicleSeries(10, 1), 204)
	require.NoError(t, s.Close())
	s, err = Open(dir, opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	q := NewQuery(s.Snapshot(), h.QuerySchemas(), DefaultQueryLimits())
	selector := metricMatchers("vehicle_position")
	age := int64(0)

	// Decode the same row using two cursors advanced sequentially. Each
	// cursor owns its reservation until its own Close or next Next.
	first, err := q.Select(t.Context(), selector, 10, &age)
	require.NoError(t, err)
	t.Cleanup(first.Close)
	require.True(t, first.Next())
	one := q.memoryLeft
	second, err := q.Select(t.Context(), selector, 10, &age)
	require.NoError(t, err)
	t.Cleanup(second.Close)
	require.True(t, second.Next())
	require.Less(t, q.memoryLeft, one)
	first.Close()
	require.Equal(t, one, q.memoryLeft)
	points := second.At().Points()
	require.True(t, points.Next())
	require.Equal(t, 1., points.At().X)
	second.Close()
	require.Equal(t, DefaultQueryLimits().MaxBytes, q.memoryLeft)

	// Inject a failure only in the body reader. Preparation must still succeed.
	s.log = forbiddenBodyReads{s.log}
	failed, err := q.Select(t.Context(), selector, 10, &age)
	require.NoError(t, err)
	t.Cleanup(failed.Close)
	require.False(t, failed.Next())
	require.ErrorContains(t, failed.Err(), "unexpected disk body read")
	require.Equal(t, DefaultQueryLimits().MaxBytes, q.memoryLeft)

	closing, err := q.Select(t.Context(), selector, 10, &age)
	require.NoError(t, err)
	t.Cleanup(closing.Close)
	require.NoError(t, s.Close())
	require.False(t, closing.Next())
	require.ErrorIs(t, closing.Err(), errClosed)
	require.Equal(t, DefaultQueryLimits().MaxBytes, q.memoryLeft)
}

// Time selection and body loading together. The last observation in this
// series is newer than the historical lookups, even after a reopen.
func BenchmarkHistoricalRead(b *testing.B) {
	opts := testOptions("memory")
	dir := b.TempDir()
	s, err := Open(dir, opts)
	require.NoError(b, err)
	const name = "selected"
	for part := range 8 {
		rows := make([]Record, 0, 16*128)
		for j := range 16 {
			at := int64(part*16+j) * 2
			for i := range 127 {
				rows = append(rows, testPoint(strconv.Itoa(i), at, float64(i)))
			}
			rows = append(rows, testPoint(name, at, float64(at)))
		}
		require.NoError(b, s.Write(b.Context(), rows))
		require.NoError(b, s.Drain(b.Context()))
	}
	require.NoError(b, s.Close())
	s, err = Open(dir, opts)
	require.NoError(b, err)
	defer func() { require.NoError(b, s.Close()) }()
	view := s.Snapshot()
	for _, tc := range []struct {
		name      string
		time, age int64
	}{
		{"exact", 66, 20},
		{"before", 67, 20},
		{"stale", 67, 0},
		{"latest", 254, 20},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			ctx := b.Context()
			for b.Loop() {
				it := ObservationIterator{ctx: ctx, query: NewQuery(view, nil, DefaultQueryLimits()), atMS: tc.time, maxAgeMS: tc.age}
				r, err := it.loadCandidate(observationCandidate{name: name}, MetricSchema{})
				if err != nil || it.current.Time != tc.time&^1 || (r.native == nil) != (tc.name == "stale") {
					b.Fatalf("row at %d: %v", it.current.Time, err)
				}
			}
		})
	}
}

type observedBodyReads struct {
	logBackend
	reads, pinned int
}

func (o *observedBodyReads) readQueryRecord(ctx context.Context, n uint64, q *Query, v *mappedChunk) (Record, int, error) {
	o.reads++
	if v != nil {
		o.pinned++
	}
	return o.logBackend.readQueryRecord(ctx, n, q, v)
}

func TestHistoricalReadUsesPinnedPart(t *testing.T) {
	opts := testOptions("memory")
	s, err := Open(t.TempDir(), opts)
	require.NoError(t, err)
	defer s.Close()
	const series = `{"__name__":"track"}`
	schemas := map[string]MetricSchema{"track": {Geometry: "point"}}
	require.NoError(t, s.Write(t.Context(), []Record{testPoint(series, 5, 1), testPoint(series, 20, 2)}))
	old := s.Snapshot()
	require.NoError(t, s.Write(t.Context(), []Record{testPoint(series, 15, 3)}))
	now := s.Snapshot()
	require.NoError(t, s.Drain(t.Context()))
	backend := &observedBodyReads{logBackend: s.log}
	s.log = backend
	for _, tc := range []struct {
		name              string
		view              View
		at, age, wantTime int64
		wantX             float64
		reads, pins       int
	}{
		{"old_snapshot", old, 15, 10, 5, 1, 1, 0},
		{"backfilled", now, 15, 0, 15, 3, 1, 1},
		{"closest", now, 16, 1, 15, 3, 1, 0},
		{"stale", now, 16, 0, 15, 0, 0, 0},
		{"summary", now, 20, 0, 20, 2, 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backend.reads, backend.pinned = 0, 0
			q := NewQuery(tc.view, schemas, DefaultQueryLimits())
			it, err := q.Select(t.Context(), metricMatchers("track"), tc.at, &tc.age)
			require.NoError(t, err)
			defer it.Close()
			require.Zero(t, backend.reads)
			require.True(t, it.Next(), "%v", it.Err())
			require.Equal(t, tc.wantTime, it.At().Time)
			if tc.reads == 0 {
				require.Equal(t, "stale", it.At().Status)
			} else {
				points := it.At().Points()
				require.True(t, points.Next())
				require.Equal(t, tc.wantX, points.At().X)
			}
			require.Equal(t, tc.reads, backend.reads)
			require.Equal(t, tc.pins, backend.pinned)
			it.Close()
			require.Equal(t, DefaultQueryLimits().MaxBytes, q.memoryLeft)
		})
	}

	// The exact-match path must still use the body reader and charge
	// normal projection limits. An error must release the catalog pin.
	s.log = forbiddenBodyReads{s.log}
	q := NewQuery(now, schemas, DefaultQueryLimits())
	it, err := q.Select(t.Context(), metricMatchers("track"), 15, proto.Int64(0))
	require.NoError(t, err)
	require.False(t, it.Next())
	require.ErrorContains(t, it.Err(), "unexpected disk body read")
	require.Equal(t, DefaultQueryLimits().MaxBytes, q.memoryLeft)
	s.log = backend
	q = NewQuery(now, schemas, DefaultQueryLimits())
	it, err = q.Select(t.Context(), metricMatchers("track"), 15, proto.Int64(0))
	require.NoError(t, err)
	q.left.MaxBytes = 0
	require.False(t, it.Next())
	require.ErrorIs(t, it.Err(), ErrQueryLimit)
	require.Equal(t, DefaultQueryLimits().MaxBytes, q.memoryLeft)
	require.NoError(t, s.Close())
}

// Seek an observation in the middle of a series spread over many windows.
// Exact matches and observations in gaps both need only one candidate.
func BenchmarkHistoricalWindows(b *testing.B) {
	opts := testOptions("memory")
	dir := b.TempDir()
	s, err := Open(dir, opts)
	require.NoError(b, err)
	const name = "track"
	var rows []Record
	for i := int64(-16); i < 16; i++ {
		rows = append(rows, testPoint(name, i*geoWindowWidth, float64(i)))
	}
	require.NoError(b, s.Write(b.Context(), rows))
	require.NoError(b, s.Close())
	s, err = Open(dir, opts)
	require.NoError(b, err)
	defer func() { require.NoError(b, s.Close()) }()
	view := s.Snapshot()
	for _, tc := range []struct {
		name string
		at   int64
	}{
		{"exact", 0}, {"gap", geoWindowWidth - 1},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			ctx := b.Context()
			for b.Loop() {
				q := NewQuery(view, nil, DefaultQueryLimits())
				r, err := q.latest(ctx, name, tc.at)
				if err != nil || r.time != 0 || r.lsn != 17 {
					b.Fatalf("got (%d, %d): %v", r.time, r.lsn, err)
				}
			}
		})
	}
}
