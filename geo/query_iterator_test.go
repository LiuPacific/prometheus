// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo/writepb"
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
		scan.Points = append(scan.Points, &writepb.Point{
			X: proto.Float64(0), Y: proto.Float64(0),
			Attrs: Attributes{"confidence": attributeNumber(v)},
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
	require.Eventually(t, func() bool { return s.retiredBytes.Load() > 0 }, 5*time.Second, time.Millisecond)
	points := first.Points()
	require.True(t, points.Next())
	require.Equal(t, 1., points.At().X)
	require.True(t, it.Next())
	require.Equal(t, "B", it.At().Labels.Get("vehicle"))
	require.Equal(t, int64(10), it.At().Time)
	points = it.At().Points()
	require.True(t, points.Next())
	require.Equal(t, 2., points.At().X)
	require.Zero(t, s.retiredBytes.Load())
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

func TestObservationIteratorReadsLegacyBlock(t *testing.T) {
	dir := t.TempDir()
	legacy, err := openDisk(dir, func(uint64, Record) error { return nil })
	require.NoError(t, err)
	require.NoError(t, legacy.appendGroup(1, storageRecords(t)))
	require.NoError(t, legacy.seal(3))
	require.NoError(t, legacy.close())

	s, err := Open(dir, DefaultStoreOptions())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	attrs := map[string]string{"empty": "string", "zero": "float64"}
	schemas := map[string]MetricSchema{"p1": {Geometry: "multipoint", ObservationAttributes: attrs, PointAttributes: attrs}}
	q := NewQuery(s.Snapshot(), schemas, DefaultQueryLimits())
	it, err := q.Select(t.Context(), metricMatchers("p1"), 101, proto.Int64(0))
	require.NoError(t, err)
	t.Cleanup(it.Close)
	require.True(t, it.Next())
	require.NoError(t, s.Close())
	// The iterator owns the decoded row even after the underlying block was closed.
	row := it.At()
	text, ok := row.Text("empty")
	require.True(t, ok)
	require.Empty(t, text)
	cursor := row.Points()
	seen, withZero := 0, 0
	for cursor.Next() {
		seen++
		if n, ok := cursor.At().Number("zero"); ok {
			require.Zero(t, n)
			withZero++
		}
	}
	require.Equal(t, 24, seen)
	require.Equal(t, 1, withZero)
	require.False(t, it.Next())
	require.NoError(t, it.Err())
	require.Equal(t, DefaultQueryLimits().MaxBytes, q.memoryLeft)
}
