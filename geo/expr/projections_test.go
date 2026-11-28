// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package expr

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo"
	"github.com/prometheus/prometheus/geo/plan"
	"github.com/prometheus/prometheus/geo/writepb"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/promql/promqltest"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/util/annotations"
)

func geoEngineOptions() promql.EngineOpts {
	return promql.EngineOpts{
		Parser:     parser.NewParser(parser.Options{}),
		MaxSamples: 100, Timeout: 10 * time.Second, EnableAtModifier: true, EnableNegativeOffset: true,
	}
}

func TestGeoProjectionStepTimes(t *testing.T) {
	for _, tc := range []struct {
		name, expr string
		refs       []int64
		values     []float64
	}{
		{"offset", "geo_count(geo_latest(fire offset 2s, 10m))", []int64{98000, 108000, 118000}, []float64{98, 108, 118}},
		{"negative offset", "geo_count(geo_latest(fire offset -1s, 10m))", []int64{101000, 111000, 121000}, []float64{101, 111, 121}},
		{"fixed end", "geo_count_over_time(geo_raw(fire[30s] @ end() offset 2s))", []int64{118000}, []float64{118, 118, 118}},
		{"fixed subquery", "sum_over_time(geo_count(geo_latest(fire offset 2s, 5m))[20s:10s] @ start())", []int64{88000, 98000}, []float64{186, 186, 186}},
		{"rolling subquery", "sum_over_time(geo_count(geo_latest(fire, 5m))[20s:10s])", []int64{90000, 100000, 110000, 120000}, []float64{190, 210, 230}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := geoEngineOptions()
			var snapshots int
			var refs []int64
			provider := projectionProvider{open: func() countReader {
				snapshots++
				return countFunc(func(_ context.Context, _ *plan.Expr, ref int64) ([]geo.Count, error) {
					refs = append(refs, ref)
					return []geo.Count{{Labels: labels.FromStrings("region", "forest"), Value: float64(ref) / 1000}}, nil
				})
			}}
			engine := newProjectionTestEngine(t, opts, provider)
			// No native querier is needed for a purely spatial branch.
			q, err := engine.NewRangeQuery(t.Context(), nil, nil, tc.expr, time.Unix(100, 0), time.Unix(120, 0), 10*time.Second)
			require.NoError(t, err)
			defer q.Close()
			mat, err := q.Exec(t.Context()).Matrix()
			require.NoError(t, err)
			require.Equal(t, 1, snapshots)
			require.Equal(t, tc.refs, refs)
			require.Len(t, mat, 1)
			var points []promql.FPoint
			for i, v := range tc.values {
				points = append(points, promql.FPoint{T: 100000 + 10000*int64(i), F: v})
			}
			require.Equal(t, points, mat[0].Floats)
		})
	}
}

func TestGeoProjectionMixedSources(t *testing.T) {
	opts := geoEngineOptions()
	var snapshots, geoReads, nativeReads int
	provider := projectionProvider{open: func() countReader {
		snapshots++
		return countFunc(func(_ context.Context, _ *plan.Expr, ms int64) ([]geo.Count, error) {
			geoReads++
			require.Zero(t, ms)
			return []geo.Count{{Labels: labels.FromStrings("region", "forest"), Value: 2}}, nil
		})
	}}
	engine := newProjectionTestEngine(t, opts, provider)
	source := storage.QueryableFunc(func(mint, maxt int64) (storage.Querier, error) {
		require.Equal(t, int64(3300001), mint)
		require.Equal(t, int64(3600000), maxt)
		return &storage.MockQuerier{SelectMockFunction: func(_ bool, _ *storage.SelectHints, _ ...*labels.Matcher) storage.SeriesSet {
			nativeReads++
			return &singleSeriesSet{series: storage.NewListSeries(labels.FromStrings("__name__", "fire", "region", "forest"), chunks.GenerateSamples(3600000, 1))}
		}}, nil
	})
	q, err := engine.NewInstantQuery(t.Context(), source, nil, `sum by (region) (geo_count(geo_latest(fire @ 0, 10m)) + geo_count_over_time(geo_raw(fire[1h] @ 0))) + on(region) fire`, time.Unix(3600, 0))
	require.NoError(t, err)
	defer q.Close()
	v, err := q.Exec(t.Context()).Vector()
	require.NoError(t, err)
	require.Len(t, v, 1)
	require.Equal(t, 3600004.0, v[0].F)
	require.Equal(t, int64(3600000), v[0].T)
	require.Equal(t, 1, snapshots)
	require.Equal(t, 2, geoReads)
	require.Equal(t, 1, nativeReads)

	native, err := engine.Engine.NewInstantQuery(t.Context(), source, nil, "fire", time.Unix(3600, 0))
	require.NoError(t, err)
	defer native.Close()
	v, err = native.Exec(t.Context()).Vector()
	require.NoError(t, err)
	require.Len(t, v, 1)
	require.Equal(t, 3600000.0, v[0].F)
	require.Equal(t, 1, snapshots)
	require.Equal(t, 2, nativeReads)
}

func TestGeoProjectionBudgetsAndCancellation(t *testing.T) {
	opts := geoEngineOptions()
	opts.MaxSamples = 2
	opts.EnableQueryCost = true
	provider := projectionProvider{open: func() countReader {
		return countFunc(func(context.Context, *plan.Expr, int64) ([]geo.Count, error) {
			return []geo.Count{{Labels: labels.EmptyLabels(), Value: 0}}, nil
		})
	}}
	engine := newProjectionTestEngine(t, opts, provider)
	const expr = "geo_count(geo_latest(fire, 10m))"
	for _, limit := range []uint64{0, 1} {
		engine.SetQueryLimits(0, limit, 0)
		q, err := engine.NewRangeQuery(t.Context(), nil, nil, expr, time.Unix(1, 0), time.Unix(3, 0), time.Second)
		require.NoError(t, err)
		res := q.Exec(t.Context())
		q.Close()
		if limit == 0 {
			var mem promql.ErrTooManySamples
			require.ErrorAs(t, res.Err, &mem)
		} else {
			var read promql.ErrTooManySamplesRead
			require.ErrorAs(t, res.Err, &read)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	provider = projectionProvider{open: func() countReader {
		return countFunc(func(ctx context.Context, _ *plan.Expr, _ int64) ([]geo.Count, error) {
			cancel()
			<-ctx.Done()
			return nil, errors.New("spatial reader stopped")
		})
	}}
	cancelEngine := newProjectionTestEngine(t, opts, provider)
	q, err := cancelEngine.NewInstantQuery(ctx, nil, nil, expr, time.Unix(1, 0))
	require.NoError(t, err)
	defer q.Close()
	var canceled promql.ErrQueryCanceled
	require.ErrorAs(t, q.Exec(ctx).Err, &canceled)
}

func TestStandardEngineRejectsMapFunctions(t *testing.T) {
	engine := promqltest.NewTestEngineWithOpts(t, geoEngineOptions())
	_, err := engine.NewInstantQuery(t.Context(), nil, nil, "geo_latest(fire, 2m)", time.Unix(1, 0))
	require.ErrorContains(t, err, "unknown function")
	const text = "geo_latest(fire, 2m)"
	ast, err := NewParser(parser.Options{}).ParseExpr(text)
	require.NoError(t, err)
	_, err = engine.NewInstantQueryWithProjections(t.Context(), nil, nil, text, time.Unix(1, 0), ast, projectionProvider{})
	require.ErrorContains(t, err, "unsupported expression type")
}

func TestStandardCostEstimateRejectsSpatialFunctions(t *testing.T) {
	ts := time.Unix(1, 0)
	unusedSource := storage.QueryableFunc(func(int64, int64) (storage.Querier, error) {
		t.Fatal("spatial cost estimation opened a native querier")
		return nil, nil
	})
	for _, expr := range []string{"geo_latest(fire, 10m)", "fire + geo_count(geo_latest(fire, 10m))"} {
		_, _, err := promql.EstimateCost(t.Context(), unusedSource, geoEngineOptions().Parser, expr, ts, ts, 0, time.Minute, time.Minute, time.Minute)
		require.ErrorContains(t, err, "unknown function")
	}
}

func TestGeoProjectionUnixMilliseconds(t *testing.T) {
	for _, instant := range []string{"1969-12-31T23:59:59.9995Z", "2300-01-01T00:00:00Z"} {
		t.Run(instant, func(t *testing.T) {
			ts, err := time.Parse(time.RFC3339Nano, instant)
			require.NoError(t, err)
			opts := geoEngineOptions()
			provider := projectionProvider{open: func() countReader {
				return countFunc(func(_ context.Context, _ *plan.Expr, referenceMS int64) ([]geo.Count, error) {
					require.Equal(t, ts.UnixMilli(), referenceMS)
					return []geo.Count{{Labels: labels.EmptyLabels(), Value: 1}}, nil
				})
			}}
			engine := newProjectionTestEngine(t, opts, provider)
			q, err := engine.NewInstantQuery(t.Context(), nil, nil, "geo_count(geo_latest(fire, 10m))", ts)
			require.NoError(t, err)
			defer q.Close()
			v, err := q.Exec(t.Context()).Vector()
			require.NoError(t, err)
			require.Len(t, v, 1)
			require.Equal(t, ts.UnixMilli(), v[0].T)
		})
	}
}

type countFunc func(context.Context, *plan.Expr, int64) ([]geo.Count, error)

func (f countFunc) Count(ctx context.Context, p *plan.Expr, ref int64) ([]geo.Count, error) {
	return f(ctx, p, ref)
}

type projectionTestEngine struct {
	*promql.Engine
	p        parser.Parser
	provider projectionProvider
}

func newProjectionTestEngine(t *testing.T, opts promql.EngineOpts, provider projectionProvider) projectionTestEngine {
	return projectionTestEngine{promqltest.NewTestEngineWithOpts(t, opts), NewParser(parser.Options{}), provider}
}

func (e projectionTestEngine) NewInstantQuery(ctx context.Context, q storage.Queryable, opts promql.QueryOpts, text string, ts time.Time) (promql.Query, error) {
	ast, err := e.p.ParseExpr(text)
	if err != nil {
		return nil, err
	}
	return e.Engine.NewInstantQueryWithProjections(ctx, q, opts, text, ts, ast, e.provider)
}

func (e projectionTestEngine) NewRangeQuery(ctx context.Context, q storage.Queryable, opts promql.QueryOpts, text string, start, end time.Time, step time.Duration) (promql.Query, error) {
	ast, err := e.p.ParseExpr(text)
	if err != nil {
		return nil, err
	}
	return e.Engine.NewRangeQueryWithProjections(ctx, q, opts, text, start, end, step, ast, e.provider)
}

type singleSeriesSet struct {
	series   storage.Series
	consumed bool
}

func (s *singleSeriesSet) Next() bool {
	if s.consumed {
		return false
	}
	s.consumed = true
	return true
}
func (s *singleSeriesSet) At() storage.Series              { return s.series }
func (*singleSeriesSet) Err() error                        { return nil }
func (*singleSeriesSet) Warnings() annotations.Annotations { return nil }

func TestProjectionQueriesAreIsolated(t *testing.T) {
	engine := promqltest.NewTestEngineWithOpts(t, geoEngineOptions())
	const text = "geo_count(geo_latest(fire, 10m))"
	// Run the same expression through the same engine with different snapshots,
	// while a native client uses the standard parser and query tracker.
	for i := range 8 {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			t.Parallel()
			ast, err := NewParser(parser.Options{}).ParseExpr(text)
			require.NoError(t, err)
			provider := projectionProvider{open: func() countReader {
				return countFunc(func(context.Context, *plan.Expr, int64) ([]geo.Count, error) {
					return []geo.Count{{Labels: labels.EmptyLabels(), Value: float64(i)}}, nil
				})
			}}
			ts := time.Unix(1, 0)
			q, err := engine.NewInstantQueryWithProjections(t.Context(), nil, nil, text, ts, ast, provider)
			require.NoError(t, err)
			defer q.Close()
			vec, err := q.Exec(t.Context()).Vector()
			require.NoError(t, err)
			require.Len(t, vec, 1)
			require.Equal(t, float64(i), vec[0].F)
			_, err = engine.NewInstantQuery(t.Context(), nil, nil, text, ts)
			require.ErrorContains(t, err, "unknown function")
		})
	}
}

func TestEffectiveQueryTimeout(t *testing.T) {
	for _, cost := range []bool{false, true} {
		opts := geoEngineOptions()
		opts.EnableQueryCost = cost
		engine := promqltest.NewTestEngineWithOpts(t, opts)
		for _, limit := range []time.Duration{time.Second, time.Minute, 0} {
			engine.SetQueryLimits(0, 0, limit)
			want := opts.Timeout
			if cost && limit > 0 {
				want = limit
			}
			require.Equal(t, want, engine.EffectiveQueryTimeout())
		}
	}
}

func TestRangeProjectionsRetainDataAndSchemaSnapshot(t *testing.T) {
	s, err := geo.Open(t.TempDir(), geo.DefaultStoreOptions())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	opts := geo.DefaultReceiverOptions()
	opts.Metrics = map[string]geo.MetricSchema{"fire": {Geometry: "multipoint", PointAttributes: map[string]string{"score": "float64"}}}
	receiver, err := geo.NewReceiver(s, opts)
	require.NoError(t, err)
	writeScan := func(ms int64, n int) {
		t.Helper()
		points := make([]*writepb.Point, n)
		for i := range points {
			points[i] = &writepb.Point{X: proto.Float64(1), Y: proto.Float64(1), Attrs: map[string]*writepb.Attribute{"score": {Value: &writepb.Attribute_Number{Number: 1}}}}
		}
		obs := &writepb.Observation{TimestampMs: &ms, Geometry: &writepb.Observation_Multipoint{Multipoint: &writepb.MultiPoint{Points: points}}}
		body, err := proto.MarshalOptions{Deterministic: true}.Marshal(obs)
		require.NoError(t, err)
		require.NoError(t, s.Write(t.Context(), []geo.Record{{Series: `{"__name__":"fire"}`, Time: ms, Body: body}}))
	}
	writeScan(1000, 1)
	open := func() *geo.Query {
		return geo.NewQuery(s.Snapshot(), receiver.QuerySchemas(), geo.DefaultQueryLimits())
	}
	firstStep := make(chan struct{})
	resume := make(chan struct{})
	oldView := projectionProvider{open: func() countReader {
		reader := open()
		return countFunc(func(ctx context.Context, p *plan.Expr, ms int64) ([]geo.Count, error) {
			counts, err := reader.Count(ctx, p, ms)
			if ms == 1000 && err == nil {
				close(firstStep)
				select {
				case <-resume:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return counts, err
		})
	}}
	engine := newProjectionTestEngine(t, geoEngineOptions(), oldView)
	const filtered = `geo_count(geo_attr_ge(geo_latest(fire,10m),"score",1))`
	q, err := engine.NewRangeQuery(t.Context(), nil, nil, filtered, time.Unix(1, 0), time.Unix(3, 0), time.Second)
	require.NoError(t, err)
	defer q.Close()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan *promql.Result, 1)
	finished := make(chan struct{})
	go func() { defer close(finished); done <- q.Exec(ctx) }()
	defer func() { cancel(); <-finished }()
	select {
	case early := <-done:
		t.Fatalf("query ended before the first projection: %v", early.Err)
	case <-firstStep:
	}
	writeScan(2000, 2)
	opts.Metrics["fire"] = geo.MetricSchema{Geometry: "multipoint", PointAttributes: map[string]string{"score": "string"}}
	require.NoError(t, receiver.ApplyOptions(opts))
	close(resume)
	result, err := (<-done).Matrix()
	require.NoError(t, err)
	require.Len(t, result, 1)
	require.Equal(t, []promql.FPoint{{T: 1000, F: 1}, {T: 2000, F: 1}, {T: 3000, F: 1}}, result[0].Floats)

	current := NewProjectionProvider(open)
	queryCurrent := func(text string) *promql.Result {
		ast, err := engine.p.ParseExpr(text)
		require.NoError(t, err)
		q, err := engine.Engine.NewInstantQueryWithProjections(t.Context(), nil, nil, text, time.Unix(3, 0), ast, current)
		require.NoError(t, err)
		t.Cleanup(q.Close)
		return q.Exec(t.Context())
	}
	vec, err := queryCurrent("geo_count(geo_latest(fire,10m))").Vector()
	require.NoError(t, err)
	require.Len(t, vec, 1)
	require.Equal(t, 2.0, vec[0].F)
	require.ErrorContains(t, queryCurrent(filtered).Err, "declared as string")
}
