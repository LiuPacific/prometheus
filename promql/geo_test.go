// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package promql_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/prometheus/prometheus/geo/plan"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/promql/promqltest"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunks"
)

func geoEngineOptions() promql.EngineOpts {
	return promql.EngineOpts{
		Parser:     parser.NewParser(parser.Options{EnableGeoFunctions: true}),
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
			opts.GeoQuery = func() promql.GeoQueryFunc {
				snapshots++
				return func(_ context.Context, _ *plan.Expr, ref int64) (promql.Vector, error) {
					refs = append(refs, ref)
					return promql.Vector{{Metric: labels.FromStrings("region", "forest"), F: float64(ref) / 1000}}, nil
				}
			}
			engine := promqltest.NewTestEngineWithOpts(t, opts)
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
	opts.GeoQuery = func() promql.GeoQueryFunc {
		snapshots++
		return func(_ context.Context, _ *plan.Expr, ms int64) (promql.Vector, error) {
			geoReads++
			require.Zero(t, ms)
			return promql.Vector{{Metric: labels.FromStrings("region", "forest"), F: 2}}, nil
		}
	}
	engine := promqltest.NewTestEngineWithOpts(t, opts)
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

	native, err := engine.NewInstantQuery(t.Context(), source, nil, "fire", time.Unix(3600, 0))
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
	opts.GeoQuery = func() promql.GeoQueryFunc {
		return func(context.Context, *plan.Expr, int64) (promql.Vector, error) {
			return promql.Vector{{Metric: labels.EmptyLabels(), F: 0}}, nil
		}
	}
	engine := promqltest.NewTestEngineWithOpts(t, opts)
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
	opts.GeoQuery = func() promql.GeoQueryFunc {
		return func(ctx context.Context, _ *plan.Expr, _ int64) (promql.Vector, error) {
			cancel()
			<-ctx.Done()
			return nil, errors.New("spatial reader stopped")
		}
	}
	cancelEngine := promqltest.NewTestEngineWithOpts(t, opts)
	q, err := cancelEngine.NewInstantQuery(ctx, nil, nil, expr, time.Unix(1, 0))
	require.NoError(t, err)
	defer q.Close()
	var canceled promql.ErrQueryCanceled
	require.ErrorAs(t, q.Exec(ctx).Err, &canceled)
}

func TestGeoRootRequiresMapEndpoint(t *testing.T) {
	engine := promqltest.NewTestEngineWithOpts(t, geoEngineOptions())
	_, err := engine.NewInstantQuery(t.Context(), nil, nil, "geo_latest(fire, 2m)", time.Unix(1, 0))
	require.ErrorContains(t, err, "Geo query endpoint")
}

func TestGeoProjectionCostEstimate(t *testing.T) {
	ts := time.Unix(1, 0)
	unusedSource := storage.QueryableFunc(func(int64, int64) (storage.Querier, error) {
		t.Fatal("spatial cost estimation opened a native querier")
		return nil, nil
	})
	for _, expr := range []string{"geo_latest(fire, 10m)", "fire + geo_count(geo_latest(fire, 10m))"} {
		_, _, err := promql.EstimateCost(t.Context(), unusedSource, geoEngineOptions().Parser, expr, ts, ts, 0, time.Minute, time.Minute, time.Minute)
		require.ErrorContains(t, err, "cost estimation of spatial queries is unavailable")
	}
}

func TestGeoProjectionUnixMilliseconds(t *testing.T) {
	for _, instant := range []string{"1969-12-31T23:59:59.9995Z", "2300-01-01T00:00:00Z"} {
		t.Run(instant, func(t *testing.T) {
			ts, err := time.Parse(time.RFC3339Nano, instant)
			require.NoError(t, err)
			opts := geoEngineOptions()
			opts.GeoQuery = func() promql.GeoQueryFunc {
				return func(_ context.Context, _ *plan.Expr, referenceMS int64) (promql.Vector, error) {
					require.Equal(t, ts.UnixMilli(), referenceMS)
					return promql.Vector{{Metric: labels.EmptyLabels(), F: 1}}, nil
				}
			}
			engine := promqltest.NewTestEngineWithOpts(t, opts)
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
