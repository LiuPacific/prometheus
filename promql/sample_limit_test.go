// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package promql_test

import (
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/promql/promqltest"
)

func TestQueryMemorySampleLimit(t *testing.T) {
	data := promqltest.LoadedStorage(t, "load 10s\n  m{k=\"a\"} 1+0x10\n  m{k=\"b\"} 2+0x10\n")
	t.Cleanup(func() { require.NoError(t, data.Close()) })
	ts := time.Unix(10, 0)
	for _, cost := range []bool{false, true} {
		t.Run("query-cost-"+strconv.FormatBool(cost), func(t *testing.T) {
			engine := promqltest.NewTestEngineWithOpts(t, promql.EngineOpts{
				MaxSamples: 100, Timeout: time.Minute, EnableQueryCost: cost,
				Parser: parser.NewParser(parser.Options{}),
			})
			for _, bad := range []int{-1, 0, 101} {
				_, err := engine.NewInstantQuery(t.Context(), data, promql.WithMaxSamples(nil, bad), "m", ts)
				require.Error(t, err)
			}
			for _, tc := range []struct {
				name    string
				opts    promql.QueryOpts
				wantErr bool
			}{
				{"default", nil, false},
				{"restricted", promql.WithMaxSamples(nil, 1), true},
				{"sufficient", promql.WithMaxSamples(nil, 100), false},
			} {
				t.Run(tc.name, func(t *testing.T) {
					t.Parallel()
					q, err := engine.NewInstantQuery(t.Context(), data, tc.opts, "m", ts)
					require.NoError(t, err)
					defer q.Close()
					res := q.Exec(t.Context())
					if tc.wantErr {
						var limit promql.ErrTooManySamples
						require.ErrorAs(t, res.Err, &limit)
					} else {
						require.NoError(t, res.Err)
					}
				})
			}
			// Both the range evaluator and the subquery evaluator inherit the restriction.
			limit := promql.WithMaxSamples(nil, 1)
			rangeQ, err := engine.NewRangeQuery(t.Context(), data, limit, "m", ts, ts.Add(time.Second), time.Second)
			require.NoError(t, err)
			defer rangeQ.Close()
			var tooMany promql.ErrTooManySamples
			require.ErrorAs(t, rangeQ.Exec(t.Context()).Err, &tooMany)
			subQ, err := engine.NewInstantQuery(t.Context(), data, limit, "sum_over_time(m[5s:1s])", ts)
			require.NoError(t, err)
			defer subQ.Close()
			require.ErrorAs(t, subQ.Exec(t.Context()).Err, &tooMany)
			// The wrapper also preserves the client's cumulative cost overrides.
			base := promql.NewPrometheusQueryOptsWithLimits(false, 0, 1, 10, 0, nil)
			q, err := engine.NewInstantQuery(t.Context(), data, promql.WithMaxSamples(base, 100), "m", ts)
			require.NoError(t, err)
			defer q.Close()
			res := q.Exec(t.Context())
			if cost {
				var series promql.ErrTooManySeries
				require.ErrorAs(t, res.Err, &series)
			} else {
				require.NoError(t, res.Err)
			}
		})
	}
}
