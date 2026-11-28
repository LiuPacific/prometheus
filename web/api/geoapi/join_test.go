// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geoapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/prometheus/prometheus/geo"
	geoexpr "github.com/prometheus/prometheus/geo/expr"
	"github.com/prometheus/prometheus/geo/queryservice"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/util/annotations"
)

type nativeQueryProbe struct {
	promql.Query
	r            *promql.Result
	ctx          context.Context
	runs, closes int
}

func (p *nativeQueryProbe) Exec(ctx context.Context) *promql.Result {
	p.runs++
	p.ctx = ctx
	return p.r
}
func (p *nativeQueryProbe) Close() { p.closes++ }

type nativeEngineProbe struct {
	queryservice.Engine
	timeout   time.Duration
	calls     int
	queryable storage.Queryable
	query     string
	at        time.Time
	newErr    error
	result    *nativeQueryProbe
}

func (p *nativeEngineProbe) EffectiveQueryTimeout() time.Duration {
	if p.timeout == 0 {
		return time.Second
	}
	return p.timeout
}

func (p *nativeEngineProbe) NewInstantQuery(_ context.Context, q storage.Queryable, _ promql.QueryOpts, qs string, t time.Time) (promql.Query, error) {
	p.calls++
	p.queryable, p.query, p.at = q, qs, t
	if p.newErr != nil {
		return nil, p.newErr
	}
	return p.result, nil
}

func TestJoinHTTPNativeBranchLifecycle(t *testing.T) {
	const native = `max by (fleet, vehicle_id) (
  temperature{sensor="温度"} offset 1m
) > 90`
	const expr = `geo_join(geo_latest(position @ start() offset 1s, 2m), ` + native + `, "vehicle_id", "fleet")`
	const tText = "2026-11-28T10:00:00Z"
	at, err := time.Parse(time.RFC3339, tText)
	require.NoError(t, err)
	store, err := geo.Open(t.TempDir(), geo.DefaultStoreOptions())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	fanout := &storage.MockQueryable{}
	sample := promql.Sample{Metric: labels.FromStrings("fleet", "east", "vehicle_id", "42"), F: 94.5}
	p := geoexpr.NewParser(parser.Options{})
	for _, tc := range []struct {
		name            string
		value           parser.Value
		execErr, newErr error
		status          int
		typ, detail     string
	}{
		{"vector", promql.Vector{sample}, nil, nil, 200, "", ""},
		{"empty", promql.Vector{}, nil, nil, 200, "", ""},
		{"scalar", promql.Scalar{V: 1}, nil, nil, 422, "execution", "instant vector"},
		{"mixed histogram", promql.Vector{sample, {H: &histogram.FloatHistogram{}}}, nil, nil, 422, "execution", "histogram"},
		{"native failure", nil, errors.New("invalid join cardinality"), nil, 422, "execution", "invalid join cardinality"},
		{"storage error", nil, promql.ErrStorage{Err: errors.New("native read failed")}, nil, 500, "internal", "native read failed"},
		{"engine timeout", nil, promql.ErrQueryTimeout("native slot"), nil, 503, "timeout", "native slot"},
		{"engine canceled", nil, promql.ErrQueryCanceled("native slot"), nil, 503, "canceled", "native slot"},
		{"slot construction failure", nil, nil, promql.ErrQueryTimeout("queue"), 503, "timeout", "queue"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var notes annotations.Annotations
			notes.Add(fmt.Errorf("%w: sensor warning", annotations.PromQLWarning))
			notes.Add(fmt.Errorf("%w: sensor info", annotations.PromQLInfo))
			q := &nativeQueryProbe{r: &promql.Result{Value: tc.value, Err: tc.execErr, Warnings: notes}}
			engine := &nativeEngineProbe{result: q, newErr: tc.newErr}
			snapshots := 0
			h := NewQueryHandler(queryservice.NewService(p, engine, fanout, func() *geo.Query { snapshots++; return geo.NewQuery(store.Snapshot(), nil, geo.DefaultQueryLimits()) }), 1)
			b, err := json.Marshal(map[string]string{"query": expr, "time": tText})
			require.NoError(t, err)
			r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/geo/v1/query", bytes.NewReader(b))
			r.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			require.Equal(t, tc.status, w.Code, w.Body.String())
			require.Equal(t, 1, snapshots)
			require.Equal(t, 1, engine.calls)
			require.Same(t, fanout, engine.queryable)
			require.Equal(t, native, engine.query)
			require.Equal(t, at, engine.at)
			var reply struct {
				Data             *geo.JoinResult
				Warnings, Infos  []string
				ErrorType, Error string
			}
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &reply))
			if tc.newErr == nil {
				require.Equal(t, 1, q.runs)
				require.Equal(t, 1, q.closes)
				_, ok := q.ctx.Deadline()
				require.True(t, ok)
				require.Len(t, reply.Warnings, 1)
				require.Contains(t, reply.Warnings[0], "sensor warning")
				require.Len(t, reply.Infos, 1)
				require.Contains(t, reply.Infos[0], "sensor info")
			} else {
				require.Zero(t, q.runs)
				require.Zero(t, q.closes)
			}
			if tc.status == 200 {
				require.NotNil(t, reply.Data)
				require.Equal(t, at.UnixMilli(), reply.Data.EvaluationMS)
				require.Empty(t, reply.Data.Rows)
				if tc.name == "vector" {
					require.Len(t, reply.Data.Diagnostics, 1)
					require.Equal(t, "missing", reply.Data.Diagnostics[0].Code)
				} else {
					require.Empty(t, reply.Data.Diagnostics)
				}
			} else {
				require.Nil(t, reply.Data)
				require.Equal(t, tc.typ, reply.ErrorType)
				require.Contains(t, reply.Error, tc.detail)
			}
		})
	}
}
