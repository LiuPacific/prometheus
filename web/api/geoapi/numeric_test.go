// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geoapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/prometheus/prometheus/geo"
	"github.com/prometheus/prometheus/geo/expr"
	"github.com/prometheus/prometheus/geo/queryservice"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/promql/promqltest"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/util/annotations"
	v1 "github.com/prometheus/prometheus/web/api/v1"
)

func TestNativeNumericResults(t *testing.T) {
	store := promqltest.LoadedStorage(t, `load 1m
geo_temperature_celsius{device="42"} 40 42
latency{device="42"} {{schema:0 sum:5 count:4 buckets:[1 2 1]}}x1
`)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	engine := promql.NewEngine(promql.EngineOpts{MaxSamples: 10000, Timeout: time.Minute})
	t.Cleanup(func() { require.NoError(t, engine.Close()) })
	service := queryservice.NewService(expr.NewParser(parser.Options{}), engine, store, func() *geo.Query {
		t.Fatal("ordinary query opened GeoStore")
		return nil
	}, func() queryservice.Limits { return queryservice.Limits{Timeout: time.Minute, MaxSamples: 10000} })
	handler := NewQueryHandler(service, 1)
	start := time.Unix(0, 0).UTC()
	end := start.Add(time.Minute)
	for _, tc := range []struct {
		query    string
		ranged   bool
		contains string
	}{
		{"geo_temperature_celsius", false, `"42"`},
		{"geo_temperature_celsius", true, `"values"`},
		{"latency", false, `"histogram"`},
		{"latency", true, `"histograms"`},
		{"not_present", false, `"result":[]`},
		{"not_present", true, `"result":[]`},
		{"1/0", false, `"+Inf"`},
		{`"text"`, false, `"string"`},
		{"geo_temperature_celsius[2m]", false, `"matrix"`},
		{`abs(latency)`, false, `"result":[]`},
	} {
		t.Run(fmt.Sprintf("%s/range=%t", tc.query, tc.ranged), func(t *testing.T) {
			var q promql.Query
			var err error
			fields := map[string]string{"query": tc.query}
			if tc.ranged {
				fields["start"], fields["end"], fields["step"] = start.Format(time.RFC3339), end.Format(time.RFC3339), "1m"
				q, err = engine.NewRangeQuery(t.Context(), store, nil, tc.query, start, end, time.Minute)
			} else {
				fields["time"] = end.Format(time.RFC3339)
				q, err = engine.NewInstantQuery(t.Context(), store, nil, tc.query, end)
			}
			require.NoError(t, err)
			defer q.Close()
			result := q.Exec(t.Context())
			require.NoError(t, result.Err)
			warnings, infos := result.Warnings.AsStrings(tc.query, 10, 10)
			want, err := (v1.JSONCodec{}).Encode(&v1.Response{
				Status: "success", Data: &v1.QueryData{ResultType: result.Value.Type(), Result: result.Value}, Warnings: warnings, Infos: infos,
			})
			require.NoError(t, err)
			body, err := json.Marshal(fields)
			require.NoError(t, err)
			r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", bytes.NewReader(body))
			r.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, r)
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			require.JSONEq(t, string(want), w.Body.String())
			require.Contains(t, w.Body.String(), tc.contains)
		})
	}
}

func TestNumericEngineErrorsAndAnnotations(t *testing.T) {
	var notes annotations.Annotations
	notes.Add(fmt.Errorf("%w: sensor warning", annotations.PromQLWarning))
	notes.Add(fmt.Errorf("%w: sensor info", annotations.PromQLInfo))
	for _, tc := range []struct {
		name       string
		build, run error
		status     int
		typ        string
	}{
		{"success", nil, nil, 200, ""},
		{"invalid", errors.New("invalid query"), nil, 400, "bad_data"},
		{"queued cancel", promql.ErrQueryCanceled("queue"), nil, 499, "canceled"},
		{"queued timeout", promql.ErrQueryTimeout("queue"), nil, 503, "timeout"},
		{"series limit", nil, promql.ErrTooManySeries("evaluation"), 422, "cost_limit"},
		{"sample limit", nil, promql.ErrTooManySamplesRead("evaluation"), 422, "cost_limit"},
		{"not ready", nil, tsdb.ErrNotReady, 500, "unavailable"},
		{"storage", nil, promql.ErrStorage{Err: errors.New("read failure")}, 500, "internal"},
		{"execution", nil, promql.ErrTooManySamples("evaluation"), 422, "execution"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := &nativeQueryProbe{r: &promql.Result{Value: promql.Vector{}, Err: tc.run, Warnings: notes}}
			s := queryservice.NewService(expr.NewParser(parser.Options{}), &nativeEngineProbe{result: q, newErr: tc.build}, nil, nil, (&nativeEngineProbe{}).limits)
			r := httptest.NewRequest(http.MethodPost, "/", bytes.NewBufferString(`{"query":"up","time":"1970-01-01T00:00:00Z"}`))
			r.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			NewQueryHandler(s, 1).ServeHTTP(w, r)
			require.Equal(t, tc.status, w.Code, w.Body.String())
			var reply struct {
				ErrorType       string
				Warnings, Infos []string
			}
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &reply))
			require.Equal(t, tc.typ, reply.ErrorType)
			if tc.build == nil {
				require.Equal(t, 1, q.closes)
			}
			if tc.build == nil {
				require.Len(t, reply.Warnings, 1)
				require.Len(t, reply.Infos, 1)
			} else {
				require.Empty(t, reply.Warnings)
				require.Empty(t, reply.Infos)
			}
		})
	}
}
