// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geoapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/prometheus/prometheus/geo"
	"github.com/prometheus/prometheus/geo/expr"
	"github.com/prometheus/prometheus/geo/queryservice"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
)

func TestRejectInvalidMapRequestsBeforeStorage(t *testing.T) {
	p := expr.NewParser(parser.Options{})
	handler := NewQueryHandler(queryservice.NewService(p, &nativeEngineProbe{}, nil, func() *geo.Query { t.Fatal("invalid request opened storage"); return nil }, (&nativeEngineProbe{}).limits), 1)
	const valid = `{"query":"geo_tsdb(x)","time":"2026-11-28T10:00:00Z"}`
	for _, tc := range []struct {
		name, method, media, body string
		status                    int
	}{
		{"method", "GET", "application/json", valid, 405},
		{"media", "POST", "text/plain", valid, 415},
		{"missing_time", "POST", "application/json", `{"query":"geo_tsdb(x,10m)"}`, 400},
		{"missing_query", "POST", "application/json", `{"time":"2026-11-28T10:00:00Z"}`, 400},
		{"wrong_time", "POST", "application/json", strings.ReplaceAll(valid, "10:00:00Z", "10:00:00"), 400},
		{"extra_field", "POST", "application/json", `{"query":"x","limit":1}`, 400},
		{"multiple_bodies", "POST", "application/json", valid + valid, 400},
		{"oversize", "POST", "application/json", strings.Repeat(" ", maxRequestBytes) + valid, 413},
		{"incomplete_range", "POST", "application/json", `{"query":"up","start":"2026-11-28T10:00:00Z"}`, 400},
		{"range_and_time", "POST", "application/json", strings.Replace(valid, "}", `,"step":"1s"}`, 1), 400},
		{"null_time", "POST", "application/json", strings.Replace(valid, "}", `,"end":null}`, 1), 400},
		{"range_geometry", "POST", "application/json", `{"query":"geo_tsdb(x)","start":"2026-11-28T10:00:00Z","end":"2026-11-28T11:00:00Z","step":"5m"}`, 400},
		{"range_step_type", "POST", "application/json", `{"query":"up","start":"2026-11-28T10:00:00Z","end":"2026-11-28T11:00:00Z","step":5}`, 400},
		{"range_step_zero", "POST", "application/json", `{"query":"up","start":"2026-11-28T10:00:00Z","end":"2026-11-28T11:00:00Z","step":"0s"}`, 400},
		{"range_too_many_steps", "POST", "application/json", `{"query":"up","start":"2026-11-28T10:00:00Z","end":"2026-11-28T11:00:00Z","step":"1ms"}`, 400},
		{"invalid_geo_shape", "POST", "application/json", strings.ReplaceAll(valid, "geo_tsdb(x)", "geo_tsdb(x[1m],1s)"), 400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(tc.method, "/api/geo/v1/query", strings.NewReader(tc.body))
			r.Header.Set("Content-Type", tc.media)
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, r)
			require.Equal(t, tc.status, w.Code)
			var reply struct{ Status, Error string }
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &reply))
			require.Equal(t, "error", reply.Status)
			require.NotEmpty(t, reply.Error)
		})
	}
}

func TestQueryErrors(t *testing.T) {
	w := httptest.NewRecorder()
	queryError(w, geo.ErrQueryLimit)
	require.Equal(t, http.StatusUnprocessableEntity, w.Code)
	require.Contains(t, w.Body.String(), `"errorType":"execution"`)
}

func TestQuerySelectorBindingError(t *testing.T) {
	s := queryservice.NewService(expr.NewParser(parser.Options{}), nil, nil, func() *geo.Query {
		return geo.NewQuery(geo.View{}, nil, geo.DefaultQueryLimits())
	}, (&nativeEngineProbe{}).limits)
	for _, text := range []string{"geo_tsdb(unknown_car)", "geo_tsdb(unknown_car,1m)", "geo_count(geo_tsdb(unknown_car))"} {
		at := time.UnixMilli(123)
		_, want := s.Evaluate(t.Context(), text, at, at, 0, queryservice.Limits{})
		_, got := s.EvaluateHTTP(t.Context(), text, at, at, 0, queryservice.Limits{}, queryservice.HTTPOptions{})
		require.ErrorIs(t, want, queryservice.ErrBadData)
		require.ErrorContains(t, want, "undeclared Geo metric")
		require.ErrorIs(t, got, queryservice.ErrBadData)
		require.EqualError(t, got, want.Error())
	}
}

func TestQueryCancellationAndReadTimeout(t *testing.T) {
	p := expr.NewParser(parser.Options{})
	open := func() *geo.Query { t.Fatal("canceled request opened storage"); return nil }
	for _, tc := range []struct {
		name     string
		timeout  time.Duration
		canceled bool
		want     string
	}{
		{"client cancels", time.Second, true, "canceled"},
		{"request deadline", -time.Second, false, "timeout"},
		{"socket read deadline", time.Second, false, "timeout"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}
			r := httptest.NewRequestWithContext(ctx, http.MethodPost, "/", iotest.ErrReader(os.ErrDeadlineExceeded))
			r.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			NewQueryHandler(queryservice.NewService(p, &nativeEngineProbe{}, nil, open, (&nativeEngineProbe{timeout: tc.timeout}).limits), 1).ServeHTTP(w, r)
			if tc.canceled {
				require.Equal(t, 499, w.Code)
			} else {
				require.Equal(t, http.StatusServiceUnavailable, w.Code)
			}
			var result struct{ ErrorType string }
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &result))
			require.Equal(t, tc.want, result.ErrorType)
		})
	}
}

type slowParser struct {
	parser.Parser
	delay time.Duration
}

func (p slowParser) ParseExpr(text string) (parser.Expr, error) {
	time.Sleep(p.delay)
	return p.Parser.ParseExpr(text)
}

func TestEntryDeadlineIncludesClassification(t *testing.T) {
	// The native constructor is never reached, even when parsing returns a
	// syntax error after the budget elapsed. Exercise both service entry points.
	p := slowParser{expr.NewParser(parser.Options{}), 20 * time.Millisecond}
	engine := &nativeEngineProbe{timeout: time.Millisecond}
	s := queryservice.NewService(p, engine, nil, nil, engine.limits)
	body := strings.NewReader(`{"query":"(", "time":"1970-01-01T00:00:00Z"}`)
	r := httptest.NewRequest(http.MethodPost, "/", body)
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	NewQueryHandler(s, 1).ServeHTTP(w, r)
	require.Equal(t, http.StatusServiceUnavailable, w.Code)
	require.Contains(t, w.Body.String(), `"errorType":"timeout"`)
	_, err := s.RuleQuery(nil, nil)(t.Context(), "up", time.Now())
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Zero(t, engine.calls)
}

func TestEntryDeadlineFollowsReloadAndCaller(t *testing.T) {
	p := expr.NewParser(parser.Options{})
	q := &nativeQueryProbe{r: &promql.Result{Value: promql.Vector{}}}
	engine := &nativeEngineProbe{result: q}
	handler := NewQueryHandler(queryservice.NewService(p, engine, nil, nil, engine.limits), 1)
	for _, tc := range []struct{ server, caller time.Duration }{
		{10 * time.Minute, time.Hour},
		{2 * time.Hour, 3 * time.Hour},
		{time.Hour, 5 * time.Minute},
	} {
		engine.timeout = tc.server
		start := time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), tc.caller)
		r := httptest.NewRequestWithContext(ctx, http.MethodPost, "/", strings.NewReader(`{"query":"up","time":"1970-01-01T00:00:00Z"}`))
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		cancel()
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Equal(t, map[string]any{"httpRequest": map[string]string{
			"method": "POST", "path": "", "clientIP": "192.0.2.1",
		}}, q.ctx.Value(promql.QueryOrigin{}))
		d, ok := q.ctx.Deadline()
		require.True(t, ok)
		expect := min(tc.server, tc.caller)
		require.WithinDuration(t, start.Add(expect), d, time.Second)
	}
}
