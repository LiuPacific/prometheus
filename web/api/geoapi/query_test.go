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
	"github.com/prometheus/prometheus/promql/parser"
)

func TestRejectInvalidMapRequestsBeforeStorage(t *testing.T) {
	p := parser.NewParser(parser.Options{EnableGeoFunctions: true})
	handler := NewQueryHandler(p, func() *geo.Query { t.Fatal("invalid request opened storage"); return nil }, time.Second, 1, nil, nil)
	const valid = `{"query":"geo_raw(x[10m])","time":"2026-11-28T10:00:00Z"}`
	for _, tc := range []struct {
		name, method, media, body string
		status                    int
	}{
		{"method", "GET", "application/json", valid, 405},
		{"media", "POST", "text/plain", valid, 415},
		{"missing_time", "POST", "application/json", `{"query":"geo_latest(x,10m)"}`, 400},
		{"missing_query", "POST", "application/json", `{"time":"2026-11-28T10:00:00Z"}`, 400},
		{"wrong_time", "POST", "application/json", strings.ReplaceAll(valid, "10:00:00Z", "10:00:00"), 400},
		{"extra_field", "POST", "application/json", `{"query":"x","limit":1}`, 400},
		{"multiple_bodies", "POST", "application/json", valid + valid, 400},
		{"oversize", "POST", "application/json", strings.Repeat(" ", maxRequestBytes) + valid, 413},
		{"scalar", "POST", "application/json", strings.ReplaceAll(valid, "geo_raw(x[10m])", "42"), 400},
		{"count", "POST", "application/json", strings.ReplaceAll(valid, "geo_raw(x[10m])", "geo_count(geo_latest(x,10m))"), 400},
		{"invalid_geo_shape", "POST", "application/json", strings.ReplaceAll(valid, "geo_raw(x[10m])", "geo_latest(x[1m],1s)"), 400},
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

func TestQueryCancellationAndReadTimeout(t *testing.T) {
	p := parser.NewParser(parser.Options{EnableGeoFunctions: true})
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
			NewQueryHandler(p, open, tc.timeout, 1, nil, nil).ServeHTTP(w, r)
			require.Equal(t, http.StatusServiceUnavailable, w.Code)
			var result struct{ ErrorType string }
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &result))
			require.Equal(t, tc.want, result.ErrorType)
		})
	}
}
