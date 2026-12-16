// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

//go:build geosqlite && cgo

package geoapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/prometheus/prometheus/geo"
	"github.com/prometheus/prometheus/geo/expr"
	"github.com/prometheus/prometheus/geo/queryservice"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/promql/promqltest"
	"github.com/prometheus/prometheus/storage"
)

// Hold a request between a static projection and another table read. A new
// generation and a new observation must become visible together to the next
// request without changing the two snapshots already owned by this one.
func TestStaticGenerationDuringQuery(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "geo.yml")
	err := os.WriteFile(path, []byte(`static:
  file: reference.sqlite
  tables:
    fees: {key: car_id, fields: {car_id: string, amount: int64}}
    prices: {key: car_id, fields: {car_id: string, amount: int64}}
metrics:
  car_location:
    geometry: point
    default_crs: "OGC:CRS84"
    max_age: 10m
    point_attributes: {speed: float64, gear: string}
`), 0o600)
	require.NoError(t, err)
	load := func(sql string) geo.ReceiverOptions {
		t.Helper()
		out, err := exec.CommandContext(t.Context(), "python3", "-c", `import sqlite3,sys
with sqlite3.connect(sys.argv[1]) as db:
 db.executescript(sys.argv[2])
`, filepath.Join(dir, "reference.sqlite"), sql).CombinedOutput()
		require.NoError(t, err, "%s", out)
		opts, _, err := geo.LoadReceiverConfig(path)
		require.NoError(t, err)
		return opts
	}
	store, err := geo.Open(filepath.Join(dir, "geo"), geo.DefaultStoreOptions())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	receiver, err := geo.NewReceiver(store, load(`CREATE TABLE fees(car_id,amount); INSERT INTO fees VALUES('A',1);
 CREATE TABLE prices(car_id,amount); INSERT INTO prices VALUES('A',10);`))
	require.NoError(t, err)
	at := time.UnixMilli(1000)
	putCar(t, store, at.Add(-time.Second), "A", "D", 12, .2, .3)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	var interrupt context.CancelFunc
	engine := observedEngine{QueryEngine: promqltest.NewTestEngine(t, false, time.Minute, 1000), observe: func(ctx context.Context, text string, _ promql.Query) {
		if strings.Contains(text, "scalar(") {
			if interrupt != nil {
				interrupt()
			}
			once.Do(func() {
				close(entered)
				select {
				case <-release:
				case <-ctx.Done():
				}
			})
		}
	}}
	limits := geo.DefaultQueryLimits()
	var opened *geo.Query
	checkReleased := func() {
		t.Helper()
		require.NotNil(t, opened)
		require.NoError(t, opened.ReserveBytes(limits.MaxBytes))
		opened.ReleaseBytes(limits.MaxBytes)
		opened = nil
	}
	service := queryservice.NewService(expr.NewParser(parser.Options{}), engine, &storage.MockQueryable{MockQuerier: &storage.MockQuerier{}}, func() *geo.Query {
		opened = receiver.NewQuery(store.Snapshot(), limits)
		return opened
	}, func() queryservice.Limits { return queryservice.Limits{Timeout: 10 * time.Second, MaxSamples: 1000} })
	h := NewQueryHandler(service, 2)
	const query = `static_value(static(fees),"amount","car_id")
 + on(car_id) geo_point_value(geo_attr_ge(geo_tsdb(car_location),"speed",scalar(vector(0))),"speed")
 + on(car_id) static_value(static(prices),"amount","car_id")`
	first := make(chan *httptest.ResponseRecorder, 1)
	go func() { first <- mixedRequest(t.Context(), h, query, at) }()
	select {
	case <-entered:
	case w := <-first:
		t.Fatalf("request ended early: %s", w.Body.String())
	case <-time.After(10 * time.Second):
		t.Fatal("native stage did not start")
	}
	require.NoError(t, receiver.ApplyOptions(load("UPDATE fees SET amount=2; UPDATE prices SET amount=20;")))
	putCar(t, store, at, "A", "D", 13, .2, .3)
	close(release)
	check := func(w *httptest.ResponseRecorder, want string) string {
		t.Helper()
		require.Equal(t, 200, w.Code, w.Body.String())
		var reply struct {
			Data struct{ Result []struct{ Value []any } }
		}
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &reply))
		require.Len(t, reply.Data.Result, 1)
		require.Equal(t, want, reply.Data.Result[0].Value[1])
		checkReleased()
		version := w.Header().Get("X-Geo-Static-Version")
		require.Len(t, version, 64)
		return version
	}
	old := check(<-first, "23")
	current := check(mixedRequest(t.Context(), h, query, at), "35")
	require.NotEqual(t, old, current)
	t.Logf("prior=%s (1+12+10) current=%s (2+13+20)", old, current)
	// Check failures release request resources and never leak a partial result.
	for _, limit := range []string{"bytes", "results", "members"} {
		limits = geo.DefaultQueryLimits()
		switch limit {
		case "bytes":
			limits.MaxBytes = 1
		case "results":
			limits.MaxResults = 0
		case "members":
			limits.MaxMembers = 0
		}
		w := mixedRequest(t.Context(), h, "static(fees)", at)
		require.Equal(t, http.StatusUnprocessableEntity, w.Code, w.Body.String())
		require.NotContains(t, w.Body.String(), "\"data\":")
		checkReleased()
	}
	limits = geo.DefaultQueryLimits()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	interrupt = cancel
	canceled := mixedRequest(ctx, h, query, at)
	require.Equal(t, 499, canceled.Code, canceled.Body.String())
	require.NotContains(t, canceled.Body.String(), "\"data\":")
	checkReleased()
	interrupt = nil
	require.Equal(t, current, check(mixedRequest(t.Context(), h, query, at), "35"))
	w := mixedRequest(t.Context(), h, "vector(1)", at)
	require.Equal(t, 200, w.Code)
	require.Empty(t, w.Header().Get("X-Geo-Static-Version"))
}
