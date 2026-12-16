// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geoapi

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/model"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo"
	"github.com/prometheus/prometheus/geo/expr"
	"github.com/prometheus/prometheus/geo/geotest"
	"github.com/prometheus/prometheus/geo/queryservice"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/promql/promqltest"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
)

// Observe native query construction or execution using the real coordinator and storage.
type observedEngine struct {
	promql.QueryEngine
	before  func(context.Context, string, storage.Queryable)
	observe func(context.Context, string, promql.Query)
}

func (e observedEngine) NewInstantQuery(ctx context.Context, data storage.Queryable, opts promql.QueryOpts, text string, at time.Time) (promql.Query, error) {
	if e.before != nil {
		e.before(ctx, text, data)
	}
	q, err := e.QueryEngine.NewInstantQuery(ctx, data, opts, text, at)
	if err != nil || e.observe == nil {
		return q, err
	}
	return observedQuery{Query: q, after: func(c context.Context) { e.observe(c, text, q) }}, nil
}

type observedQuery struct {
	promql.Query
	after func(context.Context)
}

func (q observedQuery) Exec(ctx context.Context) *promql.Result {
	r := q.Query.Exec(ctx)
	q.after(ctx)
	return r
}

func mixedRequest(ctx context.Context, h http.Handler, text string, at time.Time) *httptest.ResponseRecorder {
	body, _ := json.Marshal(map[string]string{"query": text, "time": at.UTC().Format(time.RFC3339Nano)})
	r := httptest.NewRequestWithContext(ctx, http.MethodPost, "/api/geo/v1/query", bytes.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func putCar(t *testing.T, store *geo.Store, at time.Time, id, gear string, speed, x, y float64) {
	t.Helper()
	obs := &geotest.Observation{TimestampMs: proto.Int64(at.UnixMilli()), Geometry: &geotest.PointGeometry{Point: &geotest.Point{X: proto.Float64(x), Y: proto.Float64(y), Attrs: map[string]*geotest.Attribute{
		"gear":  {Value: &geotest.TextValue{Text: gear}},
		"speed": {Value: &geotest.NumberValue{Number: speed}},
	}}}}
	raw, err := geotest.Marshal(&geotest.Request{Series: []*geotest.Series{{Labels: map[string]string{"__name__": "car_location", "car_id": id}, Observations: []*geotest.Observation{obs}}}})
	require.NoError(t, err)
	opts := geo.DefaultReceiverOptions()
	opts.Metrics = carSchemas()
	h, err := geo.NewReceiver(store, opts)
	require.NoError(t, err)
	req, err := geotest.HTTPRequest(raw)
	require.NoError(t, err)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	require.Equal(t, 204, w.Code, w.Body.String())
}

func carSchemas() map[string]geo.MetricSchema {
	age := model.Duration(10 * time.Minute)
	return map[string]geo.MetricSchema{"car_location": {Geometry: "point", DefaultCRS: "OGC:CRS84", MaxAge: &age, PointAttributes: map[string]string{"speed": "float64", "gear": "string"}}}
}

func TestGeoSlotIsReadyBeforeNativeQuery(t *testing.T) {
	store, err := geo.Open(t.TempDir(), geo.DefaultStoreOptions())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	at := time.UnixMilli(1000)
	putCar(t, store, at.Add(-time.Second), "A", "D", 12, .2, .4)
	putCar(t, store, at.Add(-time.Second), "B", "D", 18, .3, .7)
	native := promqltest.NewTestEngine(t, false, time.Minute, 100)
	opens := 0
	engine := observedEngine{QueryEngine: native, before: func(ctx context.Context, text string, data storage.Queryable) {
		opens++
		const slot = "__geo_slot_1"
		require.Contains(t, text, slot)
		// Inspect exactly what the outer engine can Select before it even starts.
		qr, err := data.Querier(at.UnixMilli(), at.UnixMilli())
		require.NoError(t, err)
		defer qr.Close()
		ss := qr.Select(ctx, true, nil, labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, slot))
		got := map[string]float64{}
		for ss.Next() {
			s := ss.At()
			it := s.Iterator(nil)
			require.Equal(t, chunkenc.ValFloat, it.Next())
			ts, value := it.At()
			require.Equal(t, at.UnixMilli(), ts)
			got[s.Labels().Get("car_id")] = value
			require.Equal(t, chunkenc.ValNone, it.Next())
			require.NoError(t, it.Err())
		}
		require.NoError(t, ss.Err())
		require.Equal(t, map[string]float64{"A": 12, "B": 18}, got)
	}}
	limits := geo.DefaultQueryLimits()
	s := queryservice.NewService(expr.NewParser(parser.Options{}), engine, nil,
		func() *geo.Query { return geo.NewQuery(store.Snapshot(), carSchemas(), limits) },
		func() queryservice.Limits { return queryservice.Limits{Timeout: time.Second, MaxSamples: 100} })
	handler := NewQueryHandler(s, 1)
	const query = `avg(geo_point_value(geo_tsdb(car_location),"speed"))`
	ok := mixedRequest(t.Context(), handler, query, at)
	require.Equal(t, http.StatusOK, ok.Code, ok.Body.String())
	require.Contains(t, ok.Body.String(), `"15"`)
	require.Equal(t, 1, opens)

	// One of the two observations can be read; the native consumer must never see a partial slot.
	limits.MaxObservations = 1
	failed := mixedRequest(t.Context(), handler, query, at)
	require.Equal(t, http.StatusUnprocessableEntity, failed.Code, failed.Body.String())
	require.Equal(t, 1, opens)
}

func TestSelectByKeepsRankedObservation(t *testing.T) {
	opts := geo.DefaultStoreOptions()
	reg := prometheus.NewRegistry()
	opts.Registerer = reg
	store, err := geo.Open(t.TempDir(), opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	at := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)
	for id, speed := range map[string]float64{"A": 18, "B": 0, "C": 23, "D": 8, "E": 16, "F": 4} {
		putCar(t, store, at.Add(-7*time.Second), id, "D", speed, .2, .7)
	}
	const g = `geo_attr_eq(geo_contain(geo_tsdb(car_location),0,0,1,0,1,1,0,1,0,0),"gear","D")`
	const query = `geo_select_by(` + g + `,topk(5,geo_point_value(` + g + `,"speed")),"car_id")`
	native := promql.NewEngine(promql.EngineOpts{MaxSamples: 1000, Timeout: time.Minute})
	t.Cleanup(func() { require.NoError(t, native.Close()) })
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	var calls, snapshots atomic.Int32
	engine := observedEngine{QueryEngine: native, observe: func(ctx context.Context, text string, q promql.Query) {
		calls.Add(1)
		if strings.HasPrefix(text, "topk") {
			once.Do(func() {
				require.Equal(t, 1, strings.Count(text, "__geo_slot_"))
				t.Logf("A8 native_calls=%d slots=%d samples_read=%d series=%d native_peak=%d", calls.Load(), strings.Count(text, "__geo_slot_"), q.Stats().Samples.SamplesRead, q.Stats().Samples.TotalSeries, q.Stats().Samples.PeakSamples)
				close(entered)
				select {
				case <-release:
				case <-ctx.Done():
				}
			})
		}
	}}
	service := queryservice.NewService(expr.NewParser(parser.Options{}), engine, nil, func() *geo.Query {
		snapshots.Add(1)
		return geo.NewQuery(store.Snapshot(), carSchemas(), geo.DefaultQueryLimits())
	}, func() queryservice.Limits { return queryservice.Limits{MaxSamples: 1000, Timeout: 5 * time.Second} })
	h := NewQueryHandler(service, 2)
	first := make(chan *httptest.ResponseRecorder, 1)
	start := time.Now()
	go func() { first <- mixedRequest(t.Context(), h, query, at) }()
	select {
	case <-entered:
	case w := <-first:
		t.Fatalf("query finished before topk: %s", w.Body.String())
	case <-time.After(6 * time.Second):
		t.Fatal("topk did not complete")
	}
	// Commit a later observation in between native ranking and the Geo semi-join.
	putCar(t, store, at.Add(-time.Second), "C", "N", 0, 2, 2)
	close(release)
	w := <-first
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.EqualValues(t, 1, snapshots.Load())
	require.EqualValues(t, 1, calls.Load())
	families, err := reg.Gather()
	require.NoError(t, err)
	var nRead float64
	for _, f := range families {
		if strings.HasSuffix(f.GetName(), "query_observations_total") {
			for _, m := range f.GetMetric() {
				nRead += m.GetCounter().GetValue()
			}
		}
	}
	require.Equal(t, float64(6), nRead)
	t.Logf("A8 fixed snapshot opened once, Geo read %.0f observations, latency including synchronized write %s", nRead, time.Since(start))
	type vehicle struct {
		Time int64
		X, Y float64
		Gear string
	}
	rows := func(w *httptest.ResponseRecorder) map[string]vehicle {
		t.Helper()
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		var reply struct {
			Data struct {
				Observations []struct {
					Labels map[string]string
					Time   int64 `json:"observation_ms"`
					Points []struct {
						X, Y  float64
						Attrs struct{ Gear string }
					}
				}
			}
		}
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &reply))
		got := map[string]vehicle{}
		for _, r := range reply.Data.Observations {
			require.Len(t, r.Points, 1)
			p := r.Points[0]
			got[r.Labels["car_id"]] = vehicle{r.Time, p.X, p.Y, p.Attrs.Gear}
		}
		return got
	}
	old := rows(w)
	require.Len(t, old, 5)
	require.NotContains(t, old, "B")
	require.Equal(t, at.Add(-7*time.Second).UnixMilli(), old["C"].Time)
	require.Equal(t, .2, old["C"].X)
	require.Equal(t, .7, old["C"].Y)
	require.Equal(t, "D", old["C"].Gear)
	newRows := rows(mixedRequest(t.Context(), h, query, at))
	require.Len(t, newRows, 5)
	require.Contains(t, newRows, "B")
	require.NotContains(t, newRows, "C")
}

func TestMixedQueryCumulativeLimits(t *testing.T) {
	store, err := geo.Open(t.TempDir(), geo.DefaultStoreOptions())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	at := time.Unix(0, 0)
	putCar(t, store, at, "A", "D", 12, .3, .4)
	data := promqltest.LoadedStorage(t, "load 1m\nthreshold 10\n")
	t.Cleanup(func() { require.NoError(t, data.Close()) })
	const q = `sum(geo_count(geo_attr_ge(geo_tsdb(car_location),"speed",scalar(max(threshold))))) + vector(1)`
	for _, tc := range []struct {
		name         string
		series, read uint64
		samples      int
		cost         bool
		want         int
	}{
		{"two_stages", 2, 2, 100, true, 200},
		{"combined_series", 1, 2, 100, true, 422},
		{"combined_reads", 2, 1, 100, true, 422},
		{"slot_plus_native_peak", 0, 0, 3, false, 422},
		{"unlimited_reads", 0, 0, 100, false, 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine := promql.NewEngine(promql.EngineOpts{MaxSamples: tc.samples, Timeout: time.Second, EnableQueryCost: tc.cost})
			defer engine.Close()
			engine.SetQueryLimits(tc.series, tc.read, 0)
			serviceSeries := tc.series
			if tc.name == "two_stages" {
				serviceSeries = 10
			} // The engine has already adopted the smaller series limit.
			s := queryservice.NewService(expr.NewParser(parser.Options{}), engine, data, func() *geo.Query { return geo.NewQuery(store.Snapshot(), carSchemas(), geo.DefaultQueryLimits()) }, func() queryservice.Limits {
				return queryservice.Limits{Timeout: time.Second, MaxSamples: tc.samples, MaxSeries: serviceSeries, MaxSamplesRead: tc.read}
			})
			h := NewQueryHandler(s, 1)
			w := mixedRequest(t.Context(), h, q, at)
			require.Equal(t, tc.want, w.Code, w.Body.String())
			if tc.want != 200 {
				t.Log(w.Body.String())
			}
			if tc.name == "combined_series" {
				// The outer scalar consumes the last series. The inner time()
				// scalar has no storage input and can still participate.
				nested := mixedRequest(t.Context(), h, `geo_attr_ge(geo_attr_ge(geo_tsdb(car_location),"speed",time()),"speed",scalar(max(threshold)))`, at)
				require.Equal(t, 200, nested.Code, nested.Body.String())
				require.Contains(t, nested.Body.String(), `"car_id":"A"`)
			}
			retry := mixedRequest(t.Context(), h, "threshold", at)
			require.Equal(t, 200, retry.Code, retry.Body.String())
		})
	}
}

func TestConcurrentMixedQueriesAreIsolated(t *testing.T) {
	store, err := geo.Open(t.TempDir(), geo.DefaultStoreOptions())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	at := time.Unix(0, 0)
	putCar(t, store, at, "A", "D", 12, .2, .7)
	native := promql.NewEngine(promql.EngineOpts{Timeout: time.Second * 10, MaxSamples: 100})
	t.Cleanup(func() { require.NoError(t, native.Close()) })
	entered, release := make(chan struct{}, 2), make(chan struct{})
	active := atomic.NewBool(true)
	engine := observedEngine{QueryEngine: native, observe: func(ctx context.Context, _ string, _ promql.Query) {
		if active.Load() {
			entered <- struct{}{}
			select {
			case <-release:
			case <-ctx.Done():
			}
		}
	}}
	s := queryservice.NewService(expr.NewParser(parser.Options{}), engine, nil, func() *geo.Query { return geo.NewQuery(store.Snapshot(), carSchemas(), geo.DefaultQueryLimits()) }, func() queryservice.Limits { return queryservice.Limits{Timeout: 10 * time.Second, MaxSamples: 100} })
	h := NewQueryHandler(s, 2)
	const low = `avg(geo_point_value(geo_attr_ge(geo_tsdb(car_location),"speed",10),"speed"))`
	const high = `avg(geo_point_value(geo_attr_ge(geo_tsdb(car_location),"speed",20),"speed"))`
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	canceled, other := make(chan *httptest.ResponseRecorder, 1), make(chan *httptest.ResponseRecorder, 1)
	go func() { canceled <- mixedRequest(ctx, h, low, at) }()
	go func() { other <- mixedRequest(t.Context(), h, high, at) }()
	for range 2 {
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatal("both native consumers must enter")
		}
	}
	// Both requests have registered the first slot in their independent storage.
	cancel()
	w := <-canceled
	require.Equal(t, 499, w.Code, w.Body.String())
	active.Store(false)
	close(release)
	w = <-other
	require.Equal(t, 200, w.Code, w.Body.String())
	require.Contains(t, w.Body.String(), `"result":[]`)
	retry := mixedRequest(t.Context(), h, low, at)
	require.Equal(t, 200, retry.Code, retry.Body.String())
	require.Contains(t, retry.Body.String(), `"12"`)
}
