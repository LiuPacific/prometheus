// Copyright The Prometheus Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package rules

import (
	"context"
	"fmt"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo"
	"github.com/prometheus/prometheus/geo/expr"
	"github.com/prometheus/prometheus/geo/geotest"
	"github.com/prometheus/prometheus/geo/queryservice"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/tsdb"
)

// Drive the same file loader, evaluator, disk stores, and for-state recovery as a
// running server, with explicit rule evaluation times instead of wall clock sleeps.
func TestGeoRuleGroup(t *testing.T) {
	const count = `sum by (region,source) (geo_count(geo_attr_ge(geo_latest(fire_hotspots{region="forest_17",source="satellite_a"}, 10m), "confidence", scalar(avg(confidence_threshold)))))`
	dir := t.TempDir()
	file := filepath.Join(dir, "rules.yml")
	body := fmt.Sprintf(`groups:
- name: forest
  interval: 1m
  rules:
  - record: region_fire_hotspots_high_confidence
    expr: %s
  - alert: FireDirect
    expr: %s > 3
    for: 5m
  - alert: FireRecorded
    expr: region_fire_hotspots_high_confidence > 3
    for: 5m
- name: offset
  interval: 1m
  query_offset: 2m
  rules:
  - record: fire_lagged
    expr: %s
`, count, count, count)
	require.NoError(t, os.WriteFile(file, []byte(body), 0o600))
	base := time.Date(2026, 11, 28, 10, 0, 0, 0, time.UTC)
	at := func(minute int) time.Time { return base.Add(time.Duration(minute) * time.Minute) }
	ctx := t.Context()
	schemas := map[string]geo.MetricSchema{"fire_hotspots": {
		Geometry: "multipoint", IdentityLabels: []string{"region", "source"},
		PointAttributes: map[string]string{"confidence": "float64"},
	}}
	var (
		db            *tsdb.DB
		store         *geo.Store
		group, offset *Group
		query         QueryFunc
	)
	closeStores := func() {
		if store != nil {
			require.NoError(t, store.Close())
			store = nil
		}
		if db != nil {
			require.NoError(t, db.Close())
			db = nil
		}
	}
	t.Cleanup(closeStores)
	open := func() {
		t.Helper()
		var err error
		db, err = tsdb.Open(filepath.Join(dir, "tsdb"), nil, nil, nil, nil)
		require.NoError(t, err)
		store, err = geo.Open(filepath.Join(dir, "geo"), geo.DefaultStoreOptions())
		require.NoError(t, err)
		engine := promql.NewEngine(promql.EngineOpts{MaxSamples: 10000, Timeout: time.Minute})
		t.Cleanup(func() { require.NoError(t, engine.Close()) })
		svc := queryservice.NewService(expr.NewParser(parser.Options{}), engine, db, func() *geo.Query {
			return geo.NewQuery(store.Snapshot(), schemas, geo.DefaultQueryLimits())
		}, func() queryservice.Limits { return queryservice.Limits{Timeout: time.Minute, MaxSamples: 10000} })
		query = svc.RuleQuery(EngineQueryFunc(engine, db), func(ctx context.Context) (context.Context, func()) { return ctx, func() {} })
		manager := NewManager(&ManagerOptions{
			Parser: expr.NewRuleParser(parser.Options{}), QueryFunc: query, Queryable: db, AppendableV2: db, Context: ctx,
			ExternalURL: &url.URL{}, NotifyFunc: func(context.Context, string, ...*Alert) {},
			OutageTolerance: time.Hour,
		})
		groups, errs := manager.LoadGroups(time.Minute, labels.EmptyLabels(), "", nil, false, file)
		require.Empty(t, errs)
		group = groups[GroupKey(file, "forest")]
		offset = groups[GroupKey(file, "offset")]
	}
	writeScan := func(ts time.Time, confidence ...float64) {
		t.Helper()
		mp := &geotest.MultiPoint{}
		for i, v := range confidence {
			mp.Points = append(mp.Points, &geotest.Point{
				X: proto.Float64(float64(i)), Y: proto.Float64(31),
				Attrs: map[string]*geotest.Attribute{"confidence": {Value: &geotest.NumberValue{Number: v}}},
			})
		}
		raw, err := geotest.Marshal(&geotest.Request{Series: []*geotest.Series{{Labels: map[string]string{"__name__": "fire_hotspots", "region": "forest_17", "source": "satellite_a"}, Observations: []*geotest.Observation{{TimestampMs: proto.Int64(ts.UnixMilli()), Geometry: &geotest.ScanGeometry{Multipoint: mp}}}}}})
		require.NoError(t, err)
		opts := geo.DefaultReceiverOptions()
		opts.Metrics = schemas
		h, err := geo.NewReceiver(store, opts)
		require.NoError(t, err)
		req, err := geotest.HTTPRequest(raw)
		require.NoError(t, err)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		require.Equal(t, 204, w.Code, w.Body.String())
	}
	checkRecord := func(name string, ts time.Time, want float64) {
		t.Helper()
		v, err := query(ctx, name, ts)
		require.NoError(t, err)
		require.Len(t, v, 1)
		require.Equal(t, labels.FromStrings("__name__", name, "region", "forest_17", "source", "satellite_a"), v[0].Metric)
		require.Equal(t, want, v[0].F)
		// Verify the sample was actually written at ts (selectors have a lookback).
		v, err = query(ctx, "timestamp("+name+")", ts)
		require.NoError(t, err)
		require.Len(t, v, 1)
		require.Equal(t, float64(ts.Unix()), v[0].F)
	}
	checkState := func(state AlertState) {
		t.Helper()
		rules := group.AlertingRules()
		require.Len(t, rules, 2)
		for _, rule := range rules {
			require.NoError(t, rule.LastError(), rule.Name())
			require.Equal(t, state, rule.State(), rule.Name())
			if state != StateInactive {
				active := rule.ActiveAlerts()
				require.Len(t, active, 1)
				require.Equal(t, base, active[0].ActiveAt)
				require.Equal(t, float64(4), active[0].Value)
			}
		}
	}

	open()
	// An alert template can call query with an expression assembled at
	// evaluation time, independently of the rule file's validated expr.
	for templateQuery, message := range map[string]string{
		"geo_latest(fire_hotspots, 10m)": "rule result is not a vector or scalar",
		"(" + count + ")[2m:1m]":         "unsupported mixed expression",
	} {
		_, err := query(ctx, templateQuery, base)
		require.ErrorContains(t, err, message)
	}
	// The rule uses a native threshold subtree, a Geo subtree, and a native sum.
	app := db.Appender(ctx)
	for _, minute := range []int{-1, 3, 7, 11, 15} {
		_, err := app.Append(0, labels.FromStrings("__name__", "confidence_threshold"), at(minute).UnixMilli(), .9)
		require.NoError(t, err)
	}
	require.NoError(t, app.Commit())
	writeScan(base, 0.90, 0.94, 0.96, 0.98, 0.81)
	group.RestoreForState(at(-1))
	for i := range 6 {
		group.Eval(ctx, at(i))
		checkRecord("region_fire_hotspots_high_confidence", at(i), 4)
		if i < 5 {
			checkState(StatePending)
		} else {
			checkState(StateFiring)
			for _, a := range group.AlertingRules() {
				require.Equal(t, at(5), a.ActiveAlerts()[0].FiredAt)
			}
		}
	}

	// Restart both storage engines and recreate the rule manager.
	closeStores()
	open()
	group.Eval(ctx, at(6))
	group.Eval(ctx, at(7))
	group.RestoreForState(at(7))
	group.Eval(ctx, at(8))
	checkState(StateFiring)
	checkRecord("region_fire_hotspots_high_confidence", at(8), 4)

	group.Eval(ctx, at(11))
	// An expired observation yields an empty vector. The recording rule marks
	// its former output stale and both alerts resolve on this evaluation.
	for _, r := range group.Rules() {
		require.NoError(t, r.LastError())
		require.Equal(t, HealthGood, r.Health())
	}
	checkState(StateInactive)
	v, err := query(ctx, "region_fire_hotspots_high_confidence", at(11))
	require.NoError(t, err)
	require.Empty(t, v)

	writeScan(at(12))
	group.Eval(ctx, at(12))
	checkRecord("region_fire_hotspots_high_confidence", at(12), 0)
	checkState(StateInactive)
	offset.Eval(ctx, at(12))
	checkRecord("fire_lagged", at(10), 4)
	offset.Eval(ctx, at(14))
	checkRecord("fire_lagged", at(12), 0)
}
