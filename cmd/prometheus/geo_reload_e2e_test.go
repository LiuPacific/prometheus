// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo/geotest"
	"github.com/prometheus/prometheus/geo/writepb"
)

func writeReloadFiles(t *testing.T, dir, config, schema, rules string) {
	t.Helper()
	for name, text := range map[string]string{"prometheus.yml": config, "geo.yml": schema, "rules.yml": rules} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(text), 0o600))
	}
}

func reloadPoint(name string, ms int64) *geotest.Series {
	return &geotest.Series{
		Labels: map[string]string{"__name__": name, "id": "one"},
		Observations: []*geotest.Observation{{
			TimestampMs: &ms,
			Geometry:    &geotest.PointGeometry{Point: &geotest.Point{X: proto.Float64(1), Y: proto.Float64(2)}},
		}},
	}
}

// Write on a separate connection while the server replaces its configuration.
// Stop before withdrawing the metric and propagate the first failed receipt.
func startReloadWriter(t *testing.T, api geoTestAPI, name string) func() {
	t.Helper()
	stop, done := make(chan struct{}), make(chan struct{})
	var count int
	var err error
	go func() {
		defer close(done)
		ticks := time.NewTicker(40 * time.Millisecond)
		defer ticks.Stop()
		for {
			select {
			case <-stop:
				return
			case now := <-ticks.C:
				var raw []byte
				raw, err = geotest.Marshal(&geotest.Request{Series: []*geotest.Series{reloadPoint(name, now.UnixMilli())}})
				if err != nil {
					return
				}
				var resp *http.Response
				resp, err = compatWrite(t.Context(), api, compatGeoPath, compatGeoType, raw)
				if err != nil {
					return
				}
				if err = writepb.CheckAcknowledgement(resp, 1); err != nil {
					return
				}
				count++
			}
		}
	}()
	return func() {
		close(stop)
		<-done
		require.NoError(t, err)
		require.Greater(t, count, 1)
		t.Logf("%s: %d single-point acknowledgements", name, count)
	}
}

type reloadRule struct {
	Name, Health, State, LastError string
	Alerts                         []struct {
		ActiveAt    time.Time
		Annotations map[string]string
	}
}

func reloadRules(t *testing.T, api geoTestAPI) map[string]reloadRule {
	t.Helper()
	var reply struct {
		Data struct {
			Groups []struct{ Rules []reloadRule }
		}
	}
	require.NoError(t, json.Unmarshal(api.request(t, http.MethodGet, "/api/v1/rules", nil, nil, http.StatusOK), &reply))
	result := map[string]reloadRule{}
	for _, g := range reply.Data.Groups {
		for _, r := range g.Rules {
			result[r.Name] = r
		}
	}
	return result
}

func reloadWait(t *testing.T, api geoTestAPI, check func() bool) {
	t.Helper()
	for until := time.Now().Add(10 * time.Second); !check(); time.Sleep(50 * time.Millisecond) {
		if time.Now().After(until) {
			t.Fatalf("expected evaluation did not arrive, current rules: %+v", reloadRules(t, api))
		}
	}
}

// Ignore samples returned by lookback that predate the failed reload.
func waitReloadSample(t *testing.T, api geoTestAPI, metric string) int64 {
	t.Helper()
	after := time.Now().UnixMilli()
	reloadWait(t, api, func() bool {
		rows := api.instant(t, "timestamp("+metric+")", time.Now())
		if len(rows) != 1 {
			return false
		}
		stamp, err := strconv.ParseFloat(rows[0].Value[1].(string), 64)
		require.NoError(t, err)
		return stamp*1000 > float64(after)
	})
	return after
}

func reloadMetric(t *testing.T, metrics, name string) float64 {
	t.Helper()
	for line := range strings.SplitSeq(metrics, "\n") {
		if text, ok := strings.CutPrefix(line, name+" "); ok {
			v, err := strconv.ParseFloat(text, 64)
			require.NoError(t, err)
			return v
		}
	}
	t.Fatalf("missing metric %s", name)
	return 0
}

func checkReloadLimit(t *testing.T, api geoTestAPI, metric string, status int) {
	t.Helper()
	at := time.Now().UnixMilli()
	series := []*geotest.Series{reloadPoint(metric, at-1), reloadPoint(metric, at)}
	for _, s := range series {
		s.Labels["id"] = "limit-check"
	}
	raw, err := geotest.Marshal(&geotest.Request{Series: series})
	require.NoError(t, err)
	resp, err := compatWrite(t.Context(), api, compatGeoPath, compatGeoType, raw)
	require.NoError(t, err)
	require.Equal(t, status, resp.StatusCode)
	if status == http.StatusNoContent {
		require.NoError(t, writepb.CheckAcknowledgement(resp, 2))
	}
}

func TestGeoReloadFailureAndRecoveryHTTP(t *testing.T) {
	dir := t.TempDir()
	events := make(chan geoTestAlert, 32)
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var alerts []geoTestAlert
		if r.URL.Path != "/api/v2/alerts" || json.NewDecoder(r.Body).Decode(&alerts) != nil {
			http.Error(w, "unexpected alert request", http.StatusBadRequest)
			return
		}
		for _, a := range alerts {
			select {
			case events <- a:
			case <-r.Context().Done():
				return
			}
		}
	}))
	t.Cleanup(receiver.Close)
	mainConfig := fmt.Sprintf(`global: {evaluation_interval: 500ms}
rule_files: [rules.yml]
alerting:
  alertmanagers:
    - static_configs: [{targets: [%q]}]
`, strings.TrimPrefix(receiver.URL, "http://"))
	logFailure := strings.Replace(mainConfig, "500ms}", fmt.Sprintf("500ms, query_log_file: %q}", dir), 1)
	const oldSchema = `max_observations: 1
metrics:
  old_object: {geometry: point, max_age: 1h, indexes: {spatial: {scope: latest}}}
`
	const newSchema = `max_observations: 2
metrics:
  new_object: {geometry: point, max_age: 1h}
`
	const oldRules = `groups:
  - name: objects
    rules:
      - record: total_old_object
        expr: sum(geo_count(geo_tsdb(old_object)))
      - alert: OriginalObjectPresent
        expr: total_old_object > 0
        for: 4s
  - name: native
    rules:
      - record: native_marker
        expr: vector(1)
`
	const newRules = `groups:
  - name: objects
    rules:
      - record: total_new_object
        expr: sum(geo_count(geo_tsdb(new_object)))
  - name: native
    rules:
      - record: native_marker
        expr: vector(2)
      - alert: ReplacementActive
        expr: vector(1)
`
	writeReloadFiles(t, dir, mainConfig, oldSchema, oldRules)
	api := openGeoTestAPI(t, filepath.Join(dir, "prometheus.yml"), dir)
	const oldAlert = "OriginalObjectPresent"
	const successTime = "prometheus_config_last_reload_success_timestamp_seconds"
	checkMetrics := func(success int, indexed bool) float64 {
		t.Helper()
		metrics := string(api.request(t, http.MethodGet, "/metrics", nil, nil, http.StatusOK))
		require.Equal(t, float64(success), reloadMetric(t, metrics, "prometheus_config_last_reload_successful"))
		require.Equal(t, indexed, strings.Contains(metrics, `prometheus_geo_spatial_index_ready{metric="old_object",scope="latest"}`))
		return reloadMetric(t, metrics, successTime)
	}
	hasValue := func(expr, value string) bool {
		rows := api.instant(t, expr, time.Now())
		return len(rows) == 1 && rows[0].Value[1] == value
	}
	initial := checkMetrics(1, true)
	var active time.Time
	func() {
		defer startReloadWriter(t, api, "old_object")()
		reloadWait(t, api, func() bool {
			r := reloadRules(t, api)[oldAlert]
			if r.State != "pending" || len(r.Alerts) != 1 || !hasValue("native_marker", "1") {
				return false
			}
			active = r.Alerts[0].ActiveAt
			return true
		})
		for _, tc := range []struct{ name, config, schema, rules string }{
			{"replace on log failure", logFailure, newSchema, newRules},
			{"main syntax", "global: [", newSchema, newRules},
			{"receiver syntax", mainConfig, "metrics: [", newRules},
			{"receiver limits", mainConfig, "max_observations: 0", newRules},
			{"static database", mainConfig, newSchema + "static: {file: missing.sqlite, tables: {limits: {key: id, fields: {id: string}}}}\n", newRules},
			{"rule syntax", mainConfig, newSchema, "groups: ["},
			{"withdraw all on log failure", logFailure, newSchema, "groups: []"},
			{"retry on log failure", logFailure, newSchema, newRules},
		} {
			writeReloadFiles(t, dir, tc.config, tc.schema, tc.rules)
			msg := api.request(t, http.MethodPost, "/-/reload", nil, nil, http.StatusInternalServerError)
			t.Logf("%s: HTTP 500 %s", tc.name, msg)
			require.Equal(t, initial, checkMetrics(0, true))
			checkReloadLimit(t, api, "old_object", http.StatusRequestEntityTooLarge)
			after := waitReloadSample(t, api, "total_old_object")
			current := reloadRules(t, api)
			require.Len(t, current, 3)
			for _, name := range []string{oldAlert, "total_old_object", "native_marker"} {
				require.Equal(t, "ok", current[name].Health, "%s: %s", name, current[name].LastError)
			}
			require.Len(t, current[oldAlert].Alerts, 1)
			require.Equal(t, active, current[oldAlert].Alerts[0].ActiveAt)
			require.True(t, hasValue("native_marker", "1"))
			require.Empty(t, api.instant(t, "total_new_object[1m]", time.Now()))
			require.Empty(t, api.instant(t, `ALERTS{alertname="ReplacementActive"}[1m]`, time.Now()))
			require.Len(t, api.projectInstant(t, "geo_count(geo_tsdb(old_object))", time.Now()), 1)
			t.Logf("after %s: old samples advanced past %d ms, three healthy rules, activeAt=%s, new rule outputs absent, config success=0, previous success=%.6f", tc.name, after, active, initial)
		}
		reloadWait(t, api, func() bool { return reloadRules(t, api)[oldAlert].State == "firing" })
		require.True(t, hasValue(`ALERTS_FOR_STATE{alertname="OriginalObjectPresent"}`, strconv.FormatInt(active.Unix(), 10)))
		select {
		case event := <-events:
			require.Equal(t, oldAlert, event.Labels["alertname"])
			require.InDelta(t, active.Add(4*time.Second).UnixMilli(), event.StartsAt.UnixMilli(), 1)
			require.True(t, event.EndsAt.After(event.StartsAt))
			t.Logf("activeAt=%s, firing notification startsAt=%s", active, event.StartsAt)
		case <-time.After(10 * time.Second):
			t.Fatal("missing firing notification")
		}
		// A second failure after firing must not restart the episode.
		api.request(t, http.MethodPost, "/-/reload", nil, nil, http.StatusInternalServerError)
		require.Equal(t, initial, checkMetrics(0, true))
		old := reloadRules(t, api)[oldAlert]
		require.Equal(t, "firing", old.State)
		require.Len(t, old.Alerts, 1)
		require.Equal(t, active, old.Alerts[0].ActiveAt)
		require.Empty(t, events)
	}()
	// Fix only the query log path. Rule files and declarations are identical
	// to those present on disk at the last failed reload.
	require.NoError(t, os.WriteFile(filepath.Join(dir, "prometheus.yml"), []byte(mainConfig), 0o600))
	repairTime := time.Now().UnixMilli()
	api.request(t, http.MethodPost, "/-/reload", nil, nil, http.StatusOK)
	recovered := checkMetrics(1, false)
	require.Greater(t, recovered, initial)
	checkReloadLimit(t, api, "new_object", http.StatusNoContent)
	reloadWait(t, api, func() bool { return hasValue("total_new_object", "1") && hasValue("native_marker", "2") })
	current := reloadRules(t, api)
	require.Equal(t, "ok", current["total_new_object"].Health)
	require.NotContains(t, current, "total_old_object")
	require.NotContains(t, current, oldAlert)
	select {
	case event := <-events:
		require.Equal(t, "ReplacementActive", event.Labels["alertname"])
		require.GreaterOrEqual(t, event.StartsAt.UnixMilli(), repairTime)
		t.Logf("replacement alert startsAt=%s after repair at %s", event.StartsAt, time.UnixMilli(repairTime).UTC())
	case <-time.After(10 * time.Second):
		t.Fatal("missing notification after recovery")
	}
	t.Logf("HTTP 200 after log repair, successful timestamp %.6f -> %.6f, healthy replacement and updated native group", initial, recovered)
	writeReloadFiles(t, dir, mainConfig, newSchema, "groups: []")
	api.request(t, http.MethodPost, "/-/reload", nil, nil, http.StatusOK)
	require.Empty(t, reloadRules(t, api))
}
