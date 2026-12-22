// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

//go:build geosqlite && cgo

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// The probe is five minutes old. Only the first configuration allows it.
// We read the age test together with the version number stored in SQLite.
const reloadProjection = `10 * (sum(geo_count(geo_tsdb(probe))) or vector(0)) + sum(static_value(static(revisions),"value","id"))`

func reloadProjectionAt(ctx context.Context, api geoTestAPI) (value, version string, err error) {
	body, err := json.Marshal(map[string]string{"query": reloadProjection, "time": time.Now().UTC().Format(time.RFC3339Nano)})
	if err != nil {
		return "", "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, api.base+"/api/geo/v1/query", bytes.NewReader(body))
	if err != nil {
		return "", "", err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := api.client.Do(req)
	if err != nil {
		return "", "", err
	}
	defer res.Body.Close()
	var reply struct {
		Error string
		Data  struct{ Result []geoTestSample }
	}
	if err := json.NewDecoder(res.Body).Decode(&reply); err != nil {
		return "", "", err
	}
	if res.StatusCode != http.StatusOK || len(reply.Data.Result) != 1 || len(reply.Data.Result[0].Value) != 2 {
		return "", "", fmt.Errorf("projection %s: %+v", res.Status, reply)
	}
	return fmt.Sprint(reply.Data.Result[0].Value[1]), res.Header.Get("X-Geo-Static-Version"), nil
}

// Read the stored samples directly. A stepped range query would conceal a
// missed iteration by carrying the previous value forward.
func checkReloadHistory(t *testing.T, api geoTestAPI, selector string, since time.Time, allowed ...string) {
	t.Helper()
	query := url.Values{"query": {selector + "[2m]"}}
	var reply struct {
		Data struct{ Result []struct{ Values [][]any } }
	}
	require.NoError(t, json.Unmarshal(api.request(t, http.MethodGet, "/api/v1/query?"+query.Encode(), nil, nil, http.StatusOK), &reply))
	require.Len(t, reply.Data.Result, 1, selector)
	history := reply.Data.Result[0].Values
	var last int64
	seen := map[string]int{}
	for _, sample := range history {
		ms := int64(math.Round(sample[0].(float64) * 1000))
		if ms < since.UnixMilli() {
			continue
		}
		if last != 0 {
			require.Equal(t, int64(500), ms-last, "%s missed iteration at %d, history=%v", selector, ms, history)
		}
		last = ms
		value := sample[1].(string)
		require.Contains(t, allowed, value, "%s at %d", selector, ms)
		seen[value]++
	}
	for _, value := range allowed {
		require.Positive(t, seen[value], "%s missing %q in %v", selector, value, history)
	}
	t.Logf("%s: observed every 500ms, counts by value %v", selector, seen)
}

func TestGeoReloadStaticAndRulesHTTP(t *testing.T) {
	dir := t.TempDir()
	const config = "global: {evaluation_interval: 500ms}\nrule_files: [rules.yml]\n"
	// updateReference only opens the database in this test's empty directory.
	updateReference(t, dir, "CREATE TABLE revisions(id TEXT, value REAL); INSERT INTO revisions VALUES('x',1);")
	change := func(revision int, fail bool) {
		t.Helper()
		age := "1s"
		if revision == 1 {
			age = "1h"
		}
		updateReference(t, dir, fmt.Sprintf("UPDATE revisions SET value=%d", revision))
		schema := fmt.Sprintf(`max_observations: %d
metrics:
  probe: {geometry: point, max_age: %s}
  heartbeat: {geometry: point, max_age: 1h}
static:
  file: wildfire.sqlite
  tables:
    revisions: {key: id, fields: {id: string, value: float64}}
`, revision, age)
		// Change only the first expression of the first group. Both groups
		// read the same projection twice, in separate rule evaluations.
		rules := fmt.Sprintf(`groups:
  - name: modified
    rules:
      - record: phase
        expr: '%d + %[2]s'
      - record: pair
        expr: '100 * phase + %[2]s'
      - alert: StableReloadAlert
        expr: pair > 0
        for: 1s
        annotations:
          projection: '{{ query %[2]q | first | value }}'
  - name: unchanged
    rules:
      - record: version_first
        expr: '%[2]s'
      - record: version_pair
        expr: '100 * version_first + %[2]s'
`, 100*revision, reloadProjection)
		cfg := config
		if fail {
			cfg = strings.Replace(config, "500ms}", fmt.Sprintf("500ms, query_log_file: %q}", dir), 1)
		}
		writeReloadFiles(t, dir, cfg, schema, rules)
	}
	change(1, false)
	api := openGeoTestAPI(t, filepath.Join(dir, "prometheus.yml"), dir)
	api.writeGeo(t, reloadPoint("probe", time.Now().Add(-5*time.Minute).UnixMilli()))
	defer startReloadWriter(t, api, "heartbeat")()
	const alertName = "StableReloadAlert"
	waitFor := func(pair, unchanged, projection string) time.Time {
		t.Helper()
		var active time.Time
		reloadWait(t, api, func() bool {
			alert := reloadRules(t, api)[alertName]
			if alert.State != "firing" || len(alert.Alerts) != 1 || alert.Alerts[0].Annotations["projection"] != projection {
				return false
			}
			active = alert.Alerts[0].ActiveAt
			for name, want := range map[string]string{"pair": pair, "version_pair": unchanged} {
				rows := api.instant(t, name, time.Now())
				if len(rows) != 1 || rows[0].Value[1] != want {
					return false
				}
			}
			return true
		})
		return active
	}
	since := time.Now()
	active := waitFor("11111", "1111", "11")
	versions := map[string]string{}
	checkProjection := func(want string) {
		t.Helper()
		value, version, err := reloadProjectionAt(t.Context(), api)
		require.NoError(t, err)
		require.Equal(t, want, value)
		require.NotEmpty(t, version)
		if old, ok := versions[value]; ok {
			require.Equal(t, old, version)
		} else {
			for _, prior := range versions {
				require.NotEqual(t, prior, version)
			}
			versions[value] = version
		}
	}
	checkProjection("11")
	type observed struct{ value, version string }
	var results []observed
	var firstError error
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		ticks := time.NewTicker(25 * time.Millisecond)
		defer ticks.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticks.C:
				v, version, err := reloadProjectionAt(t.Context(), api)
				if err != nil {
					firstError = err
					return
				}
				results = append(results, observed{v, version})
			}
		}
	}()
	func() {
		defer func() { close(stop); <-done }()
		updateReference(t, dir, "ALTER TABLE revisions RENAME TO unavailable")
		api.request(t, http.MethodPost, "/-/reload", nil, nil, http.StatusInternalServerError)
		checkProjection("11")
		updateReference(t, dir, "ALTER TABLE unavailable RENAME TO revisions")
		change(2, true)
		api.request(t, http.MethodPost, "/-/reload", nil, nil, http.StatusInternalServerError)
		checkProjection("11")
		checkReloadLimit(t, api, "heartbeat", http.StatusRequestEntityTooLarge)
		waitReloadSample(t, api, "pair")
		rows := api.instant(t, "pair", time.Now())
		require.Len(t, rows, 1)
		t.Logf("after failed reloads: HTTP probe=11, latest pair=%s, expect 11111", rows[0].Value[1])
		require.Equal(t, "11111", rows[0].Value[1])
		require.Equal(t, active, waitFor("11111", "1111", "11"))
		for _, step := range []struct {
			revision               int
			value, pair, unchanged string
		}{
			{2, "2", "20202", "202"},
			{3, "3", "30303", "303"},
			{1, "11", "11111", "1111"},
		} {
			change(step.revision, false)
			api.request(t, http.MethodPost, "/-/reload", nil, nil, http.StatusOK)
			checkProjection(step.value)
			require.Equal(t, active, waitFor(step.pair, step.unchanged, step.value))
			t.Logf("revision %d: modified group=%s, reused group=%s, template projection=%s", step.revision, step.pair, step.unchanged, step.value)
			if step.revision > 1 {
				checkReloadLimit(t, api, "heartbeat", http.StatusNoContent)
			}
		}
	}()
	require.NoError(t, firstError)
	seen := map[string]int{}
	for _, r := range results {
		require.Contains(t, versions, r.value)
		require.Equal(t, versions[r.value], r.version)
		seen[r.value]++
	}
	require.Len(t, seen, 3)
	t.Logf("HTTP projection counts %v, X-Geo-Static-Version %v, activeAt %s", seen, versions, active)
	checkReloadHistory(t, api, "pair", since, "11111", "20202", "30303")
	checkReloadHistory(t, api, "version_pair", since, "1111", "202", "303")
	checkReloadHistory(t, api, `ALERTS_FOR_STATE{alertname="StableReloadAlert"}`, since, strconv.FormatInt(active.Unix(), 10))
	metrics := string(api.request(t, http.MethodGet, "/metrics", nil, nil, http.StatusOK))
	for _, group := range []string{"modified", "unchanged"} {
		label := fmt.Sprintf(`{rule_group="%s;%s"}`, filepath.Join(dir, "rules.yml"), group)
		for _, metric := range []string{"prometheus_rule_group_iterations_missed_total", "prometheus_rule_evaluation_failures_total"} {
			require.Zero(t, reloadMetric(t, metrics, metric+label))
		}
	}
}
