// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo/writepb"
	"github.com/prometheus/prometheus/util/testutil"
)

func TestGeoRuleRestoreHTTP(t *testing.T) {
	dir := t.TempDir()
	const expr = `geo_count(geo_latest(fire_hotspots{region="forest_17",source="satellite_a"}, 10m)) > 0`
	rules := fmt.Sprintf(`groups:
- name: forest
  interval: 250ms
  rules:
  - alert: GeoFiring
    expr: %s
    for: 2s
  - alert: GeoPending
    expr: %s
    for: 10s
`, expr, expr)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "rules.yml"), []byte(rules), 0o600))
	config := filepath.Join(dir, "prometheus.yml")
	require.NoError(t, os.WriteFile(config, []byte("rule_files: [rules.yml]\n"), 0o600))
	geoConfig := filepath.Join(dir, "geo.yml")
	require.NoError(t, os.WriteFile(geoConfig, []byte(`metrics:
    fire_hotspots:
      geometry: multipoint
      identity_labels: [region, source]
`), 0o600))
	addr := fmt.Sprintf("127.0.0.1:%d", testutil.RandomUnprivilegedPort(t))
	api := geoTestAPI{base: "http://" + addr, client: &http.Client{Timeout: 5 * time.Second}}
	args := []string{
		"--config.file=" + config, "--geo.config.file=" + geoConfig, "--web.listen-address=" + addr, "--web.enable-geo-receiver",
		"--storage.geo.path=" + filepath.Join(dir, "geo"), "--storage.tsdb.path=" + filepath.Join(dir, "tsdb"),
		"--rules.alert.for-grace-period=1s", "--rules.alert.for-outage-tolerance=1m",
	}
	start := func() func() {
		t.Helper()
		stop := sync.OnceFunc(startGeoTestServer(t, os.Getenv("GEOPROMETHEUS_TEST_BINARY"), args, api.base, api.client))
		t.Cleanup(stop)
		return stop
	}
	type alert struct {
		Name, Health, State string
		Alerts              []struct{ ActiveAt time.Time }
	}
	states := func() map[string]alert {
		t.Helper()
		raw := api.request(t, http.MethodGet, "/api/v1/rules?type=alert", nil, nil, http.StatusOK)
		var reply struct {
			Data struct{ Groups []struct{ Rules []alert } }
		}
		require.NoError(t, json.Unmarshal(raw, &reply))
		out := map[string]alert{}
		for _, group := range reply.Data.Groups {
			for _, rule := range group.Rules {
				out[rule.Name] = rule
			}
		}
		return out
	}
	stop := start()
	api.writeGeo(t, &writepb.Series{
		Labels: map[string]string{"__name__": "fire_hotspots", "region": "forest_17", "source": "satellite_a"},
		Observations: []*writepb.Observation{{
			TimestampMs: proto.Int64(time.Now().UnixMilli()),
			Geometry: &writepb.Observation_Multipoint{Multipoint: &writepb.MultiPoint{
				Points: []*writepb.Point{{X: proto.Float64(121.47), Y: proto.Float64(31.23)}},
			}},
		}},
	})

	// Wait for persisted progress midway through the longer hold period.
	const state = `ALERTS_FOR_STATE{alertname="GeoPending"}`
	var prior map[string]alert
	require.Eventually(t, func() bool {
		prior = states()
		return prior["GeoFiring"].State == "firing" && prior["GeoPending"].State == "pending" &&
			len(api.instant(t, "timestamp("+state+") - "+state+" >= 5", time.Now())) == 1
	}, 15*time.Second, 50*time.Millisecond)
	require.Len(t, prior["GeoFiring"].Alerts, 1)
	priorFiring := prior["GeoFiring"].Alerts[0].ActiveAt
	stop() // Kill the server and wait for its process to exit. Both stores recover from disk.

	start()
	ready := time.Now()
	var recovered map[string]alert
	require.Eventually(t, func() bool {
		recovered = states()
		return recovered["GeoFiring"].State == "firing" && recovered["GeoPending"].State == "firing"
	}, 15*time.Second, 50*time.Millisecond)
	for _, rule := range recovered {
		require.Equal(t, "ok", rule.Health)
		require.Len(t, rule.Alerts, 1)
	}
	// ALERTS_FOR_STATE stores ActiveAt in whole Unix seconds. A previously
	// firing alert keeps that timestamp, while a pending alert excludes downtime.
	require.Equal(t, priorFiring.Unix(), recovered["GeoFiring"].Alerts[0].ActiveAt.Unix())
	pending := recovered["GeoPending"].Alerts[0].ActiveAt
	elapsed := time.Since(ready)
	require.Less(t, elapsed, 10*time.Second, "held alert waited a full new hold period after restart")
	require.True(t, pending.Before(ready.Add(-2*time.Second)), "pending ActiveAt=%s, ready=%s", pending, ready)
	t.Logf("firing ActiveAt before and after process restart: %s, %s; pending restored ActiveAt=%s, ready=%s, both firing after %s",
		priorFiring, recovered["GeoFiring"].Alerts[0].ActiveAt, pending, ready.UTC(), elapsed.Round(time.Millisecond))
}
