// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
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

// This test runs the release rule and schema through the three shipped programs.
func TestRegionalGeoAlertAndConfig(t *testing.T) {
	server := os.Getenv("GEOPROMETHEUS_TEST_BINARY")
	tool := os.Getenv("GEOPROMETHEUS_PROMTOOL_BINARY")
	ruleFixture := os.Getenv("GEOPROMETHEUS_REGIONAL_RULES")
	geoFixture := os.Getenv("GEOPROMETHEUS_REGIONAL_SCHEMA")
	if server == "" || tool == "" || os.Getenv("GEOPROMETHEUS_ALERTMANAGER_BINARY") == "" || ruleFixture == "" || geoFixture == "" {
		t.Skip("requires the project service, promtool, Alertmanager, and release rules and schema")
	}

	dir := t.TempDir()
	alertmanager, notifications := geoNotificationReceiver(t, dir)
	goodSchema, err := os.ReadFile(geoFixture)
	require.NoError(t, err)
	releaseRules, err := os.ReadFile(ruleFixture)
	require.NoError(t, err)
	// Retain both expressions and their output labels, shortening only the notification wait.
	goodRules := strings.Replace(string(releaseRules), "for: 5m", "for: 3s", 1)
	require.NotEqual(t, string(releaseRules), goodRules)
	configFile := filepath.Join(dir, "prometheus.yml")
	schemaFile := filepath.Join(dir, "geo.yml")
	ruleFile := filepath.Join(dir, "rules.yml")
	config := fmt.Sprintf("global: {evaluation_interval: 1s}\nrule_files: [rules.yml]\nalerting:\n  alertmanagers:\n    - static_configs: [{targets: [%q]}]\n", alertmanager)
	require.NoError(t, os.WriteFile(configFile, []byte(config), 0o600))
	setInput := func(schema, rules string) {
		t.Helper()
		require.NoError(t, os.WriteFile(schemaFile, []byte(schema), 0o600))
		require.NoError(t, os.WriteFile(ruleFile, []byte(rules), 0o600))
	}
	preflight := func(wantError string) {
		t.Helper()
		out, err := exec.CommandContext(t.Context(), tool, "--enable-feature=geo", "--geo.config.file="+schemaFile, "check", "config", configFile).CombinedOutput()
		t.Logf("promtool check config error=%v output=%s", err, out)
		if wantError == "" {
			require.NoError(t, err)
		} else {
			require.Error(t, err)
			require.Contains(t, string(out), wantError)
		}
	}
	setInput(string(goodSchema), goodRules)
	t.Logf("release rule=%s schema=%s; evaluation_interval=1s; effective rules:\n%s", ruleFixture, geoFixture, goodRules)
	preflight("")
	api := openGeoTestAPI(t, configFile, dir)
	api.recordQueries = true
	api.request(t, http.MethodPost, "/-/reload", nil, nil, http.StatusOK)
	t.Log("valid files accepted by promtool, ready service and HTTP reload (200)")

	const region = "forest_17"
	const record = "region:fire_hotspots:count"
	scan := func(source string, timestamp time.Time, points []mapPoint) *geotest.Series {
		members := &geotest.MultiPoint{}
		for _, p := range points {
			members.Points = append(members.Points, &geotest.Point{X: proto.Float64(p.X), Y: proto.Float64(p.Y), Attrs: map[string]*geotest.Attribute{"confidence": numericAttr(.95)}})
		}
		return &geotest.Series{
			Labels:       map[string]string{"__name__": "fire_hotspots", "region": region, "source": source},
			Observations: []*geotest.Observation{{TimestampMs: proto.Int64(timestamp.UnixMilli()), Geometry: &geotest.ScanGeometry{Multipoint: members}}},
		}
	}
	write := func(series ...*geotest.Series) {
		t.Helper()
		raw, err := geotest.Marshal(&geotest.Request{Series: series})
		require.NoError(t, err)
		resp, err := compatWrite(t.Context(), api, compatGeoPath, compatGeoType, raw)
		require.NoError(t, err)
		require.NoError(t, writepb.CheckAcknowledgement(resp, len(series)))
	}
	waitCount := func(want string) {
		t.Helper()
		var rows []geoTestSample
		require.Eventually(t, func() bool {
			rows = api.instant(t, record, time.Now())
			return len(rows) == 1 && rows[0].Value[1] == want
		}, 12*time.Second, 100*time.Millisecond)
		require.Equal(t, map[string]string{"__name__": record, "region": region}, rows[0].Metric)
		t.Logf("standard API recorded labels=%v sample=%v", rows[0].Metric, rows[0].Value)
	}

	badSchema := strings.Replace(string(goodSchema), "geometry: multipoint", "geometry: unknown", 1)
	require.NotEqual(t, string(goodSchema), badSchema)
	const badRule = "groups: [{name: forest-fire, rules: [{record: 'region:fire_hotspots:count', expr: 'geo_tsdb(fire_hotspots)'}]}]"
	pointsA := []mapPoint{{X: 120.1, Y: 31.1}, {X: 120.2, Y: 31.2}}
	pointsB := []mapPoint{{X: 121.1, Y: 32.1}, {X: 121.2, Y: 32.2}}
	for i, tc := range []struct{ name, schema, rules, wantError string }{
		{"invalid metric declaration", badSchema, goodRules, "requires geometry point or multipoint"},
		{"geometry-root rule", string(goodSchema), badRule, "geometry"},
	} {
		setInput(tc.schema, tc.rules)
		preflight(tc.wantError)
		trial := t.TempDir()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		cmd := exec.CommandContext(ctx, server, "--web.listen-address=127.0.0.1:0", "--web.enable-geo-receiver",
			"--config.file="+configFile, "--geo.config.file="+schemaFile, "--storage.tsdb.path="+filepath.Join(trial, "tsdb"), "--storage.geo.path="+filepath.Join(trial, "geo"))
		out, err := cmd.CombinedOutput()
		require.NoError(t, ctx.Err())
		cancel()
		require.Error(t, err)
		require.Contains(t, string(out), tc.wantError)
		t.Logf("%s startup rejected: %v, output=%s", tc.name, err, out)
		reload := api.request(t, http.MethodPost, "/-/reload", nil, nil, http.StatusInternalServerError)
		t.Logf("%s reload HTTP 500: %s", tc.name, reload)
		// A different count on each failure proves a fresh evaluation of the retained rule.
		write(scan("satellite_a", time.Now(), pointsA[:i+1]))
		waitCount(strconv.Itoa(i + 1))
	}
	setInput(string(goodSchema), goodRules)
	api.request(t, http.MethodPost, "/-/reload", nil, nil, http.StatusOK)

	first := time.Now().UTC().Truncate(time.Millisecond)
	second := first.Add(-time.Millisecond)
	write(scan("satellite_a", first, pointsA), scan("satellite_b", second, pointsB))
	waitState := func(want string) {
		t.Helper()
		require.Eventually(t, func() bool {
			raw := api.request(t, http.MethodGet, "/api/v1/rules?type=alert", nil, nil, http.StatusOK)
			var reply struct {
				Data struct {
					Groups []struct {
						Rules []struct{ Name, Health, State string }
					}
				}
			}
			require.NoError(t, json.Unmarshal(raw, &reply))
			for _, group := range reply.Data.Groups {
				for _, rule := range group.Rules {
					if rule.Name == "RegionFireHotspotsHigh" && rule.Health == "ok" && rule.State == want {
						return true
					}
				}
			}
			return false
		}, 15*time.Second, 100*time.Millisecond)
		t.Logf("rule RegionFireHotspotsHigh health=ok state=%s", want)
	}
	waitState("pending")
	waitCount("4")
	waitState("firing")
	receive := func(status string) geoTestAlert {
		t.Helper()
		timeout := time.NewTimer(40 * time.Second)
		defer timeout.Stop()
		for {
			select {
			case alert := <-notifications:
				if alert.Status == status {
					require.Equal(t, region, alert.Labels["region"])
					require.NotContains(t, alert.Labels, "source")
					t.Logf("Alertmanager webhook status=%s labels=%v StartsAt=%s EndsAt=%s", alert.Status, alert.Labels, alert.StartsAt, alert.EndsAt)
					return alert
				}
			case <-timeout.C:
				t.Fatalf("waiting for %s webhook notification", status)
			}
		}
	}
	fired := receive("firing")
	atEvent := api.instant(t, record, fired.StartsAt)
	require.Len(t, atEvent, 1)
	require.Equal(t, "4", atEvent[0].Value[1])
	now := time.Now().UTC()
	write(scan("satellite_a", now, nil), scan("satellite_b", now, nil))
	waitCount("0")
	waitState("inactive")
	resolved := receive("resolved")
	require.True(t, resolved.StartsAt.Equal(fired.StartsAt))
	require.False(t, resolved.EndsAt.Before(now.Truncate(time.Millisecond)))

	// Use only the region and StartsAt from the notification; identify sources in the response.
	query := fmt.Sprintf(`geo_attr_ge(geo_tsdb(fire_hotspots{region=%q}),"confidence",0.9)`, resolved.Labels["region"])
	geometry := api.geometry(t, query, resolved.StartsAt)
	require.Empty(t, geometry.Diagnostics)
	require.Len(t, geometry.Observations, 2)
	expected := map[string]struct {
		at     time.Time
		points []mapPoint
	}{"satellite_a": {first, pointsA}, "satellite_b": {second, pointsB}}
	for _, frame := range geometry.Observations {
		source := frame.Labels["source"]
		want, ok := expected[source]
		require.True(t, ok, "unexpected or duplicate source %q", source)
		delete(expected, source)
		require.Equal(t, region, frame.Labels["region"])
		require.Equal(t, want.at.UnixMilli(), frame.MS)
		require.Len(t, frame.Points, len(want.points))
		for i, p := range frame.Points {
			require.Equal(t, want.points[i].X, p.X)
			require.Equal(t, want.points[i].Y, p.Y)
			require.Equal(t, .95, p.Attrs["confidence"])
		}
	}
	require.Empty(t, expected)
}
