// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo/writepb"
	"github.com/prometheus/prometheus/util/testutil"
)

type geoTestAlert struct {
	Labels           map[string]string
	StartsAt, EndsAt time.Time
	Status           string
}

func geoNotificationReceiver(t *testing.T, dir string) (string, <-chan geoTestAlert) {
	t.Helper()
	binary := os.Getenv("GEOPROMETHEUS_ALERTMANAGER_BINARY")
	events := make(chan geoTestAlert, 64)
	hook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var alerts []geoTestAlert
		var err error
		if binary == "" {
			if r.URL.Path != "/api/v2/alerts" {
				http.NotFound(w, r)
				return
			}
			err = json.NewDecoder(r.Body).Decode(&alerts)
		} else {
			var group struct{ Alerts []geoTestAlert }
			err = json.NewDecoder(r.Body).Decode(&group)
			alerts = group.Alerts
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		for _, a := range alerts {
			if a.Labels["alertname"] == "RegionFireHotspotsHigh" {
				select {
				case events <- a:
				case <-r.Context().Done():
					return
				}
			}
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(hook.Close)
	if binary == "" {
		return strings.TrimPrefix(hook.URL, "http://"), events
	}

	addr := fmt.Sprintf("127.0.0.1:%d", testutil.RandomUnprivilegedPort(t))
	path := filepath.Join(dir, "alertmanager.yml")
	cfg := fmt.Sprintf("route:\n  receiver: local-hook\n  group_by: [alertname]\n  group_wait: 0s\n  group_interval: 1s\n  repeat_interval: 1h\nreceivers:\n  - name: local-hook\n    webhook_configs:\n      - url: %s\n        send_resolved: true\n", hook.URL)
	require.NoError(t, os.WriteFile(path, []byte(cfg), 0o600))
	cmd := commandWithLogging(t, nil, binary, "--config.file="+path, "--storage.path="+filepath.Join(dir, "am"), "--cluster.listen-address=", "--web.listen-address="+addr)
	require.NoError(t, cmd.Start())
	cl := &http.Client{Timeout: time.Second}
	require.Eventually(t, func() bool {
		r, e := cl.Get("http://" + addr + "/-/ready")
		if e != nil {
			return false
		}
		r.Body.Close()
		return r.StatusCode == http.StatusOK
	}, 10*time.Second, 50*time.Millisecond)
	t.Log("routing notifications through a real Alertmanager and a loopback webhook receiver")
	return addr, events
}

func TestGeoRulesNotifyHTTP(t *testing.T) {
	dir := t.TempDir()
	addr, events := geoNotificationReceiver(t, dir)
	const selector = `fire_hotspots{region="forest_17",source="satellite_a"}`
	const count = `geo_count(geo_attr_ge(geo_latest(` + selector + `, 10m), "confidence", 0.9))`
	const recorded = "region_fire_hotspots_high_confidence"
	// A short live interval exercises the notifier; the rule-group test uses exact minute ticks.
	rules := fmt.Sprintf("groups:\n  - name: forest-fire\n    interval: 1s\n    rules:\n      - record: %s\n        expr: %s\n      - alert: RegionFireHotspotsHigh\n        expr: %s > 3\n        for: 2s\n      - alert: RegionFireHotspotsHighDirect\n        expr: %s > 3\n        for: 2s\n", recorded, count, recorded, count)
	interval, hold := time.Second, 2*time.Second
	if fixture := os.Getenv("GEOPROMETHEUS_TEST_RULES"); fixture != "" {
		original, err := os.ReadFile(fixture)
		require.NoError(t, err)
		rules = string(original)
		interval, hold = time.Minute, 5*time.Minute
	}
	rulePath := filepath.Join(dir, "fire.yml")
	setRules := func(s string) { require.NoError(t, os.WriteFile(rulePath, []byte(s), 0o600)) }
	cfg := filepath.Join(dir, "prometheus.yml")
	text := fmt.Sprintf("global:\n  evaluation_interval: 1s\nrule_files: [%q]\nalerting:\n  alertmanagers:\n    - static_configs:\n        - targets: [%q]\n", rulePath, addr)
	geoConfig := filepath.Join(dir, "geo.yml")
	require.NoError(t, os.WriteFile(geoConfig, []byte("metrics:\n    fire_hotspots:\n      geometry: multipoint\n      identity_labels: [region, source]\n      point_attributes: {confidence: float64}\n"), 0o600))
	require.NoError(t, os.WriteFile(cfg, []byte(text), 0o600))
	const invalid = `geo_latest(fire_hotspots,2m)`
	bad := strings.Replace(rules, count, invalid, 1)
	require.NotEqual(t, rules, bad)
	setRules(bad)
	binary := os.Getenv("GEOPROMETHEUS_TEST_BINARY")
	args := []string{"--config.file=" + cfg, "--geo.config.file=" + geoConfig, "--web.enable-geo-receiver", "--web.listen-address=127.0.0.1:0", "--storage.tsdb.path=" + filepath.Join(dir, "preflight-tsdb"), "--storage.geo.path=" + filepath.Join(dir, "preflight-geo")}
	if binary == "" {
		binary = promPath
		args = append([]string{"-test.main"}, args...)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	message, err := exec.CommandContext(ctx, binary, args...).CombinedOutput()
	require.Error(t, err)
	require.NoError(t, ctx.Err())
	require.Contains(t, string(message), "geometry")
	setRules(rules)
	api := openGeoTestAPI(t, cfg, dir)
	labels := map[string]string{"__name__": "fire_hotspots", "region": "forest_17", "source": "satellite_a"}
	writeScan := func(at time.Time, n int) {
		var points []*writepb.Point
		for i := range n {
			points = append(points, &writepb.Point{X: proto.Float64(float64(i)), Y: proto.Float64(31.23), Attrs: map[string]*writepb.Attribute{"confidence": {Value: &writepb.Attribute_Number{Number: .95}}}})
		}
		api.writeGeo(t, &writepb.Series{Labels: labels, Observations: []*writepb.Observation{{TimestampMs: proto.Int64(at.UnixMilli()), Geometry: &writepb.Observation_Multipoint{Multipoint: &writepb.MultiPoint{Points: points}}}}})
	}
	first := time.Now().UTC().Truncate(time.Millisecond)
	writeScan(first, 4)
	type ruleStatus struct {
		Name, Health, State, LastError string
		Alerts                         []struct{ ActiveAt time.Time }
	}
	states := func() map[string]ruleStatus {
		raw := api.request(t, http.MethodGet, "/api/v1/rules", nil, nil, 200)
		var res struct {
			Data struct {
				Groups []struct{ Rules []ruleStatus }
			}
		}
		require.NoError(t, json.Unmarshal(raw, &res))
		byName := map[string]ruleStatus{}
		for _, group := range res.Data.Groups {
			for _, r := range group.Rules {
				byName[r.Name] = r
			}
		}
		return byName
	}
	const high = "RegionFireHotspotsHigh"
	require.Eventually(t, func() bool { return states()[high].State == "pending" }, interval+5*time.Second, 100*time.Millisecond)
	active := states()[high].Alerts
	require.Len(t, active, 1)
	t.Logf("pending activeAt=%s, interval=%s, hold=%s", active[0].ActiveAt.UTC().Format(time.RFC3339Nano), interval, hold)
	setRules(bad)
	api.request(t, http.MethodPost, "/-/reload", nil, nil, 500)
	require.Len(t, states(), 3)
	require.Eventually(t, func() bool { return states()[high].State == "firing" }, hold+interval+5*time.Second, 250*time.Millisecond)
	setRules(rules)
	api.request(t, http.MethodPost, "/-/reload", nil, nil, 200)
	next := func(resolved bool) geoTestAlert {
		timer := time.NewTimer(interval + 35*time.Second)
		defer timer.Stop()
		for {
			select {
			case a := <-events:
				isResolved := a.Status == "resolved" || (a.Status == "" && !a.EndsAt.IsZero() && !a.EndsAt.After(time.Now()))
				if isResolved == resolved {
					return a
				}
			case <-timer.C:
				t.Fatalf("timed out waiting for notification resolved=%t", resolved)
			}
		}
	}
	fired := next(false)
	require.Equal(t, "forest_17", fired.Labels["region"])
	require.Equal(t, "satellite_a", fired.Labels["source"])
	require.False(t, fired.StartsAt.Before(first))
	// Alertmanager transports milliseconds; scheduler timestamps can include finer precision.
	require.InDelta(t, hold.Milliseconds(), fired.StartsAt.Sub(active[0].ActiveAt).Milliseconds(), 1)
	v := api.instant(t, recorded, fired.StartsAt)
	require.Len(t, v, 1)
	require.Equal(t, "4", v[0].Value[1])
	require.Equal(t, map[string]string{"__name__": recorded, "region": "forest_17", "source": "satellite_a"}, v[0].Metric)
	writeScan(time.Now(), 0)
	resolved := next(true)
	require.True(t, resolved.StartsAt.Equal(fired.StartsAt))
	require.Eventually(t, func() bool { return states()[high].State == "inactive" }, interval+5*time.Second, 250*time.Millisecond)
	v = api.instant(t, recorded, time.Now())
	require.Len(t, v, 1)
	require.Equal(t, "0", v[0].Value[1])
	// Rebuild the historical map request from the notification itself after resolution.
	q := fmt.Sprintf(`geo_attr_ge(geo_latest(fire_hotspots{region=%q,source=%q},10m),"confidence",0.9)`, resolved.Labels["region"], resolved.Labels["source"])
	var history struct{ Data mapResponse }
	require.NoError(t, json.Unmarshal(api.mapAt(t, q, resolved.StartsAt, 200), &history))
	require.Empty(t, history.Data.Diagnostics)
	require.Len(t, history.Data.Observations, 1)
	frame := history.Data.Observations[0]
	require.Equal(t, first.UnixMilli(), frame.MS)
	require.Len(t, frame.Points, 4)
	for i, p := range frame.Points {
		require.Equal(t, float64(i), p.X)
		require.Equal(t, .95, p.Attrs["confidence"])
	}
	setRules(strings.ReplaceAll(rules, "10m", "1ms"))
	api.request(t, http.MethodPost, "/-/reload", nil, nil, 200)
	require.Eventually(t, func() bool {
		r := states()[high+"Direct"]
		return r.Health == "err" && strings.Contains(r.LastError, "stale")
	}, interval+5*time.Second, 250*time.Millisecond)
	t.Logf("rule preflight and bad reload rejected geometry; pending -> firing -> inactive; %s=4 then 0; direct stale evaluation failed; notification for %s/%s at %s recovered all four points after resolution", recorded, resolved.Labels["region"], resolved.Labels["source"], resolved.StartsAt.UTC().Format(time.RFC3339Nano))
}
