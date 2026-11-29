// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/stretchr/testify/require"

	"github.com/prometheus/prometheus/prompb"
	"github.com/prometheus/prometheus/util/testutil"
)

// Keep both kinds of spatial queries inside remote Select until the server
// shuts down. The native and remote read timeouts exceed the shutdown deadline,
// so neither can release a request on behalf of its actual lifetime owner.
func TestGeoShutdownCancelsRuleAndHTTPQueries(t *testing.T) {
	const ruleMetric, httpMetric = "slow_rule_value", "slow_http_value"
	type remoteRead struct {
		entered  chan struct{}
		canceled chan struct{}
	}
	reads := map[string]remoteRead{}
	for _, name := range []string{ruleMetric, httpMetric} {
		reads[name] = remoteRead{make(chan struct{}, 1), make(chan struct{}, 1)}
	}
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err == nil {
			body, err = snappy.Decode(nil, body)
		}
		var rr prompb.ReadRequest
		if err == nil {
			err = rr.Unmarshal(body)
		}
		if err != nil || len(rr.Queries) != 1 {
			http.Error(w, "invalid remote read request", http.StatusBadRequest)
			return
		}
		for _, m := range rr.Queries[0].Matchers {
			read, ok := reads[m.Value]
			if m.Name != "__name__" || !ok {
				continue
			}
			select {
			case read.entered <- struct{}{}:
			default:
			}
			<-r.Context().Done()
			select {
			case read.canceled <- struct{}{}:
			default:
			}
			return
		}
		http.Error(w, "unexpected remote selector", http.StatusBadRequest)
	}))
	t.Cleanup(remote.Close)
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "prometheus.yml"), fmt.Appendf(nil, `global:
  evaluation_interval: 250ms
rule_files: [rules.yml]
remote_read:
  - url: %s
    read_recent: true
    remote_timeout: 5m
`, remote.URL), 0o600))
	mixed := func(native string) string { return native + " + on(region) geo_count(geo_latest(fire_hotspots, 10m))" }
	require.NoError(t, os.WriteFile(filepath.Join(dir, "rules.yml"), fmt.Appendf(nil, `groups:
  - name: shutdown
    rules:
      - record: shutdown_spatial_rule
        expr: %s
`, mixed(ruleMetric)), 0o600))
	geoConfig := filepath.Join(dir, "geo.yml")
	require.NoError(t, os.WriteFile(geoConfig, []byte("metrics: {fire_hotspots: {geometry: multipoint}}\n"), 0o600))
	addr := fmt.Sprintf("127.0.0.1:%d", testutil.RandomUnprivilegedPort(t))
	base := "http://" + addr
	// This test uses the current go test executable, including race
	// instrumentation when enabled, irrespective of release fixture overrides.
	procCtx, kill := context.WithCancel(t.Context())
	cmd := exec.CommandContext(procCtx, promPath, "-test.main",
		"--config.file="+filepath.Join(dir, "prometheus.yml"), "--geo.config.file="+geoConfig, "--web.listen-address="+addr,
		"--web.enable-lifecycle", "--web.enable-geo-receiver", "--query.max-concurrency=2", "--query.timeout=5m",
		"--storage.geo.path="+filepath.Join(dir, "geo"), "--storage.tsdb.path="+filepath.Join(dir, "tsdb"))
	var logs bytes.Buffer
	cmd.Stdout, cmd.Stderr = &logs, &logs
	require.NoError(t, cmd.Start())
	stopped := make(chan struct{})
	var exitErr error
	go func() { exitErr = cmd.Wait(); close(stopped) }()
	t.Cleanup(func() {
		kill()
		<-stopped
		if t.Failed() {
			t.Log(logs.String())
		}
	})
	client := &http.Client{Timeout: time.Second}
	require.Eventually(t, func() bool {
		resp, err := client.Get(base + "/-/ready")
		if err != nil {
			return false
		}
		resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, readyTimeout, 25*time.Millisecond)
	body, err := json.Marshal(map[string]string{"query": mixed(httpMetric), "time": time.Now().UTC().Format(time.RFC3339Nano)})
	require.NoError(t, err)
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, base+"/api/geo/v1/query", bytes.NewReader(body))
	require.NoError(t, err)
	request.Header.Set("Content-Type", "application/json")
	httpDone := make(chan struct{})
	var httpStatus int
	go func() {
		defer close(httpDone)
		resp, err := http.DefaultClient.Do(request)
		if err == nil {
			httpStatus = resp.StatusCode
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}
	}()
	await := func(ctx context.Context, ch <-chan struct{}, what string) {
		t.Helper()
		select {
		case <-ch:
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %s", what)
		}
	}
	startup, stopStartup := context.WithTimeout(t.Context(), readyTimeout)
	defer stopStartup()
	for name, read := range reads {
		await(startup, read.entered, name+" to enter remote read")
	}
	shutdown, stopShutdown := context.WithTimeout(t.Context(), 10*time.Second)
	defer stopShutdown()
	quit, err := http.NewRequestWithContext(shutdown, http.MethodPost, base+"/-/quit", http.NoBody)
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(quit)
	require.NoError(t, err)
	resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	for name, read := range reads {
		await(shutdown, read.canceled, name+" remote read cancellation")
	}
	await(shutdown, httpDone, "HTTP mixed query to return")
	// Closing the response write deadline during shutdown may also close the
	// client connection before the cancellation status can be sent.
	require.Contains(t, []int{0, 499, http.StatusServiceUnavailable}, httpStatus)
	await(shutdown, stopped, "graceful process exit")
	require.NoError(t, exitErr)
}
