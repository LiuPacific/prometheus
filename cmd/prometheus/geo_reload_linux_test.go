// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/prometheus/prometheus/util/testutil"
)

func geoServerArgs(t *testing.T, dir string, port int, extra ...string) (string, []string) {
	t.Helper()
	binary := os.Getenv("GEOPROMETHEUS_TEST_BINARY")
	var args []string
	if binary == "" {
		binary = promPath
		args = []string{"-test.main"}
	}
	args = append(args, fmt.Sprintf("--web.listen-address=127.0.0.1:%d", port), "--web.enable-lifecycle",
		"--config.file="+filepath.Join(dir, "prometheus.yml"), "--web.enable-geo-receiver",
		"--storage.tsdb.path="+filepath.Join(dir, "tsdb"), "--storage.geo.path="+filepath.Join(dir, "geo"))
	return binary, append(args, extra...)
}

func TestGeoQuitDuringInitialLoad(t *testing.T) {
	// Opening the query log blocks until a reader opens the FIFO, after
	// preparation but before the first commit would release reloadReady.
	dir := t.TempDir()
	fifo := filepath.Join(dir, "query.log")
	require.NoError(t, unix.Mkfifo(fifo, 0o600))
	writeReloadFiles(t, dir, "global: {query_log_file: query.log}", "", "")
	port := testutil.RandomUnprivilegedPort(t)
	binary, args := geoServerArgs(t, dir, port)
	ctx, cancel := context.WithTimeout(t.Context(), readyTimeout)
	defer cancel()
	proc := exec.CommandContext(ctx, binary, args...)
	logs, err := os.CreateTemp(dir, "startup")
	require.NoError(t, err)
	defer logs.Close()
	proc.Stdout, proc.Stderr = logs, logs
	require.NoError(t, proc.Start())
	done := make(chan error, 1)
	go func() { done <- proc.Wait() }()
	waitForLog := func(message string) {
		t.Helper()
		require.Eventually(t, func() bool {
			data, err := os.ReadFile(logs.Name())
			return err == nil && bytes.Contains(data, []byte(message))
		}, 8*time.Second, 10*time.Millisecond, message)
	}
	waitForLog("Loading configuration file")
	waitForLog("Start listening for connections")
	api := geoTestAPI{base: fmt.Sprintf("http://127.0.0.1:%d", port), client: &http.Client{Timeout: 5 * time.Second}}
	api.request(t, http.MethodGet, "/-/ready", nil, nil, http.StatusServiceUnavailable)
	api.request(t, http.MethodPost, "/-/quit", nil, nil, http.StatusOK)
	waitForLog("Stopping rule manager")
	reader, err := os.OpenFile(fifo, os.O_RDONLY|unix.O_NONBLOCK, 0)
	require.NoError(t, err)
	defer reader.Close()
	select {
	case err := <-done:
		data, readErr := os.ReadFile(logs.Name())
		require.NoError(t, readErr)
		require.NoError(t, err, "%s", data)
		require.NotContains(t, string(data), "Server is ready to receive web requests")
	case <-time.After(5 * time.Second):
		t.Fatal("HTTP quit blocked waiting for initial configuration")
	}
}

func TestGeoReloadTriggers(t *testing.T) {
	for _, trigger := range []string{"SIGHUP", "automatic"} {
		t.Run(trigger, func(t *testing.T) {
			dir := t.TempDir()
			const config = "global: {evaluation_interval: 250ms}\nrule_files: ['rules*.yml']\n"
			const schema = "metrics: {heartbeat: {geometry: point}}\n"
			const original = "groups: [{name: first, rules: [{record: count_old, expr: 'vector(1)'}]}]\n"
			const addition = "groups: [{name: second, rules: [{record: count_new, expr: 'vector(2)'}]}]\n"
			writeReloadFiles(t, dir, config, schema+"max_observations: 1\n", original)
			port := testutil.RandomUnprivilegedPort(t)
			api := geoTestAPI{base: fmt.Sprintf("http://127.0.0.1:%d", port), client: &http.Client{Timeout: 5 * time.Second}}
			geoPath := filepath.Join(dir, "geo.yml")
			binary, args := geoServerArgs(t, dir, port, "--geo.config.file="+geoPath)
			if trigger == "automatic" {
				args = append(args, "--config.auto-reload", "--config.auto-reload-interval=1s")
			}
			proc := commandWithLogging(t, nil, binary, args...)
			require.NoError(t, proc.Start())
			waitForPrometheusReady(t, port)
			run := func(success float64) {
				t.Helper()
				if trigger == "SIGHUP" {
					require.NoError(t, proc.Process.Signal(syscall.SIGHUP))
				}
				reloadWait(t, api, func() bool { return verifyConfigReloadMetric(t, api.base, success) })
			}
			stamp := func() float64 {
				body := api.request(t, http.MethodGet, "/metrics", nil, nil, http.StatusOK)
				return reloadMetric(t, string(body), "prometheus_config_last_reload_success_timestamp_seconds")
			}
			initial := stamp()
			checkReloadLimit(t, api, "heartbeat", http.StatusRequestEntityTooLarge)
			// Reject the candidate before the second glob match can run.
			require.NoError(t, os.WriteFile(geoPath, []byte("max_observations: 0\n"), 0o600))
			extra := filepath.Join(dir, "rules-extra.yml")
			require.NoError(t, os.WriteFile(extra, []byte(addition), 0o600))
			run(0)
			require.Equal(t, initial, stamp())
			require.Contains(t, reloadRules(t, api), "count_old")
			require.NotContains(t, reloadRules(t, api), "count_new")
			checkReloadLimit(t, api, "heartbeat", http.StatusRequestEntityTooLarge)
			require.NoError(t, os.WriteFile(geoPath, []byte(schema+"max_observations: 2\n"), 0o600))
			run(1)
			require.Greater(t, stamp(), initial)
			checkReloadLimit(t, api, "heartbeat", http.StatusNoContent)
			reloadWait(t, api, func() bool { return reloadRules(t, api)["count_new"].Health == "ok" })
			require.NoError(t, os.Remove(extra))
			run(1)
			reloadWait(t, api, func() bool { return len(reloadRules(t, api)) == 1 })
			require.Contains(t, reloadRules(t, api), "count_old")
			if trigger == "automatic" {
				latest := stamp()
				time.Sleep(1500 * time.Millisecond)
				require.Equal(t, latest, stamp(), "unchanged files triggered another reload")
			}
		})
	}
}

func TestGeoStartupBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name, config, schema, failure string
	}{
		{"default", "{}", "", ""},
		{"invalid schema", "{}", "max_observations: 0", "Error loading Geo configuration"},
		{"invalid query log", "global: {query_log_file: .}", "", "Failed to apply configuration"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			port := testutil.RandomUnprivilegedPort(t)
			writeReloadFiles(t, dir, tc.config, tc.schema, "")
			binary, args := geoServerArgs(t, dir, port)
			if tc.schema != "" {
				args = append(args, "--geo.config.file="+filepath.Join(dir, "geo.yml"))
			}
			if tc.failure != "" {
				ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
				defer cancel()
				out, err := exec.CommandContext(ctx, binary, args...).CombinedOutput()
				require.NoError(t, ctx.Err())
				require.Error(t, err)
				require.Contains(t, string(out), tc.failure)
				require.NotContains(t, string(out), "Server is ready to receive web requests")
				return
			}
			api := geoTestAPI{base: fmt.Sprintf("http://127.0.0.1:%d", port), client: &http.Client{Timeout: 5 * time.Second}}
			t.Cleanup(startGeoTestServer(t, binary, args, api.base, api.client))
			api.request(t, http.MethodPost, "/-/reload", nil, nil, http.StatusOK)
			reply := api.mapAt(t, "geo_count(geo_tsdb(missing, 1m))", time.Now(), http.StatusBadRequest)
			require.Contains(t, string(reply), "undeclared Geo metric")
		})
	}
}
