// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/prometheus/prometheus/util/testutil"
)

func TestGeoCompatibilityReload(t *testing.T) {
	for _, build := range []struct{ name, binary string }{
		{"upstream", os.Getenv("GEOPROMETHEUS_UPSTREAM_BINARY")},
		{"project_off", os.Getenv("GEOPROMETHEUS_TEST_BINARY")},
	} {
		t.Run(build.name, func(t *testing.T) {
			if build.name == "upstream" && build.binary == "" {
				t.Skip("set GEOPROMETHEUS_UPSTREAM_BINARY for the upstream release comparison")
			}
			for _, mode := range []string{"server", "agent"} {
				for _, trigger := range []string{"manual", "auto"} {
					t.Run(mode+"/"+trigger, func(t *testing.T) {
						compatReload(t, build.binary, mode == "agent", trigger == "auto")
					})
				}
			}
		})
	}
}

func compatReload(t *testing.T, binary string, agent, auto bool) {
	dir := t.TempDir()
	write := func(name, data string) {
		t.Helper()
		path := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(path+".tmp", []byte(data), 0o600))
		require.NoError(t, os.Rename(path+".tmp", path))
	}
	port := testutil.RandomUnprivilegedPort(t)
	addr := fmt.Sprintf("127.0.0.1:%d", port)
	api := geoTestAPI{base: "http://" + addr, client: &http.Client{Timeout: 5 * time.Second}}
	args := []string{"--web.listen-address=" + addr, "--web.enable-lifecycle"}
	const config = "prometheus.yml"
	const rule = "groups: [{name: compat, rules: [{record: compat_total, expr: 'vector(%d)'}]}]\n"
	valid := "global: {scrape_interval: %s, evaluation_interval: 200ms}\n"
	if agent {
		args = append(args, "--agent")
	} else {
		valid += "rule_files: [rules.yml]\n"
		write("rules.yml", fmt.Sprintf(rule, 1))
	}
	if auto {
		args = append(args, "--config.auto-reload", "--config.auto-reload-interval=1s")
	}
	if binary == "" {
		binary, args = promPath, append([]string{"-test.main"}, args...)
	}
	write(config, fmt.Sprintf(valid, "30s"))
	cmd := commandWithLogging(t, nil, binary, args...)
	cmd.Dir = dir
	require.NoError(t, cmd.Start())
	waitForPrometheusReady(t, port)

	state := func() (float64, float64) {
		t.Helper()
		m := string(api.request(t, http.MethodGet, "/metrics", nil, nil, http.StatusOK))
		return reloadMetric(t, m, configReloadMetric), reloadMetric(t, m, "prometheus_config_last_reload_success_timestamp_seconds")
	}
	var last float64
	reload := func(trigger string, want int) {
		t.Helper()
		switch trigger {
		case "SIGHUP":
			require.NoError(t, cmd.Process.Signal(syscall.SIGHUP))
		case "HTTP":
			api.request(t, http.MethodPost, "/-/reload", nil, nil, want)
		}
		for until := time.Now().Add(10 * time.Second); ; time.Sleep(50 * time.Millisecond) {
			ok, stamp := state()
			if want == http.StatusInternalServerError && ok == 0 {
				require.Equal(t, last, stamp)
				return
			}
			if want == http.StatusOK && ok == 1 && stamp > last {
				last = stamp
				return
			}
			require.True(t, time.Now().Before(until), "%s: expected %d, got success=%v at %v (previous %v)", trigger, want, ok, stamp, last)
		}
	}
	// Startup and manual reloads must both establish the checksum for the next poll.
	interval := "30s"
	for _, step := range []struct{ via, next string }{{"startup", "30s"}, {"SIGHUP", "20s"}, {"HTTP", "15s"}} {
		if step.via != "startup" {
			if !auto {
				write(config, "unknown_field: true\n")
				reload(step.via, http.StatusInternalServerError)
				require.True(t, verifyScrapeInterval(t, api.base, interval))
			}
			write(config, fmt.Sprintf(valid, step.next))
		}
		reload(step.via, http.StatusOK)
		interval = step.next
		require.True(t, verifyScrapeInterval(t, api.base, interval))
		if auto {
			time.Sleep(1500 * time.Millisecond)
			ok, stamp := state()
			require.Equal(t, 1.0, ok)
			require.Equal(t, last, stamp, "unchanged configuration reloaded after %s", step.via)
		}
	}
	if auto {
		// Repair only the logger's destination. The checksum stays unchanged,
		// so recovery requires a retry of the failed configuration.
		logPath := filepath.Join(dir, "failure.log")
		require.NoError(t, os.Mkdir(logPath, 0o700))
		write(config, fmt.Sprintf(valid, "25s")+"scrape_configs: [{job_name: compat, scrape_failure_log_file: failure.log}]\n")
		reload("auto", http.StatusInternalServerError)
		require.NoError(t, os.Remove(logPath))
		reload("auto", http.StatusOK)
		require.FileExists(t, logPath)
		require.True(t, verifyScrapeInterval(t, api.base, "25s"))
	}

	if !agent {
		write("rules.yml", fmt.Sprintf(rule, 2))
		via := "HTTP"
		if auto {
			via = "auto"
		}
		reload(via, http.StatusOK)
		reloadWait(t, api, func() bool {
			v := api.instant(t, "sum(compat_total)", time.Now())
			return len(v) == 1 && v[0].Value[1] == "2"
		})
	}
	for _, path := range []string{compatGeoPath, "/api/geo/v1/query"} {
		api.request(t, http.MethodPost, path, nil, nil, http.StatusNotFound)
	}
	require.NoDirExists(t, filepath.Join(dir, "geo-data"))
}
