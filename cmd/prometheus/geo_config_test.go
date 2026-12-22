// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/common/promslog"
	"github.com/stretchr/testify/require"

	"github.com/prometheus/prometheus/config"
	"github.com/prometheus/prometheus/geo"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/rules"
	"github.com/prometheus/prometheus/util/teststorage"
	"github.com/prometheus/prometheus/util/testutil"
)

func TestGeoIndependentConfigReload(t *testing.T) {
	dir := t.TempDir()
	mainPath := filepath.Join(dir, "prometheus.yml")
	require.NoError(t, os.WriteFile(mainPath, []byte("rule_files: [rules.yml]\n"), 0o600))
	rulePath := filepath.Join(dir, "rules.yml")
	goodRules := []byte("groups: [{name: fleet, rules: [{record: vehicle_count, expr: 'geo_count(geo_tsdb(vehicle_position,1m))'}]}]")
	require.NoError(t, os.WriteFile(rulePath, goodRules, 0o600))
	geoPath := filepath.Join(dir, "geo.yml")
	configure := func(limit int) {
		t.Helper()
		data := fmt.Sprintf("max_observations: %d\nmetrics:\n  vehicle_position: {geometry: point}\n  fire_hotspots: {geometry: multipoint}\n", limit)
		require.NoError(t, os.WriteFile(geoPath, []byte(data), 0o600))
	}
	configure(1)
	addr := fmt.Sprintf("127.0.0.1:%d", testutil.RandomUnprivilegedPort(t))
	api := geoTestAPI{base: "http://" + addr, client: &http.Client{Timeout: 5 * time.Second}}
	args := []string{
		"--config.file=" + mainPath, "--geo.config.file=" + geoPath, "--web.enable-geo-receiver",
		"--config.auto-reload", "--config.auto-reload-interval=1s", "--web.enable-lifecycle", "--web.listen-address=" + addr,
		"--storage.geo.path=" + filepath.Join(dir, "geo"), "--storage.tsdb.path=" + filepath.Join(dir, "tsdb"),
	}
	t.Cleanup(startGeoTestServer(t, os.Getenv("GEOPROMETHEUS_TEST_BINARY"), args, api.base, api.client))
	payload, err := compatGeoBatch(time.Now().UnixMilli())
	require.NoError(t, err)
	submit := func() int {
		resp, err := compatWrite(t.Context(), api, compatGeoPath, compatGeoType, payload)
		require.NoError(t, err)
		if resp.StatusCode == http.StatusNoContent {
			require.Equal(t, "2", resp.Header.Get(geo.AcknowledgedHeader))
		}
		return resp.StatusCode
	}
	reload := func(want int) {
		resp, err := api.client.Post(api.base+"/-/reload", "text/plain", nil)
		require.NoError(t, err)
		resp.Body.Close()
		require.Equal(t, want, resp.StatusCode)
	}
	require.Equal(t, http.StatusRequestEntityTooLarge, submit())
	configure(2)
	require.Eventually(t, func() bool { return submit() == http.StatusNoContent }, 8*time.Second, 50*time.Millisecond)

	configure(0)
	reload(http.StatusInternalServerError)
	require.Equal(t, http.StatusNoContent, submit())

	require.NoError(t, os.WriteFile(rulePath, []byte("groups: not_a_sequence"), 0o600))
	configure(1)
	reload(http.StatusInternalServerError)
	require.Equal(t, http.StatusNoContent, submit())
	require.NoError(t, os.WriteFile(rulePath, goodRules, 0o600))
	reload(http.StatusOK)
	require.Equal(t, http.StatusRequestEntityTooLarge, submit())
}

// A file replacement between validation and publication must remain detectable.
func TestGeoConfigReloadUsesValidatedBytes(t *testing.T) {
	dir := t.TempDir()
	mainPath := filepath.Join(dir, "prometheus.yml")
	geoPath := filepath.Join(dir, "geo.yml")
	require.NoError(t, os.WriteFile(mainPath, []byte("{}"), 0o600))
	s, err := openGeoService(t.Context(), filepath.Join(dir, "store"), filepath.Join(dir, "tsdb"), geo.DefaultStoreOptions(), geo.DefaultReceiverOptions())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.close()) })
	s.watch = configWatch{file: mainPath, geoFile: geoPath, auto: true}
	receiver, watch := s.receiver, &s.watch
	logger := promslog.NewNopLogger()
	opts := &rules.ManagerOptions{Parser: parser.NewParser(parser.Options{}), Logger: logger}
	s.rules.configure(opts)
	s.ruleQuery = func(*geo.PreparedOptions) rules.QueryFunc { return nil } // No rules in this test.
	manager := rules.NewManager(opts)
	t.Cleanup(manager.Stop)
	install := s.ruleReloader(manager, "", reloader{name: "rules"})
	first := []byte("metrics: {vehicle: {geometry: point}}")
	second := []byte("metrics: {fire: {geometry: multipoint}}")
	require.NoError(t, os.WriteFile(geoPath, first, 0o600))
	apply := func(prior func(*config.Config) error) error {
		reload := s.wrapReload(func(callback func(bool)) error {
			return reloadConfig(mainPath, false, logger, &safePromQLNoStepSubqueryInterval{}, promslog.NewLevel(), callback,
				install, reloader{name: "following", reloader: prior})
		})
		return reload(func(bool) {})
	}
	err = apply(func(*config.Config) error { return os.WriteFile(geoPath, second, 0o600) })
	require.NoError(t, err)
	require.Contains(t, receiver.QuerySchemas(), "vehicle")
	require.True(t, watch.changed())

	blocked := errors.New("upstream reload failed")
	require.ErrorContains(t, apply(func(*config.Config) error { return blocked }), "errors occurred")
	require.Contains(t, receiver.QuerySchemas(), "vehicle")
	require.True(t, watch.changed())

	require.NoError(t, apply(func(*config.Config) error { return nil }))
	require.Contains(t, receiver.QuerySchemas(), "fire")
	require.False(t, watch.changed())

	// The checksums surrounding reload are identical here, but the rule
	// contents used by the manager in between are different.
	path := filepath.Join(dir, "rules.yml")
	require.NoError(t, os.WriteFile(mainPath, []byte("rule_files: [rules.yml]\n"), 0o600))
	require.NoError(t, os.WriteFile(path, []byte("groups: []\n"), 0o600))
	replace := s.wrapReload(func(callback func(bool)) error {
		require.NoError(t, os.WriteFile(path, []byte("groups: [] # during reload\n"), 0o600))
		return reloadConfig(mainPath, false, logger, &safePromQLNoStepSubqueryInterval{}, promslog.NewLevel(), callback, install)
	})
	require.NoError(t, replace(func(success bool) {
		require.True(t, success)
		require.NoError(t, os.WriteFile(path, []byte("groups: []\n"), 0o600))
	}))
	require.True(t, watch.changed(), "reverted rule file did not match the version used")
	require.NoError(t, apply(func(*config.Config) error { return nil }))
	require.False(t, watch.changed())

	// A shutdown between preparation and commit cannot be mistaken for a
	// successful update, even though Manager.Update after Stop returns nil.
	require.NoError(t, os.WriteFile(geoPath, first, 0o600))
	require.ErrorIs(t, apply(func(*config.Config) error {
		s.stop()
		return nil
	}), context.Canceled)
	require.Contains(t, receiver.QuerySchemas(), "fire")
	require.True(t, watch.changed())
}

func TestGeoStopDuringRuleCommit(t *testing.T) {
	dir := t.TempDir()
	s, err := openGeoService(t.Context(), filepath.Join(dir, "geo"), filepath.Join(dir, "tsdb"), geo.DefaultStoreOptions(), geo.DefaultReceiverOptions())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.close()) })
	st := teststorage.New(t)
	opts := &rules.ManagerOptions{
		Parser: parser.NewParser(parser.Options{}), Logger: promslog.NewNopLogger(),
		AppendableV2: st, Queryable: st,
	}
	s.rules.configure(opts)
	s.ruleQuery = func(*geo.PreparedOptions) rules.QueryFunc {
		return func(context.Context, string, time.Time) (promql.Vector, error) { return nil, nil }
	}
	manager := rules.NewManager(opts)
	go manager.Run()
	stop := sync.OnceFunc(func() { s.stopRules(manager.Stop) })
	t.Cleanup(stop)
	writeReloadFiles(t, dir, "{}", "metrics: {fleet: {geometry: point}}",
		"groups: [{name: fleet, rules: [{record: first, expr: 'vector(1)'}]}]")
	s.watch.geoFile = filepath.Join(dir, "geo.yml")
	cfg := config.DefaultConfig
	cfg.RuleFiles = []string{filepath.Join(dir, "rules.yml")}
	commit, err := s.ruleReloader(manager, "", reloader{name: "rules"}).prepare(&cfg)
	require.NoError(t, err)

	// Stall publication after Update accepts the new group. Shutdown must
	// cancel readers immediately but cannot stop the manager in this gap.
	s.rules.publishMu.Lock()
	release := sync.OnceFunc(s.rules.publishMu.Unlock)
	defer release()
	result := make(chan error, 1)
	go func() { result <- commit() }()
	require.Eventually(t, func() bool { return len(manager.RuleGroups()) == 1 }, 5*time.Second, time.Millisecond)
	require.Empty(t, s.receiver.QuerySchemas())
	stopped := make(chan struct{})
	go func() {
		stop()
		close(stopped)
	}()
	select {
	case <-s.ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("shutdown did not cancel the service")
	}
	select {
	case <-stopped:
		t.Fatal("manager stopped before publication")
	default:
	}
	release()
	select {
	case err := <-result:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("commit did not finish after cancellation")
	}
	require.Contains(t, s.receiver.QuerySchemas(), "fleet")
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("manager did not stop after publication")
	}
}

func TestReloadCommitFailure(t *testing.T) {
	file := filepath.Join(t.TempDir(), "prometheus.yml")
	require.NoError(t, os.WriteFile(file, []byte("runtime: {log_level: debug}\n"), 0o600))
	level := promslog.NewLevel()
	require.NoError(t, level.Set("warn"))
	rejected := errors.New("rule update rejected")
	var calls []string
	var callbacks []bool
	err := reloadConfig(file, false, promslog.NewNopLogger(), &safePromQLNoStepSubqueryInterval{}, level,
		func(ok bool) { callbacks = append(callbacks, ok) },
		reloader{name: "native", reloader: func(*config.Config) error {
			calls = append(calls, "native")
			return nil
		}},
		reloader{name: "rules", prepare: func(*config.Config) (func() error, error) {
			calls = append(calls, "prepare")
			return func() error {
				calls = append(calls, "commit")
				require.Equal(t, "debug", level.String())
				return rejected
			}, nil
		}})
	require.ErrorIs(t, err, rejected)
	require.Equal(t, []string{"prepare", "native", "commit"}, calls)
	require.Equal(t, []bool{false}, callbacks)
	require.Equal(t, "warn", level.String())
}
