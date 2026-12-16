// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/prometheus/common/promslog"
	"github.com/stretchr/testify/require"

	"github.com/prometheus/prometheus/config"
	"github.com/prometheus/prometheus/geo"
	"github.com/prometheus/prometheus/promql/parser"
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
	store, err := geo.Open(filepath.Join(dir, "store"), geo.DefaultStoreOptions())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	receiver, err := geo.NewReceiver(store, geo.DefaultReceiverOptions())
	require.NoError(t, err)
	watch := configWatch{file: mainPath, geoFile: geoPath, auto: true}
	logger := promslog.NewNopLogger()
	install := watch.geoReloader(receiver, parser.NewParser(parser.Options{}), logger)
	first := []byte("metrics: {vehicle: {geometry: point}}")
	second := []byte("metrics: {fire: {geometry: multipoint}}")
	require.NoError(t, os.WriteFile(geoPath, first, 0o600))
	apply := func(prior func(*config.Config) error) error {
		return watch.apply(func() error {
			return reloadConfig(mainPath, false, logger, &safePromQLNoStepSubqueryInterval{}, promslog.NewLevel(), func(bool) {},
				reloader{name: "preceding", reloader: prior}, install)
		})
	}
	err = apply(func(*config.Config) error { return os.WriteFile(geoPath, second, 0o600) })
	require.NoError(t, err)
	require.Contains(t, receiver.QuerySchemas(), "vehicle")
	require.True(t, watch.changed())

	blocked := errors.New("upstream reload failed")
	require.ErrorContains(t, apply(func(*config.Config) error { return blocked }), "errors occurred")
	require.Zero(t, watch.staged)
	require.Contains(t, receiver.QuerySchemas(), "vehicle")
	require.True(t, watch.changed())

	require.NoError(t, apply(func(*config.Config) error { return nil }))
	require.Contains(t, receiver.QuerySchemas(), "fire")
	require.False(t, watch.changed())
}
