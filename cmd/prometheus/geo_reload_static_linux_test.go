// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

//go:build geosqlite && cgo

package main

import (
	"fmt"
	"net/http"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/prometheus/prometheus/util/testutil"
)

func TestGeoStaticFileRequiresExplicitReload(t *testing.T) {
	dir := t.TempDir()
	updateReference(t, dir, "CREATE TABLE revisions(id TEXT, value REAL); INSERT INTO revisions VALUES('x',1);")
	writeReloadFiles(t, dir, "{}", `metrics: {probe: {geometry: point, max_age: 1s}}
static:
  file: wildfire.sqlite
  tables:
    revisions: {key: id, fields: {id: string, value: float64}}
`, "")
	port := testutil.RandomUnprivilegedPort(t)
	api := geoTestAPI{base: fmt.Sprintf("http://127.0.0.1:%d", port), client: &http.Client{Timeout: 5 * time.Second}}
	binary, args := geoServerArgs(t, dir, port, "--geo.config.file="+filepath.Join(dir, "geo.yml"), "--config.auto-reload", "--config.auto-reload-interval=1s")
	proc := commandWithLogging(t, nil, binary, args...)
	require.NoError(t, proc.Start())
	waitForPrometheusReady(t, port)
	value, original, err := reloadProjectionAt(t.Context(), api)
	require.NoError(t, err)
	require.Equal(t, "1", value)
	require.NotEmpty(t, original)
	updateReference(t, dir, "UPDATE revisions SET value=2")
	time.Sleep(1500 * time.Millisecond)
	value, version, err := reloadProjectionAt(t.Context(), api)
	require.NoError(t, err)
	require.Equal(t, original, version)
	require.Equal(t, "1", value)
	require.NoError(t, proc.Process.Signal(syscall.SIGHUP))
	reloadWait(t, api, func() bool {
		value, version, err := reloadProjectionAt(t.Context(), api)
		require.NoError(t, err)
		return value == "2" && version != "" && version != original
	})
}
