// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/prometheus/common/promslog"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/prometheus/prometheus/geo/writepb"
	"github.com/prometheus/prometheus/prompb"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/util/testutil"
)

// Hold a real recovery read until the probes finish. Restore the ordinary file
// before delivering its original bytes to this reader, so later opens use disk.
func compatRecoveryGate(t *testing.T, path string) func() func() {
	t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	original := path + ".compat"
	require.NoError(t, os.Rename(path, original))
	require.NoError(t, unix.Mkfifo(path, 0o600))
	return func() func() {
		t.Helper()
		var writer *os.File
		require.Eventually(t, func() bool {
			writer, err = os.OpenFile(path, os.O_WRONLY|unix.O_NONBLOCK, 0)
			return err == nil
		}, readyTimeout, 10*time.Millisecond, "server did not open recovery input")
		release := sync.OnceFunc(func() {
			require.NoError(t, os.Rename(original, path))
			_, err := writer.Write(data)
			require.NoError(t, err)
			require.NoError(t, writer.Close())
		})
		t.Cleanup(release)
		return release
	}
}

// A write lease blocks the server's read-only open but leaves a genuine
// regular catalog at the path. Geo rejects special files before reading them.
func holdGeoManifest(t *testing.T, path string) func() func() {
	t.Helper()
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	require.NoError(t, err)
	fd := f.Fd()
	_, err = unix.FcntlInt(fd, unix.F_SETLEASE, unix.F_WRLCK)
	require.NoError(t, err)
	release := sync.OnceFunc(func() { require.NoError(t, f.Close()) })
	t.Cleanup(release)
	return func() func() {
		t.Helper()
		require.Eventually(t, func() bool {
			state, e := unix.FcntlInt(fd, unix.F_GETLEASE, 0)
			return e == nil && state != unix.F_WRLCK
		}, readyTimeout, 10*time.Millisecond, "server did not open Geo manifest")
		return release
	}
}

func TestGeoCompatibilityRecoveryReadiness(t *testing.T) {
	dir := t.TempDir()
	geoDir, tsDir := filepath.Join(dir, "geo"), filepath.Join(dir, "tsdb")
	cfg := filepath.Join(dir, "prometheus.yml")
	require.NoError(t, os.WriteFile(cfg, []byte("{}\n"), 0o600))
	geoConfig := filepath.Join(dir, "geo.yml")
	require.NoError(t, os.WriteFile(geoConfig, []byte("metrics:\n    vehicle_position: {geometry: point}\n    fire_hotspots: {geometry: multipoint}\n"), 0o600))
	addr := fmt.Sprintf("127.0.0.1:%d", testutil.RandomUnprivilegedPort(t))
	api := geoTestAPI{base: "http://" + addr + "/geo-compat", client: &http.Client{Timeout: 2 * time.Second}}
	binary := os.Getenv("GEOPROMETHEUS_TEST_BINARY")
	args := []string{"--config.file=" + cfg, "--geo.config.file=" + geoConfig, "--web.listen-address=" + addr, "--web.route-prefix=/geo-compat", "--web.enable-geo-receiver", "--web.enable-remote-write-receiver", "--storage.geo.path=" + geoDir, "--storage.tsdb.path=" + tsDir}
	stop := sync.OnceFunc(startGeoTestServer(t, binary, args, api.base, api.client))
	t.Cleanup(stop)
	now := time.Now().Truncate(time.Millisecond)
	g, err := compatGeoBatch(now.UnixMilli())
	require.NoError(t, err)
	resp, err := compatWrite(t.Context(), api, compatGeoPath, compatGeoType, g)
	require.NoError(t, err)
	require.NoError(t, writepb.CheckAcknowledgement(resp, 2))
	v1, err := (&prompb.WriteRequest{Timeseries: []prompb.TimeSeries{{
		Labels:  []prompb.Label{{Name: "__name__", Value: "native_wal_sample"}},
		Samples: []prompb.Sample{{Timestamp: now.UnixMilli(), Value: 17}},
	}}}).Marshal()
	require.NoError(t, err)
	resp, err = compatWrite(t.Context(), api, compatRWPath, compatV1Type, v1)
	require.NoError(t, err)
	require.Equal(t, http.StatusNoContent, resp.StatusCode)
	stop()
	old := now.Add(-time.Hour)
	block, err := tsdb.CreateBlock([]storage.Series{storage.MockSeries(nil, []int64{old.UnixMilli()}, []float64{11}, []string{"__name__", "native_block_sample"})}, tsDir, tsdb.DefaultBlockDuration, promslog.NewNopLogger())
	require.NoError(t, err)
	geoGate := holdGeoManifest(t, filepath.Join(geoDir, "manifest"))
	tsGate := compatRecoveryGate(t, filepath.Join(block, "meta.json"))
	if binary == "" {
		binary = promPath
		args = append([]string{"-test.main"}, args...)
	}
	cmd := commandWithLogging(t, nil, binary, args...)
	require.NoError(t, cmd.Start())

	ready := func() (*http.Response, error) { return api.client.Get(api.base + "/-/ready") }
	mapQuery := func() (*http.Response, error) {
		return api.client.Post(api.base+"/api/geo/v1/query", "application/json", bytes.NewBufferString(`{"query":"geo_latest(vehicle_position,2m)"}`))
	}
	probes := []struct {
		name  string
		probe func() (*http.Response, error)
	}{
		{"ready", ready},
		{"query", func() (*http.Response, error) { return api.client.Get(api.base + "/api/v1/query?query=vector(1)") }},
		{"map", mapQuery},
		{"geo_write", func() (*http.Response, error) { return compatWrite(t.Context(), api, compatGeoPath, compatGeoType, g) }},
		{"remote_write", func() (*http.Response, error) { return compatWrite(t.Context(), api, compatRWPath, compatV1Type, v1) }},
	}
	releaseGeo := geoGate()
	for _, p := range probes {
		r, err := p.probe()
		if r != nil {
			r.Body.Close()
		}
		require.ErrorIs(t, err, syscall.ECONNREFUSED, p.name)
	}
	t.Log("COMPAT readiness Geo manifest recovery held: ready, standard query, map, Geo write, native write all ECONNREFUSED")
	releaseGeo()
	releaseTS := tsGate()
	require.Eventually(t, func() bool {
		r, err := ready()
		if err != nil {
			return false
		}
		r.Body.Close()
		return r.StatusCode == http.StatusServiceUnavailable
	}, readyTimeout, 10*time.Millisecond)
	for _, p := range probes {
		r, err := p.probe()
		require.NoError(t, err, p.name)
		r.Body.Close()
		require.Equal(t, http.StatusServiceUnavailable, r.StatusCode, p.name)
		require.Empty(t, r.Header.Get(writepb.AcknowledgedHeader), p.name)
	}
	t.Log("COMPAT readiness TSDB block recovery held: all five routes HTTP 503, no Geo acknowledgement")
	releaseTS()
	require.Eventually(t, func() bool {
		r, err := ready()
		if err != nil {
			return false
		}
		r.Body.Close()
		return r.StatusCode == http.StatusOK
	}, readyTimeout, 10*time.Millisecond)
	for _, tc := range []struct {
		expr string
		when time.Time
		want string
	}{
		{"native_block_sample", old, "11"}, {"native_wal_sample", now, "17"}, {"geo_count(geo_latest(fire_hotspots,1m))", now, "3"},
	} {
		v := api.projectInstant(t, tc.expr, tc.when)
		require.Len(t, v, 1)
		require.Equal(t, tc.want, v[0].Value[1])
	}
	t.Log("COMPAT readiness recovery complete: HTTP 200, native block=11, native WAL=17, Geo WAL scan=3 points")
}
