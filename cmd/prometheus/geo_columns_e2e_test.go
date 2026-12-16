// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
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

	"github.com/prometheus/prometheus/geo/writepb"
	v2 "github.com/prometheus/prometheus/geo/writepb/v2"
	"github.com/prometheus/prometheus/util/testutil"
)

// Each timestamp has one Point and three scans, including a duplicate
// coordinate, a missing attribute, a present zero and an empty scan.
func geoColumnPacket(ms int64) *v2.Request {
	current := &v2.Request{Batches: []*v2.Batch{
		{
			Metric: "car_location", Geometry: v2.Geometry_POINT, Count: 1, SeriesCount: 1,
			Labels: []*v2.Column{v2.Strings("id", []string{"D"})}, Series: []uint32{0},
			TimestampMs: &ms, X: []float64{7}, Y: []float64{2},
		},
		{
			Metric: "weather_scan", Geometry: v2.Geometry_MULTIPOINT, Count: 3, SeriesCount: 3,
			Labels: []*v2.Column{v2.Strings("id", []string{"A", "E", "B"})}, Series: []uint32{0, 1, 2},
			TimestampMs: &ms, Offsets: []uint32{0, 3, 3, 5},
			X: []float64{1, 1, 3, 4, 5}, Y: []float64{2, 2, 2, 2, 2},
			ObsAttrs:   []*v2.Column{v2.Strings("note", []string{""}).At(3, []uint32{0})},
			PointAttrs: []*v2.Column{v2.Numbers("temperature", []float64{25.3, 0}).At(5, []uint32{0, 2})},
		},
	}}
	return current
}

type geoColumnServer struct {
	api                         geoTestAPI
	port                        int
	mainConfig, geoConfig, addr string
	at                          time.Time
}

func newGeoColumnServer(t *testing.T) geoColumnServer {
	t.Helper()
	dir := t.TempDir()
	mainConfig := geoIntegrityConfigs(t, dir)
	geoConfig := filepath.Join(dir, "geo.yml")
	require.NoError(t, os.WriteFile(geoConfig, []byte(`metrics:
  weather_scan:
    geometry: multipoint
    max_age: 10m
    default_crs: LOCAL
    observation_attributes: {note: string}
    point_attributes: {temperature: float64}
  car_location:
    geometry: point
    max_age: 10m
    point_attributes: {speed: float64}
`), 0o600))
	port := testutil.RandomUnprivilegedPort(t)
	addr := fmt.Sprintf("127.0.0.1:%d", port)
	api := geoTestAPI{base: "http://" + addr, client: &http.Client{Timeout: 10 * time.Second}}
	return geoColumnServer{api: api, port: port, mainConfig: mainConfig, geoConfig: geoConfig, addr: addr, at: geoFixtureTime()}
}

func (s geoColumnServer) command(t *testing.T, binary, path string, flags ...string) (string, []string) {
	t.Helper()
	argv := []string{
		"--config.file=" + s.mainConfig, "--geo.config.file=" + s.geoConfig, "--web.listen-address=" + s.addr,
		"--web.enable-lifecycle", "--web.enable-geo-receiver", "--storage.geo.path=" + path,
		"--storage.tsdb.path=" + filepath.Join(t.TempDir(), "tsdb"),
	}
	if binary == "" {
		binary = promPath
		argv = append([]string{"-test.main"}, argv...)
	}
	return binary, append(argv, flags...)
}

func (s geoColumnServer) start(t *testing.T, binary, path string, flags ...string) func(crash bool) {
	t.Helper()
	binary, argv := s.command(t, binary, path, flags...)
	cmd := commandWithLogging(t, nil, binary, argv...)
	require.NoError(t, cmd.Start())
	waitForPrometheusReady(t, s.port)
	return func(crash bool) {
		t.Helper()
		if crash {
			require.NoError(t, cmd.Process.Kill())
			require.Error(t, cmd.Wait())
		} else {
			s.api.request(t, http.MethodPost, "/-/quit", nil, nil, http.StatusOK)
			require.NoError(t, cmd.Wait())
		}
		s.api.client.CloseIdleConnections()
	}
}

func (s geoColumnServer) reject(t *testing.T, binary, path string, flags []string, reasons ...string) int {
	t.Helper()
	binary, argv := s.command(t, binary, path, flags...)
	ctx, cancel := context.WithTimeout(t.Context(), readyTimeout)
	defer cancel()
	output, err := exec.CommandContext(ctx, binary, argv...).CombinedOutput()
	require.NoError(t, ctx.Err())
	var exitErr *exec.ExitError
	require.ErrorAs(t, err, &exitErr, string(output))
	require.Positive(t, exitErr.ExitCode())
	for _, reason := range reasons {
		require.Contains(t, string(output), reason)
	}
	require.NotContains(t, string(output), "Server is ready to receive web requests")
	return exitErr.ExitCode()
}

func (s geoColumnServer) when(tick int) time.Time {
	return s.at.Add(time.Duration(tick) * time.Second)
}

func (s geoColumnServer) write(t *testing.T, tick, status int) {
	t.Helper()
	newPacket := geoColumnPacket(s.when(tick).UnixMilli())
	payload, typ := newPacket, v2.ContentType
	if status == http.StatusBadRequest {
		newPacket.Batches[1].PointAttrs[0] = v2.Numbers("temperature", []float64{25.3, 0, 0}).At(5, []uint32{0, 1, 2})
	}
	raw, err := proto.Marshal(payload)
	require.NoError(t, err)
	resp, err := compatWrite(t.Context(), s.api, compatGeoPath, typ, raw)
	require.NoError(t, err)
	require.Equal(t, status, resp.StatusCode)
	if status == http.StatusNoContent {
		require.NoError(t, writepb.CheckAcknowledgement(resp, 4))
	} else {
		require.Empty(t, resp.Header.Get(writepb.AcknowledgedHeader))
	}
}

func (s geoColumnServer) check(t *testing.T, tick int) {
	t.Helper()
	api := s.api
	ts := s.when(tick)
	for _, row := range []struct{ id, all, filtered string }{{"A", "3", "2"}, {"B", "2", "0"}, {"E", "0", "0"}} {
		query := fmt.Sprintf(`geo_tsdb(weather_scan{id=%q})`, row.id)
		labels := map[string]string{"id": row.id}
		api.checkSample(t, "geo_count("+query+")", ts, labels, row.all)
		api.checkSample(t, `geo_count(geo_attr_ge(`+query+`,"temperature",0))`, ts, labels, row.filtered)
	}
	scans := api.geometry(t, `geo_tsdb(weather_scan)`, ts).Observations
	require.Len(t, scans, 3)
	for _, scan := range scans {
		require.Equal(t, ts.UnixMilli(), scan.MS)
		require.Equal(t, "LOCAL", scan.CRS)
		switch scan.Labels["id"] {
		case "A":
			require.Equal(t, map[string]any{"note": ""}, scan.Attrs)
			require.Equal(t, []mapPoint{{X: 1, Y: 2, Attrs: map[string]any{"temperature": 25.3}}, {X: 1, Y: 2}, {X: 3, Y: 2, Attrs: map[string]any{"temperature": 0.0}}}, scan.Points)
		case "B":
			require.Empty(t, scan.Attrs)
			require.Equal(t, []mapPoint{{X: 4, Y: 2}, {X: 5, Y: 2}}, scan.Points)
		case "E":
			require.Empty(t, scan.Attrs)
			require.Empty(t, scan.Points)
		default:
			t.Fatalf("unexpected scan labels %v", scan.Labels)
		}
	}
	cars := api.geometry(t, "geo_tsdb(car_location)", ts).Observations
	require.Len(t, cars, 1)
	require.Equal(t, ts.UnixMilli(), cars[0].MS)
	require.Equal(t, []mapPoint{{X: 7, Y: 2}}, cars[0].Points)
	require.Empty(t, api.projectInstant(t, `geo_point_value(geo_tsdb(car_location),"speed")`, ts))
}

func TestGeoColumnRecoveryHTTP(t *testing.T) {
	s := newGeoColumnServer(t)
	project := os.Getenv("GEOPROMETHEUS_TEST_BINARY")
	path := filepath.Join(t.TempDir(), "geo")
	for i, flags := range [][]string{{"--storage.geo.wal-writers=2", "--storage.geo.flush-interval=1h"}, {"--storage.geo.wal-writers=1"}, {"--storage.geo.durability=memory"}, nil} {
		stop := s.start(t, project, path, flags...)
		if i > 0 {
			s.check(t, i-1)
		}
		s.write(t, i, http.StatusNoContent)
		s.check(t, i)
		s.write(t, i, http.StatusNoContent)
		s.write(t, i, http.StatusBadRequest)
		s.check(t, i)
		stop(i == 0)
	}
}

func TestGeoQueryCacheHTTP(t *testing.T) {
	s := newGeoColumnServer(t)
	stop := s.start(t, os.Getenv("GEOPROMETHEUS_TEST_BINARY"), filepath.Join(t.TempDir(), "geo"),
		"--storage.geo.query-cache-bytes=1048576", "--storage.geo.active-max-age=10ms", "--storage.geo.flush-interval=20ms")
	defer stop(false)
	metric := func(text, name string) int64 {
		t.Helper()
		_, rest, ok := strings.Cut(text, "\nprometheus_geo_"+name+" ")
		require.True(t, ok, "missing %s", name)
		raw, _, _ := strings.Cut(rest, "\n")
		value, err := strconv.ParseFloat(raw, 64)
		require.NoError(t, err)
		return int64(value)
	}
	scrape := func() string { return string(s.api.request(t, http.MethodGet, "/metrics", nil, nil, http.StatusOK)) }
	s.write(t, 0, http.StatusNoContent)
	deadline := time.Now().Add(10 * time.Second)
	m := scrape()
	for metric(m, "unflushed_bytes") != 0 {
		require.True(t, time.Now().Before(deadline), "expected all four observations to be flushed")
		time.Sleep(25 * time.Millisecond)
		m = scrape()
	}
	base := metric(m, `memory_bytes{kind="system_limit"}`)
	total := metric(m, `memory_bytes{kind="limit"}`)
	require.Equal(t, base/100*60+base%100*60/100, total)
	t.Logf("effective available memory %d bytes, GeoStore budget %d bytes", base, total)
	const fills = `query_column_blocks_total{event="fill",kind="header"}`
	const hits = `query_column_blocks_total{event="hit",kind="header"}`
	require.Zero(t, metric(m, fills))
	require.Zero(t, metric(m, hits))
	// Only the Point query can populate the column cache. Its first
	// lookup trains admission and its next one admits a verified header.
	s.check(t, 0)
	s.check(t, 0)
	m = scrape()
	require.Positive(t, metric(m, fills))
	s.check(t, 0)
	require.Greater(t, metric(scrape(), hits), metric(m, hits))
	s.write(t, 0, http.StatusNoContent)
	s.write(t, 0, http.StatusBadRequest)
	s.check(t, 0)
}

func TestGeoRejectUnsupportedSettings(t *testing.T) {
	s := newGeoColumnServer(t)
	project := os.Getenv("GEOPROMETHEUS_TEST_BINARY")
	for _, args := range [][]string{
		{"--storage.geo.memory-percent=0"},
		{"--storage.geo.memory-percent=100"},
		{"--storage.geo.memory-base=total"},
		{"--storage.geo.memory-bytes=0"},
		{"--storage.geo.query-cache-percent=100"},
		{"--storage.geo.query-cache-bytes=-1"},
		{"--storage.geo.memory-bytes=268435456", "--storage.geo.query-cache-bytes=268435457"},
		{"--storage.geo.wal-writers=4"},
		{"--storage.geo.head-bytes=1"},
		{"--storage.geo.group-bytes=1"},
		{"--storage.geo.wal-buffers=0"},
		{"--storage.geo.durability=memory", "--storage.geo.wal-buffer-bytes=4096"},
	} {
		path := filepath.Join(t.TempDir(), "geo")
		s.reject(t, project, path, args)
		require.NoDirExists(t, path)
	}
}
