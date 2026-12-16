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
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo"
	"github.com/prometheus/prometheus/geo/geotest"
	"github.com/prometheus/prometheus/geo/writepb"
	"github.com/prometheus/prometheus/util/testutil"
)

func geoIntegrityConfigs(t *testing.T, dir string) string {
	t.Helper()
	mainConfig := filepath.Join(dir, "prometheus.yml")
	require.NoError(t, os.WriteFile(mainConfig, []byte("{}\n"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "geo.yml"), []byte(`metrics:
  vehicle_position: {geometry: point}
  fire_hotspots: {geometry: multipoint, default_crs: LOCAL, max_age: 10m, identity_labels: [region, source]}
`), 0o600))
	return mainConfig
}

func TestGeoCorruptManifestReadiness(t *testing.T) {
	dir := t.TempDir()
	config := geoIntegrityConfigs(t, dir)
	at := geoFixtureTime()
	t.Run("seed", func(t *testing.T) {
		api := openGeoTestAPI(t, config, dir)
		payload, err := compatGeoBatch(at.UnixMilli())
		require.NoError(t, err)
		resp, err := compatWrite(t.Context(), api, compatGeoPath, compatGeoType, payload)
		require.NoError(t, err)
		require.NoError(t, writepb.CheckAcknowledgement(resp, 2))
		api.checkSample(t, "geo_count(geo_tsdb(fire_hotspots,1m))", at, map[string]string{"region": "forest_17"}, "3")
	})
	damaged := filepath.Join(t.TempDir(), "geo")
	require.NoError(t, os.CopyFS(damaged, os.DirFS(filepath.Join(dir, "geo"))))
	path := filepath.Join(damaged, "manifest")
	manifest, err := os.ReadFile(path)
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(manifest), 8)
	manifest[len(manifest)-1] ^= 0x80
	require.NoError(t, os.WriteFile(path, manifest, 0o600))

	addr := fmt.Sprintf("127.0.0.1:%d", testutil.RandomUnprivilegedPort(t))
	args := []string{"--config.file=" + config, "--geo.config.file=" + filepath.Join(dir, "geo.yml"), "--web.listen-address=" + addr, "--web.enable-geo-receiver", "--storage.geo.path=" + damaged, "--storage.tsdb.path=" + filepath.Join(t.TempDir(), "tsdb")}
	binary := os.Getenv("GEOPROMETHEUS_TEST_BINARY")
	if binary == "" {
		binary = promPath
		args = append([]string{"-test.main"}, args...)
	}
	ctx, cancel := context.WithTimeout(t.Context(), readyTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary, args...)
	var output bytes.Buffer
	cmd.Stdout, cmd.Stderr = &output, &output
	require.NoError(t, cmd.Start())
	exit := make(chan error, 1)
	go func() { exit <- cmd.Wait() }()
	client := &http.Client{Timeout: 200 * time.Millisecond}
	probes := 0
	for {
		resp, err := client.Get("http://" + addr + "/-/ready")
		probes++
		if err == nil {
			resp.Body.Close()
			require.NotEqual(t, http.StatusOK, resp.StatusCode)
		}
		select {
		case err := <-exit:
			require.NoError(t, ctx.Err())
			var exitErr *exec.ExitError
			require.ErrorAs(t, err, &exitErr, output.String())
			require.Positive(t, exitErr.ExitCode())
			require.Contains(t, output.String(), "missing or corrupt Geo catalog header")
			require.NotContains(t, output.String(), "Server is ready to receive web requests")
			t.Logf("manifest copy CRC changed; exit=%d probes=%d ready_200=0 startup output=%s", exitErr.ExitCode(), probes, output.String())
			return
		case <-time.After(5 * time.Millisecond):
		}
	}
}

func TestGeoGeometryDiagnosticsHTTP(t *testing.T) {
	dir := t.TempDir()
	api := openGeoTestAPI(t, geoIntegrityConfigs(t, dir), dir)
	api.recordQueries = true
	at := geoFixtureTime()
	const region = "forest_17"
	const metric = "fire_hotspots"
	const query = `geo_tsdb(fire_hotspots{region="forest_17",source="reported"})`
	reported := map[string]string{"__name__": metric, "region": region, "source": "reported"}
	emptyScan := &geotest.Observation{TimestampMs: proto.Int64(at.UnixMilli()), Geometry: &geotest.ScanGeometry{Multipoint: &geotest.MultiPoint{}}}
	api.writeGeo(t, &geotest.Series{Labels: reported, Observations: []*geotest.Observation{emptyScan}})
	for _, when := range []time.Time{at, at.Add(10 * time.Minute)} {
		frame := api.geometry(t, query, when)
		require.Empty(t, frame.Diagnostics)
		require.Len(t, frame.Observations, 1)
		require.Equal(t, reported, frame.Observations[0].Labels)
		require.Equal(t, at.UnixMilli(), frame.Observations[0].MS)
		require.Equal(t, "MultiPoint", frame.Observations[0].Geometry)
		require.Empty(t, frame.Observations[0].Points)
		api.checkSample(t, "geo_count("+query+")", when, map[string]string{"region": region, "source": "reported"}, "0")
	}
	when := at.Add(10*time.Minute + time.Millisecond)
	for _, tc := range []struct {
		source, code string
		last         *int64
	}{
		{"reported", "stale", proto.Int64(at.UnixMilli())},
		{"never_reported", "missing", nil},
	} {
		q := fmt.Sprintf(`geo_tsdb(fire_hotspots{region=%q,source=%q})`, region, tc.source)
		frame := api.geometry(t, q, when)
		require.Empty(t, frame.Observations)
		require.Len(t, frame.Diagnostics, 1)
		d := frame.Diagnostics[0]
		require.Equal(t, tc.code, d.Code)
		require.Equal(t, map[string]string{"__name__": metric, "region": region, "source": tc.source}, d.Labels)
		require.Equal(t, tc.last, d.ObservationMS)
		require.JSONEq(t, `{"status":"success","data":{"resultType":"vector","result":[]}}`, string(api.mapAt(t, "geo_count("+q+")", when, http.StatusOK)))
	}
	incompatible := &geotest.Observation{
		TimestampMs: proto.Int64(when.UnixMilli()), Attrs: map[string]*geotest.Attribute{"crs": stringAttr("OTHER")},
		Geometry: &geotest.ScanGeometry{Multipoint: &geotest.MultiPoint{Points: []*geotest.Point{{X: proto.Float64(0.5), Y: proto.Float64(0.5)}}}},
	}
	api.writeGeo(t, &geotest.Series{Labels: reported, Observations: []*geotest.Observation{incompatible}})
	var reply struct{ Status, ErrorType, Error string }
	raw := api.mapAt(t, "geo_contain("+query+",0,0,1,0,1,1,0,1,0,0)", when, http.StatusUnprocessableEntity)
	require.NoError(t, json.Unmarshal(raw, &reply))
	require.Equal(t, "error", reply.Status)
	require.Equal(t, "execution", reply.ErrorType)
	require.Contains(t, reply.Error, `incompatible CRS "OTHER"`)
	require.Contains(t, reply.Error, `polygon uses "LOCAL"`)
}

func TestGeoRoutePrefixHTTP(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("enabled_%t", enabled), func(t *testing.T) {
			dir := t.TempDir()
			config := geoIntegrityConfigs(t, dir)
			addr := fmt.Sprintf("127.0.0.1:%d", testutil.RandomUnprivilegedPort(t))
			const prefix = "/spatial"
			api := geoTestAPI{base: "http://" + addr + prefix, client: &http.Client{Timeout: 5 * time.Second}}
			args := []string{"--config.file=" + config, "--web.listen-address=" + addr, "--web.route-prefix=" + prefix, "--storage.tsdb.path=" + filepath.Join(dir, "tsdb"), "--storage.geo.path=" + filepath.Join(dir, "geo")}
			if enabled {
				args = append(args, "--web.enable-geo-receiver", "--geo.config.file="+filepath.Join(dir, "geo.yml"))
			}
			t.Cleanup(startGeoTestServer(t, os.Getenv("GEOPROMETHEUS_TEST_BINARY"), args, api.base, api.client))
			at := geoFixtureTime()
			payload, err := compatGeoBatch(at.UnixMilli())
			require.NoError(t, err)
			query, err := json.Marshal(map[string]string{"query": "geo_count(geo_tsdb(fire_hotspots,1m))", "time": at.Format(time.RFC3339)})
			require.NoError(t, err)
			for _, route := range []string{"", prefix} {
				target := geoTestAPI{base: "http://" + addr + route, client: api.client}
				write, err := compatWrite(t.Context(), target, compatGeoPath, compatGeoType, payload)
				require.NoError(t, err)
				resp, err := target.client.Post(target.base+"/api/geo/v1/query", "application/json", bytes.NewReader(query))
				require.NoError(t, err)
				raw, err := io.ReadAll(resp.Body)
				resp.Body.Close()
				require.NoError(t, err)
				require.Empty(t, resp.Header.Get(geo.AcknowledgedHeader))
				if enabled && route == prefix {
					require.NoError(t, writepb.CheckAcknowledgement(write, 2))
					require.Equal(t, http.StatusOK, resp.StatusCode)
					rows := geoSamples(t, raw)
					require.Len(t, rows, 1)
					require.Equal(t, "3", rows[0].Value[1])
				} else {
					require.Equal(t, http.StatusNotFound, write.StatusCode)
					require.Empty(t, write.Header.Get(geo.AcknowledgedHeader))
					require.Equal(t, http.StatusNotFound, resp.StatusCode, string(raw))
				}
				t.Logf("enabled=%t route=%q write=%d ack=%q query=%d body=%s", enabled, route, write.StatusCode, write.Header.Get(geo.AcknowledgedHeader), resp.StatusCode, raw)
			}
		})
	}
}
