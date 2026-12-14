// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo/geotest"
	"github.com/prometheus/prometheus/geo/writepb"
	"github.com/prometheus/prometheus/prompb"
	writev2 "github.com/prometheus/prometheus/prompb/io/prometheus/write/v2"
	"github.com/prometheus/prometheus/util/testutil"
)

const (
	compatGeoPath = "/api/geo/v1/write"
	compatRWPath  = "/api/v1/write"
	compatGeoType = "application/x-protobuf; proto=geoprometheus.write.v2.Request"
	compatV1Type  = "application/x-protobuf;proto=prometheus.WriteRequest"
	compatV2Type  = "application/x-protobuf;proto=io.prometheus.write.v2.Request"
)

func compatWrite(ctx context.Context, api geoTestAPI, path, typ string, raw []byte) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, api.base+path, bytes.NewReader(snappy.Encode(nil, raw)))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", typ)
	req.Header.Set("Content-Encoding", "snappy")
	resp, err := api.client.Do(req)
	if err != nil {
		return nil, err
	}
	_, err = io.Copy(io.Discard, resp.Body)
	return resp, errors.Join(err, resp.Body.Close())
}

func compatGeoBatch(ms int64) ([]byte, error) {
	point := &geotest.Point{X: proto.Float64(121.47), Y: proto.Float64(31.23)}
	return geotest.Marshal(&geotest.Request{Series: []*geotest.Series{
		{Labels: map[string]string{"__name__": "vehicle_position", "fleet": "east", "vehicle_id": "42"}, Observations: []*geotest.Observation{{
			TimestampMs: &ms, Geometry: &geotest.PointGeometry{Point: point},
		}}},
		{Labels: map[string]string{"__name__": "fire_hotspots", "region": "forest_17"}, Observations: []*geotest.Observation{{
			TimestampMs: &ms, Geometry: &geotest.ScanGeometry{Multipoint: &geotest.MultiPoint{Points: []*geotest.Point{point, point, point}}},
		}}},
	}})
}

func TestGeoCompatibilityMatrixHTTP(t *testing.T) {
	upstream := os.Getenv("GEOPROMETHEUS_UPSTREAM_BINARY")
	project := os.Getenv("GEOPROMETHEUS_TEST_BINARY")
	for _, tc := range []struct {
		name, binary  string
		geo, rw, load bool
	}{
		{"upstream", upstream, false, true, false},
		{"project_off", project, false, true, false},
		{"project_idle", project, true, true, false},
		{"project_writing", project, true, true, true},
		{"project_neither_receiver", project, false, false, false},
		{"project_geo_only", project, true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.name == "upstream" && tc.binary == "" {
				t.Skip("set GEOPROMETHEUS_UPSTREAM_BINARY for the upstream release comparison")
			}
			dir := t.TempDir()
			addr := fmt.Sprintf("127.0.0.1:%d", testutil.RandomUnprivilegedPort(t))
			const prefix = "/geo-compat"
			api := geoTestAPI{base: "http://" + addr + prefix, client: &http.Client{Timeout: 5 * time.Second}}
			cfg := filepath.Join(dir, "prometheus.yml")
			content := fmt.Sprintf(`global:
  scrape_interval: 300ms
  scrape_timeout: 250ms
  evaluation_interval: 300ms
scrape_configs:
- job_name: prometheus
  metrics_path: %s/metrics
  static_configs:
  - targets: [%q]
rule_files: [rules.yml]
`, prefix, addr)
			require.NoError(t, os.WriteFile(cfg, []byte(content), 0o600))
			require.NoError(t, os.WriteFile(filepath.Join(dir, "rules.yml"), []byte("groups:\n- name: compat\n  rules:\n  - record: job:up:sum\n    expr: sum by(job) (up)\n"), 0o600))
			args := []string{"--config.file=" + cfg, "--web.listen-address=" + addr, "--web.route-prefix=" + prefix, "--storage.tsdb.path=" + filepath.Join(dir, "tsdb")}
			if tc.rw {
				args = append(args, "--web.enable-remote-write-receiver")
			}
			if tc.name != "upstream" {
				args = append(args, "--storage.geo.path="+filepath.Join(dir, "geo"))
			}
			if tc.geo {
				geoConfig := filepath.Join(dir, "geo.yml")
				require.NoError(t, os.WriteFile(geoConfig, []byte("metrics:\n  vehicle_position: {geometry: point}\n  fire_hotspots: {geometry: multipoint}\n"), 0o600))
				args = append(args, "--web.enable-geo-receiver", "--geo.config.file="+geoConfig)
			}
			t.Cleanup(startGeoTestServer(t, tc.binary, args, api.base, api.client))
			var build struct{ Data struct{ Version string } }
			require.NoError(t, json.Unmarshal(api.request(t, http.MethodGet, "/api/v1/status/buildinfo", nil, nil, http.StatusOK), &build))
			if tc.name == "upstream" {
				require.Equal(t, "3.16.0", build.Data.Version)
			}
			var batches atomic.Int64
			var stopLoad func()
			if tc.load {
				ctx, cancel := context.WithCancel(t.Context())
				done := make(chan error, 1)
				go func() {
					tick := time.NewTicker(25 * time.Millisecond)
					defer tick.Stop()
					for {
						select {
						case <-ctx.Done():
							done <- nil
							return
						case ts := <-tick.C:
							b, err := compatGeoBatch(ts.UnixMilli())
							if err == nil {
								var resp *http.Response
								resp, err = compatWrite(ctx, api, compatGeoPath, compatGeoType, b)
								if err == nil {
									err = writepb.CheckAcknowledgement(resp, 2)
								}
							}
							if err != nil {
								if ctx.Err() != nil {
									err = nil
								}
								done <- err
								return
							}
							batches.Add(1)
						}
					}
				}()
				stopLoad = sync.OnceFunc(func() { cancel(); require.NoError(t, <-done) })
				t.Cleanup(stopLoad)
				require.Eventually(t, func() bool { return batches.Load() > 0 }, 10*time.Second, 20*time.Millisecond)
			}

			require.Eventually(t, func() bool {
				v := api.instant(t, `job:up:sum{job="prometheus"}`, time.Now())
				return len(v) == 1 && v[0].Value[1] == "1"
			}, 15*time.Second, 100*time.Millisecond)
			now := time.Now()
			for _, expr := range []string{`up{job="prometheus"}`, `job:up:sum{job="prometheus"}`, `sum(max_over_time(up{job="prometheus"}[1m]))`} {
				v := api.instant(t, expr, now)
				require.Len(t, v, 1, expr)
				require.Equal(t, "1", v[0].Value[1], expr)
			}
			begin := batches.Load()
			v1, err := (&prompb.WriteRequest{Timeseries: []prompb.TimeSeries{{Labels: []prompb.Label{{Name: "__name__", Value: "compat_v1"}}, Samples: []prompb.Sample{{Timestamp: now.UnixMilli(), Value: 17}}}}}).Marshal()
			require.NoError(t, err)
			v2, err := (&writev2.Request{Symbols: []string{"", "__name__", "compat_v2"}, Timeseries: []writev2.TimeSeries{{LabelsRefs: []uint32{1, 2}, Samples: []writev2.Sample{{Timestamp: now.UnixMilli(), Value: 23}}}}}).Marshal()
			require.NoError(t, err)
			g, err := compatGeoBatch(now.UnixMilli() + 1000)
			require.NoError(t, err)
			nativeStatus := map[string]int{}
			var nativeToGeo int
			for _, native := range []struct {
				name, typ, want string
				data            []byte
			}{
				{"compat_v1", compatV1Type, "17", v1}, {"compat_v2", compatV2Type, "23", v2},
			} {
				r, err := compatWrite(t.Context(), api, compatRWPath, native.typ, native.data)
				require.NoError(t, err)
				nativeStatus[native.name] = r.StatusCode
				if tc.rw {
					require.Equal(t, http.StatusNoContent, r.StatusCode)
					if native.typ == compatV2Type {
						require.Equal(t, "1", r.Header.Get("X-Prometheus-Remote-Write-Samples-Written"))
					}
					v := api.instant(t, native.name, now)
					require.Len(t, v, 1)
					require.Equal(t, native.want, v[0].Value[1])
				} else {
					require.Equal(t, http.StatusNotFound, r.StatusCode)
					require.Empty(t, api.instant(t, native.name, now))
				}
				r, err = compatWrite(t.Context(), api, compatGeoPath, native.typ, native.data)
				require.NoError(t, err)
				nativeToGeo = r.StatusCode
				if tc.geo {
					require.Equal(t, http.StatusUnsupportedMediaType, r.StatusCode)
				} else {
					require.Equal(t, http.StatusNotFound, r.StatusCode)
				}
				require.Error(t, writepb.CheckAcknowledgement(r, 2))
			}
			r, err := compatWrite(t.Context(), api, compatRWPath, compatGeoType, g)
			require.NoError(t, err)
			require.Error(t, writepb.CheckAcknowledgement(r, 2))
			wrongStatus := r.StatusCode
			r, err = compatWrite(t.Context(), api, compatGeoPath, compatGeoType, g)
			require.NoError(t, err)
			if tc.geo {
				require.NoError(t, writepb.CheckAcknowledgement(r, 2))
				v := api.projectInstant(t, `geo_count(geo_latest(fire_hotspots,1m))`, now.Add(time.Second))
				require.Len(t, v, 1)
				require.Equal(t, "3", v[0].Value[1])
			} else {
				require.Equal(t, http.StatusNotFound, r.StatusCode)
				require.Error(t, writepb.CheckAcknowledgement(r, 2))
			}
			if tc.load {
				require.Eventually(t, func() bool { return batches.Load() > begin }, 10*time.Second, 25*time.Millisecond)
				stopLoad()
			}
			if !tc.geo && tc.name != "upstream" {
				_, err := os.Stat(filepath.Join(dir, "geo"))
				require.ErrorIs(t, err, os.ErrNotExist)
			}
			t.Logf("COMPAT state=%s prefix=%s shared_listener=true up=1 recording=1 native_promql=1 rw_enabled=%t geo_enabled=%t v1_http=%d v2_http=%d native_to_geo_http=%d geo_http=%d geo_to_native_http=%d geo_to_native_ack=false background_batches=%d", tc.name, prefix, tc.rw, tc.geo, nativeStatus["compat_v1"], nativeStatus["compat_v2"], nativeToGeo, r.StatusCode, wrongStatus, batches.Load())
		})
	}
}
