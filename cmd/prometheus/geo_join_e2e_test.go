// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo/writepb"
	"github.com/prometheus/prometheus/prompb"
	"github.com/prometheus/prometheus/util/testutil"
)

type geoTestAPI struct {
	base   string
	client *http.Client
}

func openGeoTestAPI(t *testing.T, config, dir string) geoTestAPI {
	t.Helper()
	addr := fmt.Sprintf("127.0.0.1:%d", testutil.RandomUnprivilegedPort(t))
	api := geoTestAPI{base: "http://" + addr + "/spatial", client: &http.Client{Timeout: 8 * time.Second}}
	args := []string{"--config.file=" + config, "--geo.config.file=" + filepath.Join(dir, "geo.yml"), "--query.max-concurrency=1", "--web.listen-address=" + addr, "--web.route-prefix=/spatial", "--web.enable-lifecycle", "--web.enable-remote-write-receiver", "--web.enable-geo-receiver", "--storage.geo.path=" + filepath.Join(dir, "geo"), "--storage.tsdb.path=" + filepath.Join(dir, "tsdb")}
	stop := startGeoTestServer(t, os.Getenv("GEOPROMETHEUS_TEST_BINARY"), args, api.base, api.client)
	t.Cleanup(stop)
	return api
}

func (a geoTestAPI) request(t *testing.T, method, path string, hdr http.Header, body []byte, status int) []byte {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, a.base+path, bytes.NewReader(body))
	require.NoError(t, err)
	req.Header = hdr
	res, err := a.client.Do(req)
	require.NoError(t, err)
	defer res.Body.Close()
	raw, err := io.ReadAll(res.Body)
	require.NoError(t, err)
	require.Equal(t, status, res.StatusCode, "%s: %s", path, raw)
	return raw
}

func (a geoTestAPI) writeProto(t *testing.T, path, message string, raw []byte) {
	t.Helper()
	hdr := http.Header{"Content-Type": {"application/x-protobuf;proto=" + message}, "Content-Encoding": {"snappy"}}
	a.request(t, http.MethodPost, path, hdr, snappy.Encode(nil, raw), http.StatusNoContent)
}

func (a geoTestAPI) writeGeo(t *testing.T, series ...*writepb.Series) {
	t.Helper()
	raw, err := proto.Marshal(&writepb.Request{Series: series})
	require.NoError(t, err)
	a.writeProto(t, "/api/geo/v1/write", "geoprometheus.write.v1.Request", raw)
}

func (a geoTestAPI) mapAt(t *testing.T, expr string, at time.Time, status int) []byte {
	t.Helper()
	body, err := json.Marshal(map[string]string{"query": expr, "time": at.UTC().Format(time.RFC3339Nano)})
	require.NoError(t, err)
	return a.request(t, http.MethodPost, "/api/geo/v1/query", http.Header{"Content-Type": {"application/json"}}, body, status)
}

type geoTestSample struct {
	Metric map[string]string
	Value  []any
}

func (a geoTestAPI) instant(t *testing.T, expr string, at time.Time) []geoTestSample {
	t.Helper()
	params := url.Values{"query": {expr}, "time": {at.UTC().Format(time.RFC3339Nano)}}
	raw := a.request(t, http.MethodGet, "/api/v1/query?"+params.Encode(), nil, nil, 200)
	return geoSamples(t, raw)
}

func (a geoTestAPI) projectInstant(t *testing.T, expr string, at time.Time) []geoTestSample {
	t.Helper()
	return geoSamples(t, a.mapAt(t, expr, at, http.StatusOK))
}

func geoSamples(t *testing.T, raw []byte) []geoTestSample {
	t.Helper()
	var reply struct {
		Data struct{ Result []geoTestSample }
	}
	require.NoError(t, json.Unmarshal(raw, &reply))
	return reply.Data.Result
}

func TestGeoJoinHTTP(t *testing.T) {
	dir := t.TempDir()
	cfg := filepath.Join(dir, "prometheus.yml")
	require.NoError(t, os.WriteFile(cfg, []byte("{}\n"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "geo.yml"), []byte("metrics:\n    vehicle_position:\n      geometry: point\n      identity_labels: [fleet, vehicle_id]\n      default_crs: 'OGC:CRS84'\n"), 0o600))
	api := openGeoTestAPI(t, cfg, dir)
	at := time.Date(2026, 11, 28, 10, 0, 0, 0, time.UTC)
	vehicle := func(fleet, version string, age time.Duration, x float64) *writepb.Series {
		return &writepb.Series{Labels: map[string]string{"__name__": "vehicle_position", "fleet": fleet, "vehicle_id": "42", "version": version}, Observations: []*writepb.Observation{{TimestampMs: proto.Int64(at.Add(-age).UnixMilli()), Geometry: &writepb.Observation_Point{Point: &writepb.Point{X: proto.Float64(x), Y: proto.Float64(31.23)}}}}}
	}
	api.writeGeo(t, vehicle("east", "gps", 18*time.Second, 121.47), vehicle("west", "gps", 20*time.Second, 120.1), vehicle("east", "old", 3*time.Minute, 121.4))
	var temps []prompb.TimeSeries
	for _, s := range []struct {
		fleet, probe string
		value        float64
	}{{"east", "a", 94.5}, {"east", "b", 91}, {"west", "a", 96}, {"south", "a", 91}, {"north", "b", 83}} {
		temp := prompb.TimeSeries{Samples: []prompb.Sample{{Timestamp: at.UnixMilli(), Value: s.value}}}
		ls := map[string]string{"__name__": "engine_temperature_celsius", "fleet": s.fleet, "vehicle_id": "42", "sensor": s.probe}
		for _, name := range slices.Sorted(maps.Keys(ls)) {
			temp.Labels = append(temp.Labels, prompb.Label{Name: name, Value: ls[name]})
		}
		temps = append(temps, temp)
	}
	raw, err := (&prompb.WriteRequest{Timeseries: temps}).Marshal()
	require.NoError(t, err)
	api.writeProto(t, "/api/v1/write", "prometheus.WriteRequest", raw)
	const metric = "max by (fleet, vehicle_id) (engine_temperature_celsius) > 90"
	const geom = `geo_latest(vehicle_position{version="gps"},2m)`
	join := func(g, m string) string { return "geo_join(" + g + "," + m + `,"fleet","vehicle_id")` }
	type joinedRow struct {
		mapObservation
		Key          map[string]string
		MetricLabels map[string]string `json:"metric_labels"`
		EvaluationMS int64             `json:"evaluation_ms"`
		Value        float64
	}
	type joinReply struct {
		Data struct {
			mapResponse
			Rows []joinedRow
		}
	}
	var features struct {
		Data struct {
			Functions map[string]bool `json:"promql_functions"`
		}
	}
	require.NoError(t, json.Unmarshal(api.request(t, http.MethodGet, "/api/v1/features", nil, nil, http.StatusOK), &features))
	for _, fn := range []string{"geo_latest", "geo_raw", "geo_bbox", "geo_attr_ge", "geo_attr_eq", "geo_count", "geo_count_over_time", "geo_join"} {
		require.NotContains(t, features.Data.Functions, fn)
	}
	params := url.Values{"query": {join(geom, metric)}}
	for _, endpoint := range []string{"format_query", "parse_query", "query"} {
		api.request(t, http.MethodGet, "/api/v1/"+endpoint+"?"+params.Encode(), nil, nil, http.StatusBadRequest)
	}
	var joined joinReply
	require.NoError(t, json.Unmarshal(api.mapAt(t, join(geom, metric), at, http.StatusOK), &joined))
	require.Equal(t, at.UnixMilli(), joined.Data.EvaluationMS)
	require.Len(t, joined.Data.Rows, 2)
	native := api.instant(t, metric, at)
	require.Len(t, native, 3)
	seen := map[string]bool{}
	for _, row := range joined.Data.Rows {
		fleet := row.Key["fleet"]
		wantX, wantTemp, age := 121.47, 94.5, 18*time.Second
		if fleet == "west" {
			wantX, wantTemp, age = 120.1, 96, 20*time.Second
		}
		seen[fleet] = true
		require.Equal(t, map[string]string{"fleet": fleet, "vehicle_id": "42"}, row.Key)
		require.Equal(t, row.Key, row.MetricLabels)
		require.Equal(t, "gps", row.Labels["version"])
		require.Equal(t, row.Key["fleet"], row.Labels["fleet"])
		require.Equal(t, at.UnixMilli(), row.EvaluationMS)
		require.Equal(t, at.Add(-age).UnixMilli(), row.MS)
		require.Equal(t, "Point", row.Geometry)
		require.Len(t, row.Points, 1)
		require.Equal(t, mapPoint{X: wantX, Y: 31.23}, row.Points[0])
		require.Equal(t, wantTemp, row.Value)
		i := slices.IndexFunc(native, func(s geoTestSample) bool { return maps.Equal(s.Metric, row.Key) })
		require.NotEqual(t, -1, i)
		require.Equal(t, fmt.Sprint(row.Value), native[i].Value[1])
	}
	require.Equal(t, map[string]bool{"east": true, "west": true}, seen)
	require.Len(t, joined.Data.Diagnostics, 1)
	require.Equal(t, "missing", joined.Data.Diagnostics[0].Code)
	require.Equal(t, "south", joined.Data.Diagnostics[0].Labels["fleet"])
	const eastMetric = `max by (fleet,vehicle_id)(engine_temperature_celsius{fleet="east"}) > 90`
	var stale struct{ Data mapResponse }
	require.NoError(t, json.Unmarshal(api.mapAt(t, join(strings.Replace(geom, "gps", "old", 1), eastMetric), at, 200), &stale))
	require.Len(t, stale.Data.Diagnostics, 1)
	require.Equal(t, "stale", stale.Data.Diagnostics[0].Code)
	require.Equal(t, proto.Int64(at.Add(-3*time.Minute).UnixMilli()), stale.Data.Diagnostics[0].ObservationMS)
	for _, expr := range []string{join("geo_latest(vehicle_position,2m)", metric), join(geom, "engine_temperature_celsius > 90"), join(geom, "max by (fleet)(engine_temperature_celsius)")} {
		out := api.mapAt(t, expr, at, 422)
		var failure struct {
			Status, Error string
			Data          json.RawMessage
		}
		require.NoError(t, json.Unmarshal(out, &failure))
		require.Equal(t, "error", failure.Status)
		require.NotEmpty(t, failure.Error)
		require.Nil(t, failure.Data)
	}
	num := api.projectInstant(t, "("+metric+") and on (fleet,vehicle_id) (geo_count(geo_bbox("+geom+`,121,31,122,32,"OGC:CRS84")) > 0)`, at)
	require.Len(t, num, 1)
	require.Equal(t, "east", num[0].Metric["fleet"])
	require.Equal(t, "94.5", num[0].Value[1])
	q := url.Values{"query": {join(geom, metric)}}
	api.request(t, http.MethodGet, "/api/v1/query?"+q.Encode(), nil, nil, 400)
	t.Log("east/42=94.5 at (121.47,31.23), observation 09:59:42 vs evaluation 10:00; west/42=96, south missing, old east 09:57 stale; ambiguous or incomplete keys rejected, native and-on east=94.5")
}
