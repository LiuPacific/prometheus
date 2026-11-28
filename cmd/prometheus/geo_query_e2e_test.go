// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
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

type mapPoint struct {
	X, Y  float64
	Attrs map[string]any
}

type mapObservation struct {
	Labels   map[string]string
	MS       int64 `json:"observation_ms"`
	Geometry string
	CRS      string
	Attrs    map[string]any
	Points   []mapPoint
}

type mapResponse struct {
	EvaluationMS int64 `json:"evaluation_ms"`
	Observations []mapObservation
	Diagnostics  []struct {
		Code          string
		Labels        map[string]string
		ObservationMS *int64 `json:"observation_ms"`
	}
}

// TestGeoQueryHTTP reads a pre-upgrade ledger using the public map API, then
// compares instant and range projections to geometry from the running server.
func TestGeoQueryHTTP(t *testing.T) {
	dir := t.TempDir()
	config := filepath.Join(dir, "prometheus.yml")
	geoConfig := filepath.Join(dir, "geo.yml")
	legacy := os.Getenv("GEOPROMETHEUS_M1_BINARY")
	writeConfig := func(crs string, identity, inline bool) {
		t.Helper()
		content := fmt.Sprintf(`metrics:
    vehicle_position:
      geometry: point
      default_crs: %s
      point_attributes: {speed: float64, state: string}
    fire_hotspots:
      geometry: multipoint
      observation_attributes: {quality: string}
      point_attributes: {confidence: float64, class: string}
`, crs)
		if identity {
			content = strings.Replace(content, "geometry: point\n", "geometry: point\n      identity_labels: [fleet, vehicle_id]\n", 1)
			content = strings.Replace(content, "geometry: multipoint\n", "geometry: multipoint\n      identity_labels: [region, source]\n", 1)
		}
		if inline {
			require.NoError(t, os.WriteFile(config, []byte("geo:\n  "+strings.ReplaceAll(strings.TrimSuffix(content, "\n"), "\n", "\n  ")+"\n"), 0o600))
			return
		}
		require.NoError(t, os.WriteFile(config, []byte("{}\n"), 0o600))
		require.NoError(t, os.WriteFile(geoConfig, []byte(content), 0o600))
	}
	addr := "127.0.0.1:" + strconv.Itoa(testutil.RandomUnprivilegedPort(t))
	base := "http://" + addr + "/spatial"
	client := &http.Client{Timeout: 10 * time.Second}
	args := []string{"--config.file=" + config, "--web.listen-address=" + addr, "--web.route-prefix=/spatial", "--web.enable-lifecycle", "--web.enable-remote-write-receiver", "--web.enable-geo-receiver", "--storage.geo.path=" + filepath.Join(dir, "geo"), "--storage.tsdb.path=" + filepath.Join(dir, "tsdb")}

	postProto := func(path, typ string, body []byte) *http.Response {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, base+path, bytes.NewReader(snappy.Encode(nil, body)))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/x-protobuf;proto="+typ)
		req.Header.Set("Content-Encoding", "snappy")
		resp, err := client.Do(req)
		require.NoError(t, err)
		return resp
	}
	write := func(series ...*writepb.Series) {
		t.Helper()
		raw, err := proto.Marshal(&writepb.Request{Series: series})
		require.NoError(t, err)
		n := 0
		for _, s := range series {
			n += len(s.Observations)
		}
		resp := postProto("/api/geo/v1/write", "geoprometheus.write.v1.Request", raw)
		message, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		require.NoError(t, err)
		require.NoError(t, writepb.CheckAcknowledgement(resp, n), string(message))
	}
	point := func(x, y float64) *writepb.Point { return &writepb.Point{X: proto.Float64(x), Y: proto.Float64(y)} }
	scan := func(ms int64, crs string, points ...*writepb.Point) *writepb.Observation {
		o := &writepb.Observation{TimestampMs: proto.Int64(ms), Geometry: &writepb.Observation_Multipoint{Multipoint: &writepb.MultiPoint{Points: points}}}
		if crs != "" {
			o.Attrs = map[string]*writepb.Attribute{"crs": {Value: &writepb.Attribute_Text{Text: crs}}}
		}
		return o
	}
	writeConfig("OGC:CRS84", false, legacy != "")
	newArgs := append([]string{"--geo.config.file=" + geoConfig}, args...)
	firstArgs := newArgs
	if legacy != "" {
		firstArgs = args
	}
	stop := startGeoTestServer(t, legacy, firstArgs, base, client)
	vehicle := &writepb.Series{Labels: map[string]string{"__name__": "vehicle_position", "fleet": "east", "vehicle_id": "42"}}
	for i := range 10 {
		p := point(float64(i), 0)
		if i == 0 {
			p.Attrs = map[string]*writepb.Attribute{"speed": {Value: &writepb.Attribute_Number{}}, "state": {Value: &writepb.Attribute_Text{}}}
		}
		vehicle.Observations = append(vehicle.Observations, &writepb.Observation{TimestampMs: proto.Int64(int64(i)), Geometry: &writepb.Observation_Point{Point: p}})
	}
	one, two := point(10, 11), point(12, 13)
	write(vehicle, &writepb.Series{Labels: map[string]string{"__name__": "fire_hotspots", "region": "forest_17"}, Observations: []*writepb.Observation{scan(0, "explicit", one, two, one), scan(1, "")}})
	writeConfig("LOCAL", false, legacy != "")
	resp, err := client.Post(base+"/-/reload", "text/plain", nil)
	require.NoError(t, err)
	resp.Body.Close()
	require.Equal(t, 200, resp.StatusCode)
	next := proto.CloneOf(vehicle.Observations[0])
	next.TimestampMs = proto.Int64(10)
	write(&writepb.Series{Labels: vehicle.Labels, Observations: []*writepb.Observation{next}})
	stop()
	writeConfig("LOCAL", true, false)
	stop = startGeoTestServer(t, os.Getenv("GEOPROMETHEUS_TEST_BINARY"), newArgs, base, client)
	defer stop()

	mapQuery := func(expr string, ms int64, status int) mapResponse {
		t.Helper()
		body, err := json.Marshal(map[string]string{"query": expr, "time": time.UnixMilli(ms).UTC().Format(time.RFC3339Nano)})
		require.NoError(t, err)
		resp, err := client.Post(base+"/api/geo/v1/query", "application/json", bytes.NewReader(body))
		require.NoError(t, err)
		raw, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		require.NoError(t, err)
		require.Equal(t, status, resp.StatusCode, "%s: %s", expr, raw)
		var reply struct {
			Status string
			Data   mapResponse
			Error  string
		}
		require.NoError(t, json.Unmarshal(raw, &reply))
		if status != 200 {
			require.NotEmpty(t, reply.Error)
			return mapResponse{}
		}
		require.Equal(t, "success", reply.Status)
		require.Equal(t, ms, reply.Data.EvaluationMS)
		return reply.Data
	}

	const cars = `vehicle_position{fleet="east",vehicle_id="42"}`
	trajectory := mapQuery("geo_raw("+cars+"[1s])", 10, 200)
	require.Len(t, trajectory.Observations, 11)
	require.Empty(t, trajectory.Diagnostics)
	for i, o := range trajectory.Observations {
		require.Equal(t, "Point", o.Geometry)
		require.Equal(t, int64(i), o.MS)
		require.Equal(t, vehicle.Labels, o.Labels)
		require.Len(t, o.Points, 1)
		want := float64(i)
		crs := "OGC:CRS84"
		if i == 10 {
			want = 0
			crs = "LOCAL"
		}
		require.Equal(t, want, o.Points[0].X)
		require.Zero(t, o.Points[0].Y)
		require.Equal(t, crs, o.CRS)
		if i == 0 || i == 10 {
			require.Equal(t, map[string]any{"speed": float64(0), "state": ""}, o.Points[0].Attrs)
		} else {
			require.Empty(t, o.Points[0].Attrs)
		}
	}
	old := mapQuery(`geo_raw(fire_hotspots{region="forest_17",source=""}[1s])`, 10, 200)
	require.Len(t, old.Observations, 2)
	require.Equal(t, "MultiPoint", old.Observations[0].Geometry)
	require.Equal(t, "MultiPoint", old.Observations[1].Geometry)
	require.Equal(t, "explicit", old.Observations[0].CRS)
	require.Equal(t, int64(0), old.Observations[0].MS)
	require.Len(t, old.Observations[0].Points, 3)
	require.Equal(t, old.Observations[0].Points[0], old.Observations[0].Points[2])
	require.Equal(t, 12.0, old.Observations[0].Points[1].X)
	require.Equal(t, int64(1), old.Observations[1].MS)
	require.NotNil(t, old.Observations[1].Points)
	require.Empty(t, old.Observations[1].Points)
	t.Log("map replay verified the M1 ledger: 11 positions with frozen CRS, ordered duplicate members and an empty scan")

	fireLabels := map[string]string{"__name__": "fire_hotspots", "region": "forest_17", "source": "satellite_a"}
	const fires = `fire_hotspots{region="forest_17",source="satellite_a"}`
	const latest = "geo_latest(" + fires + ",10m)"
	const count = "geo_count(" + latest + ")"
	const bbox = "geo_bbox(" + latest + `,121.470,31.230,121.482,31.241,"OGC:CRS84")`
	const high = "geo_attr_ge(" + bbox + `,"confidence",0.9)`
	start := time.Date(2026, 11, 28, 10, 0, 0, 0, time.UTC)
	at := func(minute int) int64 { return start.Add(time.Duration(minute) * time.Minute).UnixMilli() }
	fp := func(x, y, conf float64, class string) *writepb.Point {
		p := point(x, y)
		p.Attrs = map[string]*writepb.Attribute{"confidence": {Value: &writepb.Attribute_Number{Number: conf}}}
		if class != "" {
			p.Attrs["class"] = &writepb.Attribute{Value: &writepb.Attribute_Text{Text: class}}
		}
		return p
	}
	frame := scan(at(0), "OGC:CRS84", fp(121.470, 31.230, .96, "fire"), fp(121.482, 31.241, .81, ""))
	frame.Attrs["quality"] = &writepb.Attribute{Value: &writepb.Attribute_Text{Text: "verified"}}
	write(&writepb.Series{Labels: fireLabels, Observations: []*writepb.Observation{
		scan(at(-5), "OGC:CRS84", fp(121.470, 31.230, .96, "fire")), frame, scan(at(5), "OGC:CRS84"),
	}})
	mapped := mapQuery(high, at(2), 200)
	require.Len(t, mapped.Observations, 1)
	row := mapped.Observations[0]
	require.Equal(t, fireLabels, row.Labels)
	require.Equal(t, at(0), row.MS)
	require.Equal(t, "verified", row.Attrs["quality"])
	require.Len(t, row.Points, 1)
	require.Equal(t, mapPoint{121.470, 31.230, map[string]any{"confidence": .96, "class": "fire"}}, row.Points[0])
	require.Len(t, mapQuery(`geo_attr_eq(`+bbox+`,"class","fire")`, at(2), 200).Observations[0].Points, 1)
	for _, minute := range []int{5, 15} {
		o := mapQuery(latest, at(minute), 200)
		require.Len(t, o.Observations, 1)
		require.Empty(t, o.Observations[0].Points)
		require.Empty(t, o.Diagnostics)
	}
	stale := mapQuery(latest, at(16), 200)
	require.Empty(t, stale.Observations)
	require.Len(t, stale.Diagnostics, 1)
	require.Equal(t, "stale", stale.Diagnostics[0].Code)
	require.Equal(t, fireLabels, stale.Diagnostics[0].Labels)
	require.Equal(t, proto.Int64(at(5)), stale.Diagnostics[0].ObservationMS)
	missing := mapQuery(strings.Replace(latest, "forest_17", "never_seen", 1), at(2), 200)
	require.Len(t, missing.Diagnostics, 1)
	require.Equal(t, "missing", missing.Diagnostics[0].Code)
	require.Equal(t, "never_seen", missing.Diagnostics[0].Labels["region"])
	require.Nil(t, missing.Diagnostics[0].ObservationMS)
	crs := mapQuery(`geo_bbox(geo_latest(fire_hotspots{region="forest_17",source=""},10m),0,0,99,99,"OGC:CRS84")`, 1, 200)
	require.Len(t, crs.Diagnostics, 1)
	require.Equal(t, "incompatible_crs", crs.Diagnostics[0].Code)
	require.Empty(t, mapQuery(`geo_bbox(geo_latest(`+cars+`,10m),0,0,1,0,"OGC:CRS84")`, 9, 200).Observations[0].Points)

	type sample struct {
		Metric map[string]string
		Value  []any
		Values [][]any
	}
	query := func(params map[string]string, status int) []sample {
		t.Helper()
		body, err := json.Marshal(params)
		require.NoError(t, err)
		resp, err := client.Post(base+"/api/geo/v1/query", "application/json", bytes.NewReader(body))
		require.NoError(t, err)
		data, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		require.NoError(t, err)
		require.Equal(t, status, resp.StatusCode, "%s: %s", params["query"], data)
		var reply struct {
			Error string
			Data  struct{ Result []sample }
		}
		require.NoError(t, json.Unmarshal(data, &reply))
		if status != 200 {
			require.NotEmpty(t, reply.Error)
		}
		return reply.Data.Result
	}
	instant := func(expr string, ms int64, status int) []sample {
		t.Helper()
		return query(map[string]string{"query": expr, "time": time.UnixMilli(ms).UTC().Format(time.RFC3339Nano)}, status)
	}
	check := func(expr string, ms int64, want string) {
		t.Helper()
		rows := instant(expr, ms, 200)
		require.Len(t, rows, 1, expr)
		require.Equal(t, []any{float64(ms) / 1000, want}, rows[0].Value, expr)
	}
	check(count, at(2), "2")
	check("geo_count("+high+")", at(2), "1")
	check("geo_count("+bbox+")", at(2), "2")
	require.Equal(t, map[string]string{"region": "forest_17", "source": "satellite_a"}, instant(count, at(2), 200)[0].Metric)
	check(count, at(5), "0")
	check(count, at(15), "0")
	instant(count, at(16), 422)
	instant(strings.Replace(count, "forest_17", "never_seen", 1), at(2), 422)
	check("geo_count_over_time(geo_raw("+fires+"[10m]))", at(5), "2")
	check("geo_count_over_time(geo_raw("+fires+"[11m]))", at(5), "3")
	check("geo_count_over_time(geo_raw("+fires+"[5m]))", at(5), "0")
	instant("geo_count_over_time(geo_raw("+fires+"[4m]))", at(10), 422)
	check("geo_count(geo_latest("+fires+" offset 5m, 10m))", at(7), "2")
	fixed := fmt.Sprintf("geo_count(geo_latest(%s @ %d offset 5m,10m))", fires, at(7)/1000)
	check(fixed, at(16), "2")
	anchored := mapQuery("geo_latest("+fires+" @ end() offset 5m,10m)", at(7), 200)
	require.Len(t, anchored.Observations, 1)
	require.Equal(t, at(0), anchored.Observations[0].MS)
	check("sum_over_time(("+count+")[5m:1m])", at(7), "4")
	instant("geo_count(geo_raw("+fires+"[1m]))", at(2), 400)
	instant("geo_count_over_time("+latest+")", at(2), 400)
	instant("geo_count(geo_attr_eq("+latest+`,"confidence","high"))`, at(2), 422)
	instant(`geo_count(geo_bbox(geo_latest(`+fires+`,10m),0,0,1,1,"OTHER"))`, at(2), 422)
	for _, invalidTime := range []string{"NaN", "1e16", "-1e16"} {
		query(map[string]string{"query": count, "time": invalidTime}, 400)
	}
	rangeParams := map[string]string{"query": count, "start": time.UnixMilli(at(2)).UTC().Format(time.RFC3339), "end": time.UnixMilli(at(12)).UTC().Format(time.RFC3339), "step": "5m"}
	ranged := query(rangeParams, 200)
	require.Len(t, ranged, 1)
	require.Len(t, ranged[0].Values, 3)
	for i, row := range ranged[0].Values {
		require.Equal(t, instant(count, at(2+5*i), 200)[0].Value, row)
	}
	rangeParams["query"] = "geo_count(geo_latest(" + fires + " @ start(),10m))"
	anchoredRange := query(rangeParams, 200)
	require.Len(t, anchoredRange, 1)
	require.Len(t, anchoredRange[0].Values, 3)
	for _, row := range anchoredRange[0].Values {
		require.Equal(t, "2", row[1])
	}
	// The same label set and metric name is valid independently in both stores.
	native, err := (&prompb.WriteRequest{Timeseries: []prompb.TimeSeries{{Labels: []prompb.Label{{Name: "__name__", Value: "fire_hotspots"}, {Name: "region", Value: "forest_17"}, {Name: "source", Value: "satellite_a"}}, Samples: []prompb.Sample{{Value: 40, Timestamp: at(2)}}}}}).Marshal()
	require.NoError(t, err)
	resp = postProto("/api/v1/write", "prometheus.WriteRequest", native)
	resp.Body.Close()
	require.Equal(t, 204, resp.StatusCode)
	check(fires, at(2), "40")
	check(fires+" + on(region,source) "+count, at(2), "42")
	t.Log("10:02 total=2 high=1; 10:05/10:15 current=0; 10:16 stale; 10:05 ten-minute raw count=2; mixed native+Geo=42")
	t.Log("query_range matches three instant queries (2,0,0); @ start(), @ end(), offset and subquery steps verified")
}
