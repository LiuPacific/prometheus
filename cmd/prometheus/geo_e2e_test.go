// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo"
	"github.com/prometheus/prometheus/geo/geotest"
	"github.com/prometheus/prometheus/geo/writepb"
	"github.com/prometheus/prometheus/prompb"
	writev2 "github.com/prometheus/prometheus/prompb/io/prometheus/write/v2"
	"github.com/prometheus/prometheus/util/testutil"
)

// startGeoTestServer can run a release binary or the normal server main in the test executable.
func startGeoTestServer(t *testing.T, binary string, args []string, base string, client *http.Client) func() {
	t.Helper()
	if binary == "" {
		binary = promPath
		args = append([]string{"-test.main"}, args...)
	}
	cmd := commandWithLogging(t, nil, binary, args...)
	require.NoError(t, cmd.Start())
	require.Eventually(t, func() bool {
		resp, err := client.Get(base + "/-/ready")
		if err != nil {
			return false
		}
		resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, readyTimeout, 25*time.Millisecond)
	return func() { require.NoError(t, cmd.Process.Kill()); require.Error(t, cmd.Wait()) }
}

func TestGeoWriteAndRecover(t *testing.T) {
	dir := t.TempDir()
	data := filepath.Join(dir, "spatial")
	configFile := filepath.Join(dir, "prometheus.yml")
	require.NoError(t, os.WriteFile(configFile, []byte("{}\n"), 0o600))
	geoConfig := filepath.Join(dir, "geo.yml")
	writeConfig := func(defaultCRS string) {
		t.Helper()
		config := fmt.Sprintf(`metrics:
    vehicle_position:
      geometry: point
      default_crs: %s
      point_attributes: {speed: float64, state: string}
    fire_hotspots:
      geometry: multipoint
`, defaultCRS)
		require.NoError(t, os.WriteFile(geoConfig, []byte(config), 0o600))
	}
	writeConfig("OGC:CRS84")
	port := testutil.RandomUnprivilegedPort(t)
	addr := "127.0.0.1:" + strconv.Itoa(port)
	base := "http://" + addr + "/geo-test"
	client := &http.Client{Timeout: 10 * time.Second}
	start := func(wait string) func() {
		t.Helper()
		args := []string{
			"--config.file=" + configFile, "--geo.config.file=" + geoConfig, "--web.listen-address=" + addr,
			"--web.route-prefix=/geo-test", "--web.enable-lifecycle",
			"--web.enable-remote-write-receiver", "--web.enable-geo-receiver",
			"--storage.geo.path=" + data, "--storage.geo.wal-buffer-bytes=400",
			"--storage.geo.group-wait=" + wait, "--storage.tsdb.path=" + filepath.Join(dir, "metrics"),
		}
		return startGeoTestServer(t, os.Getenv("GEOPROMETHEUS_TEST_BINARY"), args, base, client)
	}
	post := func(t *testing.T, path, msg string, body []byte) (int, string, string) {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, base+path, bytes.NewReader(snappy.Encode(nil, body)))
		require.NoError(t, err)
		contentType := "application/x-protobuf;proto=" + msg
		if msg == "geoprometheus.write.v2.Request" {
			contentType = "application/x-protobuf; proto=" + msg
		}
		req.Header.Set("Content-Type", contentType)
		req.Header.Set("Content-Encoding", "snappy")
		resp, err := client.Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		if path == "/api/v1/write" && msg == "geoprometheus.write.v2.Request" {
			require.Error(t, writepb.CheckAcknowledgement(resp, 12))
		}
		p, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		return resp.StatusCode, resp.Header.Get(geo.AcknowledgedHeader), string(p)
	}
	vehicle := &geotest.Series{Labels: map[string]string{"__name__": "vehicle_position", "vehicle_id": "42", "fleet": "east"}}
	for i := range 10 {
		p := &geotest.Point{X: proto.Float64(float64(i)), Y: proto.Float64(0)}
		if i == 0 {
			p.Attrs = map[string]*geotest.Attribute{"speed": {Value: &geotest.NumberValue{Number: 0}}, "state": {Value: &geotest.TextValue{Text: ""}}}
		}
		vehicle.Observations = append(vehicle.Observations, &geotest.Observation{TimestampMs: proto.Int64(int64(i)), Geometry: &geotest.PointGeometry{Point: p}})
	}
	one := &geotest.Point{X: proto.Float64(10), Y: proto.Float64(11)}
	two := &geotest.Point{X: proto.Float64(12), Y: proto.Float64(13)}
	scans := &geotest.Series{Labels: map[string]string{"__name__": "fire_hotspots", "region": "forest_17"}, Observations: []*geotest.Observation{
		{TimestampMs: proto.Int64(0), Attrs: map[string]*geotest.Attribute{"crs": {Value: &geotest.TextValue{Text: "explicit"}}}, Geometry: &geotest.ScanGeometry{Multipoint: &geotest.MultiPoint{Points: []*geotest.Point{one, two, one}}}},
		{TimestampMs: proto.Int64(1), Geometry: &geotest.ScanGeometry{Multipoint: &geotest.MultiPoint{}}},
	}}
	input := &geotest.Request{Series: []*geotest.Series{vehicle, scans}}
	payload, err := geotest.Marshal(input)
	require.NoError(t, err)
	const path = "/api/geo/v1/write"
	const msg = "geoprometheus.write.v2.Request"
	stop := start("500ms")
	// Send the full batch and disconnect as soon as its first WAL group reaches
	// disk. A long group wait keeps later groups outstanding.
	conn, err := net.DialTimeout("tcp", addr, time.Second)
	require.NoError(t, err)
	req, err := http.NewRequest(http.MethodPost, base+path, bytes.NewReader(snappy.Encode(nil, payload)))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/x-protobuf; proto="+msg)
	req.Header.Set("Content-Encoding", "snappy")
	require.NoError(t, req.Write(conn))
	require.Eventually(t, func() bool {
		p, err := os.ReadFile(filepath.Join(data, "wal", "00000000000000000001", "lane-0"))
		return err == nil && bytes.HasPrefix(p, []byte("GW28"))
	}, 5*time.Second, 5*time.Millisecond)
	require.NoError(t, conn.Close())
	stop()
	count := 0
	recovered, err := geo.Open(data, geo.DefaultStoreOptions())
	require.NoError(t, err)
	view := recovered.Snapshot()
	names, err := view.Series(t.Context())
	require.NoError(t, err)
	for _, name := range names {
		rows, err := view.Range(t.Context(), name, math.MinInt64, math.MaxInt64)
		require.NoError(t, err)
		count += len(rows)
	}
	require.NoError(t, recovered.Close())
	require.Positive(t, count)
	require.LessOrEqual(t, count, 12)
	t.Logf("disconnected batch: %d of 12 complete observations recovered before retry", count)

	stop = start("1ms")
	code, ack, message := post(t, path, msg, payload)
	require.Equal(t, 204, code, message)
	require.Equal(t, "12", ack)
	writeConfig("LOCAL")
	resp, err := client.Post(base+"/-/reload", "text/plain", nil)
	require.NoError(t, err)
	resp.Body.Close()
	require.Equal(t, 200, resp.StatusCode)
	// Every retry counts all twelve inputs in its HTTP acknowledgement.
	t.Run("parallel_replay", func(t *testing.T) {
		for i := range 4 {
			t.Run(strconv.Itoa(i), func(t *testing.T) {
				t.Parallel()
				status, header, body := post(t, path, msg, payload)
				require.Equal(t, 204, status, body)
				require.Equal(t, "12", header)
			})
		}
	})
	fresh := geotest.Clone(vehicle.Observations[0])
	fresh.TimestampMs = proto.Int64(10)
	submit := func(o *geotest.Observation) (int, string, string) {
		p, err := geotest.Marshal(&geotest.Request{Series: []*geotest.Series{{Labels: vehicle.Labels, Observations: []*geotest.Observation{o}}}})
		require.NoError(t, err)
		return post(t, path, msg, p)
	}
	code, ack, message = submit(fresh)
	require.Equal(t, 204, code, message)
	require.Equal(t, "1", ack)
	changed := geotest.Clone(fresh)
	changed.GetPoint().X = proto.Float64(99)
	code, ack, _ = submit(changed)
	require.Equal(t, 400, code)
	require.Empty(t, ack)
	code, ack, _ = post(t, "/api/v1/write", msg, payload)
	require.NotEqual(t, "12", ack)
	t.Logf("Geo payload on standard receiver: HTTP %d, Geo acknowledgement %q", code, ack)
	now := time.Now().UnixMilli()
	v1, err := (&prompb.WriteRequest{Timeseries: []prompb.TimeSeries{{Labels: []prompb.Label{{Name: "__name__", Value: "native_v1"}}, Samples: []prompb.Sample{{Value: 1, Timestamp: now}}}}}).Marshal()
	require.NoError(t, err)
	code, _, _ = post(t, path, "prometheus.WriteRequest", v1)
	require.Equal(t, 415, code)
	code, _, message = post(t, "/api/v1/write", "prometheus.WriteRequest", v1)
	require.Equal(t, 204, code, message)
	v2, err := (&writev2.Request{Symbols: []string{"", "__name__", "native_v2"}, Timeseries: []writev2.TimeSeries{{LabelsRefs: []uint32{1, 2}, Samples: []writev2.Sample{{Value: 2, Timestamp: now}}}}}).Marshal()
	require.NoError(t, err)
	code, _, message = post(t, "/api/v1/write", "io.prometheus.write.v2.Request", v2)
	require.Equal(t, 204, code, message)
	for i, metric := range []string{"native_v1", "native_v2"} {
		resp, err := client.Get(base + "/api/v1/query?query=" + metric)
		require.NoError(t, err)
		var result struct {
			Data struct{ Result []struct{ Value []any } }
		}
		err = json.NewDecoder(resp.Body).Decode(&result)
		resp.Body.Close()
		require.NoError(t, err)
		require.Len(t, result.Data.Result, 1, metric)
		require.Equal(t, strconv.Itoa(i+1), result.Data.Result[0].Value[1])
	}
	stop()
	recovered, err = geo.Open(data, geo.DefaultStoreOptions())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, recovered.Close()) })
	view = recovered.Snapshot()
	names, err = view.Series(t.Context())
	require.NoError(t, err)
	require.Len(t, names, 2)
	cfg, _, err := geo.LoadReceiverConfig(geoConfig)
	require.NoError(t, err)
	receiver, err := geo.NewReceiver(recovered, cfg)
	require.NoError(t, err)
	var vehicleID uint64
	for _, series := range input.Series {
		labels, err := json.Marshal(series.Labels)
		require.NoError(t, err)
		rows, err := view.Range(t.Context(), string(labels), math.MinInt64, math.MaxInt64)
		require.NoError(t, err)
		want := series.Observations
		if series == vehicle {
			want = append(want, fresh)
		}
		require.Len(t, rows, len(want))
		id := rows[0].SeriesID
		require.NotZero(t, id)
		if series == vehicle {
			vehicleID = id
		} else {
			require.NotEqual(t, vehicleID, id)
		}

		for i, r := range rows {
			require.Equal(t, id, r.SeriesID)
			// Resending the expected values after recovery exercises the cold
			// duplicate comparison, including repeated and empty members.
			rec, err := geotest.Marshal(&geotest.Request{Series: []*geotest.Series{{Labels: series.Labels, Observations: []*geotest.Observation{want[i]}}}})
			require.NoError(t, err)
			request, err := geotest.HTTPRequest(rec)
			require.NoError(t, err)
			w := httptest.NewRecorder()
			receiver.ServeHTTP(w, request)
			require.NoError(t, writepb.CheckAcknowledgement(w.Result(), 1))
			require.Equal(t, want[i].GetTimestampMs(), r.Time)
			expectedCRS := want[i].Attrs["crs"].GetText()
			if series == vehicle {
				expectedCRS = "OGC:CRS84"
				if i == 10 {
					expectedCRS = "LOCAL"
				}
			}
			require.Equal(t, expectedCRS, r.CRS)
		}
	}
	t.Log("final ledger: 2 series, 11 vehicle positions, 1 ordered three-member scan including a duplicate, 1 empty scan; both native write protocols read back")
}
