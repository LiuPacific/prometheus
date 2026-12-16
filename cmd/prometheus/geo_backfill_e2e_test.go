// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo/geotest"
	"github.com/prometheus/prometheus/geo/writepb"
	"github.com/prometheus/prometheus/util/testutil"
)

func TestGeoConcurrentBackfillHTTP(t *testing.T) {
	at := geoFixtureTime()
	later := at.Add(time.Minute)
	scan := func(when time.Time, points []*geotest.Point) []byte {
		t.Helper()
		raw, err := geotest.Marshal(&geotest.Request{Series: []*geotest.Series{{
			Labels: map[string]string{"__name__": "fire_hotspots", "region": "west", "source": "satellite"},
			Observations: []*geotest.Observation{{
				TimestampMs: proto.Int64(when.UnixMilli()),
				Attrs:       map[string]*geotest.Attribute{"crs": stringAttr("SENSOR")},
				Geometry:    &geotest.ScanGeometry{Multipoint: &geotest.MultiPoint{Points: points}},
			}},
		}}})
		require.NoError(t, err)
		return raw
	}
	// Two copies exceed the default admission fragment size. Repeat the first member at the end.
	points := make([]*geotest.Point, 10_002)
	for i := range len(points) - 1 {
		points[i] = &geotest.Point{X: proto.Float64(float64(i) / 100), Y: proto.Float64(2)}
	}
	points[len(points)-1] = points[0]
	backfill := scan(at, points)
	// Race two different member orders at another missing timestamp.
	contested := at.Add(time.Second)
	swapped := slices.Clone(points)
	swapped[1], swapped[2] = swapped[2], swapped[1]
	first, second := scan(contested, points), scan(contested, swapped)
	other, err := compatGeoBatch(later.UnixMilli())
	require.NoError(t, err)

	for _, tc := range []struct {
		name    string
		flag    string
		writers int
	}{
		{"default", "", 1},
		{"dual", "--storage.geo.wal-writers=2", 2},
		{"memory", "--storage.geo.durability=memory", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			port := testutil.RandomUnprivilegedPort(t)
			addr := fmt.Sprintf("127.0.0.1:%d", port)
			api := geoTestAPI{base: "http://" + addr, client: &http.Client{Timeout: 10 * time.Second}}
			args := []string{
				"--config.file=" + geoIntegrityConfigs(t, dir), "--geo.config.file=" + filepath.Join(dir, "geo.yml"),
				"--web.listen-address=" + addr, "--web.enable-lifecycle", "--web.enable-geo-receiver",
				"--storage.geo.path=" + filepath.Join(dir, "geo"), "--storage.tsdb.path=" + filepath.Join(dir, "tsdb"),
			}
			if tc.flag != "" {
				args = append(args, tc.flag)
			}
			binary := os.Getenv("GEOPROMETHEUS_TEST_BINARY")
			if binary == "" {
				binary = promPath
				args = append([]string{"-test.main"}, args...)
			}
			start := func() func() {
				cmd := commandWithLogging(t, nil, binary, args...)
				require.NoError(t, cmd.Start())
				waitForPrometheusReady(t, port)
				return func() {
					api.request(t, http.MethodPost, "/-/quit", nil, nil, http.StatusOK)
					require.NoError(t, cmd.Wait())
				}
			}
			post := func(inputs ...[]byte) []*http.Response {
				t.Helper()
				responses := make([]*http.Response, len(inputs))
				var group errgroup.Group
				send := make(chan struct{})
				for i, raw := range inputs {
					group.Go(func() error {
						<-send
						resp, err := compatWrite(t.Context(), api, compatGeoPath, compatGeoType, raw)
						responses[i] = resp
						return err
					})
				}
				close(send)
				require.NoError(t, group.Wait())
				return responses
			}
			stop := start()
			require.NoError(t, writepb.CheckAcknowledgement(post(scan(later, nil))[0], 1))
			for _, resp := range post(backfill, backfill, backfill, backfill) {
				require.NoError(t, writepb.CheckAcknowledgement(resp, 1))
			}
			responses := post(first, second, first, second)
			winner, published := 0, points
			if responses[0].StatusCode == http.StatusBadRequest {
				winner, published = 1, swapped
			}
			for i, resp := range responses {
				if i%2 == winner {
					require.NoError(t, writepb.CheckAcknowledgement(resp, 1))
				} else {
					require.Equal(t, http.StatusBadRequest, resp.StatusCode)
					require.Empty(t, resp.Header.Values(writepb.AcknowledgedHeader))
				}
			}
			require.NoError(t, writepb.CheckAcknowledgement(post(other)[0], 2))
			metrics := string(api.request(t, http.MethodGet, "/metrics", nil, nil, http.StatusOK))
			const slot = "prometheus_geo_wal_slot_capacity_bytes{"
			if tc.writers == 0 {
				require.NotContains(t, metrics, slot)
			} else {
				require.Equal(t, 4, strings.Count(metrics, slot))
				for i := range 4 {
					name := fmt.Sprintf("%sslot=\"%d\",writer=\"%d\"} ", slot, i/tc.writers, i%tc.writers)
					_, rest, ok := strings.Cut(metrics, name)
					require.True(t, ok, name)
					value, _, _ := strings.Cut(rest, "\n")
					capacity, err := strconv.ParseFloat(value, 64)
					require.NoError(t, err)
					require.EqualValues(t, 1<<20, capacity)
				}
			}
			require.Contains(t, metrics, `prometheus_geo_write_rejected_requests_total{reason="storage"} 0`+"\n")
			require.Contains(t, metrics, `prometheus_geo_write_rejected_requests_total{reason="conflict"} 2`+"\n")
			require.Contains(t, metrics, `prometheus_geo_write_observations_total{geometry="multipoint",result="duplicate"} 4`+"\n")
			require.Contains(t, metrics, `prometheus_geo_write_observations_total{geometry="multipoint",result="new"} 4`+"\n")

			checkScan := func(when time.Time, want []*geotest.Point) {
				t.Helper()
				const query = `geo_tsdb(fire_hotspots{region="west",source="satellite"})`
				rows := api.geometry(t, query, when).Observations
				require.Len(t, rows, 1)
				require.Equal(t, when.UnixMilli(), rows[0].MS)
				require.Equal(t, "SENSOR", rows[0].CRS)
				require.Equal(t, "SENSOR", rows[0].Attrs["crs"])
				require.Len(t, rows[0].Points, len(want))
				for i, p := range rows[0].Points {
					if p.X != *want[i].X || p.Y != *want[i].Y {
						t.Fatalf("unexpected member at index %d: %+v", i, p)
					}
				}
			}
			check := func() {
				checkScan(at, points)
				checkScan(contested, published)
				checkScan(later, nil)
				api.checkSample(t, `geo_count(geo_tsdb(fire_hotspots{region="forest_17"}))`, later, map[string]string{"region": "forest_17"}, "3")
				rows := api.geometry(t, "geo_tsdb(vehicle_position,1m)", later).Observations
				require.Len(t, rows, 1)
				require.Equal(t, []mapPoint{{X: 121.47, Y: 31.23}}, rows[0].Points)
			}
			check()
			stop()
			stop = start()
			check()
			stop()
			t.Logf("Verified %d members before and after restart. Competing orders returned HTTP %d/%d/%d/%d.",
				len(published), responses[0].StatusCode, responses[1].StatusCode, responses[2].StatusCode, responses[3].StatusCode)
		})
	}
}
