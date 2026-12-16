// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

//go:build geosqlite && cgo

package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo/geotest"
	"github.com/prometheus/prometheus/prompb"
)

func wildfireFixture(t *testing.T) string {
	t.Helper()
	src := os.Getenv("GEOPROMETHEUS_WILDFIRE_DATA")
	if src == "" {
		t.Skip("set GEOPROMETHEUS_WILDFIRE_DATA to the prepared TIGER/Line fixture directory")
	}
	dir := t.TempDir()
	for _, name := range []string{"geo.yml", "rules.yml", "wildfire.sqlite"} {
		b, err := os.ReadFile(filepath.Join(src, name))
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), b, 0o600))
	}
	return dir
}

func updateReference(t *testing.T, dir, sql string) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "python3", "-c", `import sqlite3,sys
with sqlite3.connect(sys.argv[1]) as db:
 if "GeomFromText" in sys.argv[2]:
  db.enable_load_extension(True)
  db.load_extension("mod_spatialite")
 db.executescript(sys.argv[2])`, filepath.Join(dir, "wildfire.sqlite"), sql)
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", out)
}

func wildfireScan(at time.Time, source, states string, points ...*geotest.Point) *geotest.Series {
	return &geotest.Series{
		Labels: map[string]string{"__name__": "fire_hotspots", "source": source},
		Observations: []*geotest.Observation{{
			TimestampMs: proto.Int64(at.UnixMilli()),
			Attrs:       map[string]*geotest.Attribute{"states": stringAttr(states), "quality": stringAttr("good")},
			Geometry:    &geotest.ScanGeometry{Multipoint: &geotest.MultiPoint{Points: points}},
		}},
	}
}

// Run against the prepared reference database and real one-minute rules.
// The five-minute hold deliberately uses wall time, so this test is opt-in.
func TestGeoStaticMinuteAlerts(t *testing.T) {
	if os.Getenv("GEOPROMETHEUS_MINUTE_ALERTS") != "1" {
		t.Skip("set GEOPROMETHEUS_MINUTE_ALERTS=1 for a live minute-by-minute rule group")
	}
	dir := wildfireFixture(t)
	addr, events := geoNotificationReceiver(t, dir)
	cfg := filepath.Join(dir, "prometheus.yml")
	text := fmt.Sprintf("global:\n  evaluation_interval: 1m\nrule_files: [rules.yml]\nalerting:\n  alertmanagers:\n    - static_configs:\n        - targets: [%q]\n", addr)
	require.NoError(t, os.WriteFile(cfg, []byte(text), 0o600))
	api := openGeoTestAPI(t, cfg, dir)
	points := make([]*geotest.Point, 101)
	for i := range points {
		points[i] = &geotest.Point{X: proto.Float64(-97.5 + float64(i)/10000), Y: proto.Float64(35.5), Attrs: map[string]*geotest.Attribute{"confidence": numericAttr(0.95)}}
	}
	start := time.Now().UTC().Truncate(time.Millisecond)
	api.writeGeo(t, wildfireScan(start, "satellite_a", "*", points...))
	const count = "state:fire_hotspots:count{state_code=\"OK\"}"
	const group = "geo_count_by(geo_tsdb(fire_hotspots, 10m),geo_static(us_states),\"state_code\")"
	api.checkSample(t, "topk(1,"+group+")", start, map[string]string{"state_code": "OK"}, "101")
	status := func() (string, time.Time) {
		var res struct {
			Data struct {
				Groups []struct {
					Rules []struct {
						Name, Health, State, LastError string
						Alerts                         []struct{ ActiveAt time.Time }
					}
				}
			}
		}
		require.NoError(t, json.Unmarshal(api.request(t, http.MethodGet, "/api/v1/rules", nil, nil, 200), &res))
		for _, g := range res.Data.Groups {
			for _, r := range g.Rules {
				require.NotEqual(t, "err", r.Health, r.LastError)
				if r.Name == "RegionFireHotspotsHigh" {
					if len(r.Alerts) > 0 {
						return r.State, r.Alerts[0].ActiveAt
					}
					return r.State, time.Time{}
				}
			}
		}
		return "", time.Time{}
	}
	require.Eventually(t, func() bool { s, _ := status(); return s == "pending" }, 70*time.Second, time.Second)
	_, active := status()
	t.Logf("observation=%v active=%v", start, active)
	next := func(wantResolved bool, limit time.Duration) geoTestAlert {
		timer := time.NewTimer(limit)
		defer timer.Stop()
		for {
			select {
			case event := <-events:
				resolved := event.Status == "resolved" || (event.Status == "" && !event.EndsAt.IsZero() && !event.EndsAt.After(time.Now()))
				if resolved == wantResolved {
					return event
				}
			case <-timer.C:
				t.Fatalf("notification timeout resolved=%t", wantResolved)
			}
		}
	}
	// The ticker is monotonic but evaluation slots use wall time. A VM
	// clock adjustment can repeat one slot. Allow one extra tick for
	// delivery and still require exactly five distinct minutes below.
	fired := next(false, 6*time.Minute+30*time.Second)
	require.Equal(t, "OK", fired.Labels["state_code"])
	require.InDelta(t, (5 * time.Minute).Milliseconds(), fired.StartsAt.Sub(active).Milliseconds(), 1)
	t.Logf("notification=%+v", fired)
	for i := range 6 {
		at := active.Add(time.Duration(i) * time.Minute)
		v := api.instant(t, count, at)
		require.Len(t, v, 1)
		require.Equal(t, "101", v[0].Value[1])
		t.Logf("tick=%d at=%v recorded=%s", i, at, v[0].Value[1])
	}
	// A rejected reload must leave the old data and the firing rule intact.
	updateReference(t, dir, "DELETE FROM state_limits WHERE state_code='OK'")
	api.request(t, http.MethodPost, "/-/reload", nil, nil, 500)
	api.checkSample(t, "static_value(static(state_limits{state_code=\"OK\"}),\"limit\",\"state_code\")", start, map[string]string{"state_code": "OK"}, "1")
	s, _ := status()
	require.Equal(t, "firing", s)
	clearAt := time.Now().UTC().Truncate(time.Millisecond)
	api.writeGeo(t, wildfireScan(clearAt, "satellite_a", "*"))
	api.grouped(t, group, "state_code", clearAt, map[string]string{"OK": "0", "TX": "0", "KS": "0"})
	resolved := next(true, 90*time.Second)
	require.True(t, resolved.StartsAt.Equal(fired.StartsAt))
	require.InDelta(t, time.Minute.Milliseconds(), resolved.EndsAt.Sub(fired.StartsAt).Milliseconds(), 1)
	s, _ = status()
	require.Equal(t, "inactive", s)
	t.Logf("resolved notification=%+v", resolved)
	t.Logf("state counts after resolution %s", api.mapAt(t, group, resolved.EndsAt, 200))
	v := api.instant(t, count, resolved.EndsAt)
	t.Logf("recorded sample at resolution %v", v)
	require.Len(t, v, 1)
	require.Equal(t, "0", v[0].Value[1])
	q := fmt.Sprintf("geo_contain(geo_tsdb(fire_hotspots),geo_static(us_states{state_code=%q}))", resolved.Labels["state_code"])
	got := api.geometry(t, q, resolved.StartsAt)
	require.Len(t, got.Observations, 1)
	require.Equal(t, start.UnixMilli(), got.Observations[0].MS)
	require.Len(t, got.Observations[0].Points, 101)
	t.Logf("resolved=%+v tick=6 recorded=0 historical points=101", resolved)
}

func wildfireAPI(t *testing.T) (geoTestAPI, string) {
	t.Helper()
	dir := wildfireFixture(t)
	config := filepath.Join(dir, "prometheus.yml")
	require.NoError(t, os.WriteFile(config, []byte("{}\n"), 0o600))
	// Expose a logical name shared with a native metric and a GeoStore metric.
	path := filepath.Join(dir, "geo.yml")
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	cfg := strings.Replace(string(raw), "  tables:\n", "  tables:\n    location: {table: devices, key: device_id, fields: {device_id: string, enabled: int64}}\n", 1)
	cfg = strings.Replace(cfg, "  layers:\n", "  layers:\n    location: {table: stations, key: station_id, fields: {station_id: string}, geometry: geom, type: point, crs: \"EPSG:4269\"}\n", 1)
	require.NoError(t, os.WriteFile(path, []byte(cfg), 0o600))
	return openGeoTestAPI(t, config, dir), dir
}

type staticData struct {
	ResultType, Version, Key, CRS string
	Fields                        map[string]string
	Result                        []struct {
		Fields   map[string]any
		Value    *float64
		Geometry struct {
			Type        string
			Coordinates json.RawMessage
		}
	}
}

func (api geoTestAPI) staticAt(t *testing.T, q string, at time.Time) staticData {
	t.Helper()
	var res struct{ Data staticData }
	raw := api.mapAt(t, q, at, 200)
	require.NotContains(t, string(raw), "observation_ms")
	require.NoError(t, json.Unmarshal(raw, &res))
	require.Len(t, res.Data.Version, 64)
	require.NotNil(t, res.Data.Result)
	return res.Data
}

func (api geoTestAPI) grouped(t *testing.T, q, key string, at time.Time, want map[string]string) {
	t.Helper()
	got := map[string]string{}
	for _, v := range api.projectInstant(t, q, at) {
		require.Len(t, v.Metric, 1)
		require.NotContains(t, got, v.Metric[key])
		got[v.Metric[key]] = v.Value[1].(string)
	}
	require.Equal(t, want, got, "%s at %s", q, at)
	t.Logf("at=%s %s -> %v", at, q, got)
}

func TestGeoStaticWildfireHTTP(t *testing.T) {
	api, dir := wildfireAPI(t)
	t0 := geoFixtureTime()
	at := t0.Add(2 * time.Minute)
	const region = `geo_static(us_states{state_code="OK"})`
	ok := api.staticAt(t, region, at)
	require.Equal(t, "features", ok.ResultType)
	require.Equal(t, "EPSG:4269", ok.CRS)
	require.Equal(t, "state_code", ok.Key)
	require.Len(t, ok.Result, 1)
	require.Equal(t, "Oklahoma", ok.Result[0].Fields["name"])
	require.Equal(t, "Polygon", ok.Result[0].Geometry.Type)
	var rings [][][2]float64
	require.NoError(t, json.Unmarshal(ok.Result[0].Geometry.Coordinates, &rings))
	require.Len(t, rings, 1)
	require.Len(t, rings[0], 21192)
	require.Equal(t, rings[0][0], rings[0][21191])
	require.Empty(t, api.staticAt(t, `geo_static(us_states{state_code="ZZ"})`, at).Result)
	require.Contains(t, string(api.mapAt(t, `geo_contain(geo_tsdb(fire_hotspots),geo_static(us_states{state_code="ZZ"}))`, at, 422)), "no areas selected")
	var points []*geotest.Point
	for i, xy := range [][2]float64{{-97.50, 35.50}, {-101.5, 35.2}, {-101.5, 36.7}, {-96, 36.15}, {-97.5, 37.5}} {
		a := map[string]*geotest.Attribute{"id": stringAttr(string(rune('A' + i)))}
		if i < 4 {
			a["confidence"] = numericAttr([]float64{.96, .99, .90, .81}[i])
		}
		points = append(points, &geotest.Point{X: proto.Float64(xy[0]), Y: proto.Float64(xy[1]), Attrs: a})
	}
	api.writeGeo(t, wildfireScan(t0, "satellite_a", "*", points...))
	const read = "geo_tsdb(fire_hotspots)"
	const okQuery = "geo_contain(" + read + "," + region + ")"
	const high = `geo_attr_ge(geo_tsdb(fire_hotspots),"confidence",0.9)`
	match := func(q, want string) {
		t.Helper()
		g := api.geometry(t, q, at)
		require.Len(t, g.Observations, 1)
		row := g.Observations[0]
		require.Equal(t, t0.UnixMilli(), row.MS)
		require.Equal(t, "EPSG:4269", row.CRS)
		require.Equal(t, "satellite_a", row.Labels["source"])
		require.Equal(t, "good", row.Attrs["quality"])
		var got strings.Builder
		for _, p := range row.Points {
			id := p.Attrs["id"].(string)
			got.WriteString(id)
			expected := points[id[0]-'A']
			require.Equal(t, *expected.X, p.X)
			require.Equal(t, *expected.Y, p.Y)
			if id == "E" {
				require.NotContains(t, p.Attrs, "confidence")
			} else {
				require.Equal(t, expected.Attrs["confidence"].GetNumber(), p.Attrs["confidence"])
			}
		}
		require.Equal(t, want, got.String())
		t.Logf("%s -> %s", q, got.String())
	}
	match(okQuery, "ACD")
	match(strings.Replace(okQuery, "OK", "TX", 1), "B")
	match(strings.Replace(okQuery, read, high, 1), "AC")
	match(read, "ABCDE")
	api.checkSample(t, "geo_count("+okQuery+")", at, map[string]string{"source": "satellite_a"}, "3")
	api.checkSample(t, "geo_count("+strings.Replace(okQuery, read, high, 1)+")", at, map[string]string{"source": "satellite_a"}, "2")
	const all = `geo_count_by(geo_tsdb(fire_hotspots),geo_static(us_states),"state_code")`
	raw := map[string]string{"OK": "3", "TX": "1", "KS": "1"}
	api.grouped(t, all, "state_code", at, raw)
	api.checkSample(t, "topk(1,"+all+")", at, map[string]string{"state_code": "OK"}, "3")
	api.grouped(t, all, "state_code", t0.Add(10*time.Minute), raw)
	api.grouped(t, all, "state_code", t0.Add(10*time.Minute+time.Millisecond), map[string]string{})
	api.grouped(t, strings.Replace(all, read, "geo_tsdb(fire_hotspots,1m)", 1), "state_code", at, map[string]string{})
	api.grouped(t, strings.Replace(all, read, `geo_tsdb(fire_hotspots{source="never_seen"})`, 1), "state_code", at, map[string]string{})
	// Two consumers of one selection must keep both its members and its coverage.
	api.grouped(t, all+" + "+strings.Replace(all, read, high, 1), "state_code", at, map[string]string{"OK": "5", "TX": "2", "KS": "1"})
	api.writeNative(t, prompb.TimeSeries{
		Labels:  []prompb.Label{{Name: "__name__", Value: "confidence_threshold"}},
		Samples: []prompb.Sample{{Timestamp: t0.UnixMilli(), Value: .90}, {Timestamp: at.Add(time.Second).UnixMilli(), Value: .95}},
	})
	const filtered = `geo_count_by(geo_attr_ge(geo_tsdb(fire_hotspots, 10m),"confidence",scalar(avg(confidence_threshold))),geo_static(us_states),"state_code")`
	const compare = filtered + ` > on(state_code) static_value(static(state_limits),"limit","state_code")`
	api.grouped(t, filtered, "state_code", at, map[string]string{"OK": "2", "TX": "1", "KS": "0"})
	api.grouped(t, compare, "state_code", at, map[string]string{"OK": "2"})
	api.grouped(t, filtered, "state_code", at.Add(time.Second), map[string]string{"OK": "1", "TX": "1", "KS": "0"})
	api.grouped(t, compare, "state_code", at.Add(time.Second), map[string]string{})
	updateReference(t, dir, `UPDATE state_limits SET "limit"=2 WHERE state_code='OK'`)
	api.grouped(t, compare, "state_code", at, map[string]string{"OK": "2"})
	api.request(t, http.MethodPost, "/-/reload", nil, nil, 200)
	api.grouped(t, compare, "state_code", at, map[string]string{})
	version := api.staticAt(t, region, at).Version
	require.NotEqual(t, ok.Version, version)
	updateReference(t, dir, `DELETE FROM us_states WHERE state_code='OK'`)
	api.request(t, http.MethodPost, "/-/reload", nil, nil, 500)
	require.Equal(t, version, api.staticAt(t, region, at).Version)
	match(okQuery, "ACD")
	api.writeGeo(t, wildfireScan(t0.Add(5*time.Minute), "satellite_a", "OK,TX"))
	api.grouped(t, all, "state_code", t0.Add(5*time.Minute), map[string]string{"OK": "0", "TX": "0"})
	api.writeGeo(t, wildfireScan(t0.Add(6*time.Minute), "satellite_b", "", points[0], points[0]))
	api.grouped(t, all, "state_code", t0.Add(6*time.Minute), map[string]string{"OK": "2", "TX": "0"})
	api.grouped(t, all, "state_code", t0.Add(15*time.Minute+time.Millisecond), map[string]string{"OK": "2"})
	api.writeGeo(t, wildfireScan(t0.Add(7*time.Minute), "satellite_a", "", points[0]))
	api.grouped(t, all, "state_code", t0.Add(7*time.Minute), map[string]string{"OK": "3"})
}

func TestGeoStaticTablesHTTP(t *testing.T) {
	api, dir := wildfireAPI(t)
	at := geoFixtureTime()
	inventory := api.staticAt(t, `static(devices{device_id=~"D1|D2|D4"})`, at)
	require.Equal(t, "table", inventory.ResultType)
	require.Equal(t, "int64", inventory.Fields["enabled"])
	require.NotContains(t, inventory.Fields, "internal")
	require.Len(t, inventory.Result, 3)
	require.IsType(t, "", inventory.Result[0].Fields["note"])
	require.Empty(t, inventory.Result[0].Fields["note"])
	require.Contains(t, inventory.Result[1].Fields, "note")
	require.Nil(t, inventory.Result[1].Fields["note"])
	require.Equal(t, 0., inventory.Result[2].Fields["enabled"])
	require.Len(t, api.staticAt(t, `static(devices{note=""})`, at).Result, 1)
	require.Empty(t, api.staticAt(t, `static(devices{department="x"})`, at).Result)
	for _, q := range []string{
		"geo(location)", "geo_latest(location,1m)", "static(sqlite_master)", "geo_static(devices)", "static(stations)",
		`static(devices{internal="private"})`, `static_value(static(devices),"note","device_id")`,
		`static_info(static(vehicles),"fleet")`, `geo_contain(geo_static(us_states),geo_static(parks))`,
		`geo_count_by(geo_tsdb(location),geo_static(stations),"station_id")`,
	} {
		api.mapAt(t, q, at, http.StatusBadRequest)
	}
	require.Contains(t, string(api.mapAt(t, `static_value(static(devices),"temperature_limit","device_id")`, at, 422)), "NULL")
	// Restore a complete threshold table for the unfiltered join below.
	updateReference(t, dir, "UPDATE devices SET temperature_limit=100 WHERE device_id='D4'")
	api.request(t, http.MethodPost, "/-/reload", nil, nil, 200)
	const nearby = `geo_contain(geo_static(stations),geo_static(us_states{state_code="OK"}))`
	sites := api.staticAt(t, nearby, at)
	require.Len(t, sites.Result, 2)
	require.Equal(t, "S1", sites.Result[0].Fields["station_id"])
	require.Equal(t, "S3", sites.Result[1].Fields["station_id"])
	api.grouped(t, `geo_count_by(geo_static(stations),geo_static(us_states),"state_code")`, "state_code", at, map[string]string{"OK": "2", "TX": "1"})
	native := func(name, key, id string, value float64) prompb.TimeSeries {
		v := prompb.TimeSeries{Labels: []prompb.Label{{Name: "__name__", Value: name}}, Samples: []prompb.Sample{{Timestamp: at.UnixMilli(), Value: value}}}
		if key != "" {
			v.Labels = append(v.Labels, prompb.Label{Name: key, Value: id})
		}
		return v
	}
	api.writeNative(t, native("temperature", "station_id", "S1", 36.5), native("temperature", "station_id", "S2", 34),
		native("device_temperature", "device_id", "D1", 85), native("device_temperature", "device_id", "D2", 85),
		native("location", "", "", 1234))
	for _, source := range []string{"a", "b"} {
		sensor := native("duplicate_temperature", "station_id", "S1", 37)
		sensor.Labels = append(sensor.Labels, prompb.Label{Name: "zone", Value: source})
		api.writeNative(t, sensor)
	}
	require.Contains(t, string(api.mapAt(t, `geo_locate(duplicate_temperature,geo_static(stations),"station_id")`, at, 422)), "multiple samples")
	var cars []*geotest.Series
	for i, x := range []float64{-97.2, -97.5, -97.7, -101.5} {
		cars = append(cars, &geotest.Series{
			Labels:       map[string]string{"__name__": "location", "car_id": fmt.Sprintf("V%d", i+1)},
			Observations: []*geotest.Observation{{TimestampMs: proto.Int64(at.UnixMilli()), Geometry: &geotest.PointGeometry{Point: &geotest.Point{X: proto.Float64(x), Y: proto.Float64(35.5)}}}},
		})
	}
	api.writeGeo(t, cars...)
	api.checkSample(t, "location", at, map[string]string{"__name__": "location"}, "1234")
	require.Len(t, api.geometry(t, "geo_tsdb(location)", at).Observations, 4)
	require.Equal(t, "station_id", api.staticAt(t, "geo_static(location)", at).Key)
	require.Equal(t, "device_id", api.staticAt(t, "static(location)", at).Key)
	const located = `geo_locate(temperature > 35,geo_static(stations),"station_id")`
	for _, q := range []string{located, `geo_contain(` + located + `,geo_static(us_states{state_code="OK"}))`} {
		hot := api.staticAt(t, q, at)
		require.Len(t, hot.Result, 1)
		require.Equal(t, "S1", hot.Result[0].Fields["station_id"])
		require.Equal(t, "[-97.5,35.5]", string(hot.Result[0].Geometry.Coordinates))
		require.NotNil(t, hot.Result[0].Value)
		require.Equal(t, 36.5, *hot.Result[0].Value)
	}
	api.checkSample(t, `geo_point_value(`+located+`,"value")`, at, map[string]string{"station_id": "S1"}, "36.5")
	api.checkSample(t, `device_temperature > on(device_id) static_value(static(devices),"temperature_limit","device_id")`, at, map[string]string{"device_id": "D1"}, "85")
	api.checkSample(t, `device_temperature > on(device_id) static_value(static(devices{enabled="1"}),"temperature_limit","device_id")`, at, map[string]string{"device_id": "D1"}, "85")
	api.writeNative(t, prompb.TimeSeries{Labels: native("device_temperature", "device_id", "D2", 0).Labels, Samples: []prompb.Sample{{Timestamp: at.Add(time.Second).UnixMilli(), Value: 0}}})
	api.checkSample(t, `static_info(static(devices{enabled="1"}),"device_id") unless on(device_id) device_temperature`, at.Add(time.Second), map[string]string{"device_id": "D3"}, "1")
	for _, q := range []string{
		`geo_locate(vector(0),geo_static(stations),"station_id")`,
		`geo_locate(temperature,geo_static(stations{station_id="S1"}),"station_id")`,
		`geo_locate(label_replace(temperature,"station_id","S1","station_id",".*"),geo_static(stations),"station_id")`,
		`geo_locate(vector(0/0),geo_static(stations),"station_id")`,
	} {
		api.mapAt(t, q, at, http.StatusUnprocessableEntity)
	}
	const fleet = `sum by(fleet)(geo_count(geo_contain(geo_tsdb(location),geo_static(parks))) * on(car_id) group_left(fleet) static_info(static(vehicles),"car_id","fleet"))`
	api.grouped(t, fleet, "fleet", at, map[string]string{"甲": "2", "乙": "1"})
	updateReference(t, dir, `UPDATE vehicles SET fleet='乙' WHERE car_id='V2'`)
	api.request(t, http.MethodPost, "/-/reload", nil, nil, 200)
	api.grouped(t, fleet, "fleet", at, map[string]string{"甲": "1", "乙": "2"})
	// No live SQL connection is needed once the new snapshot has been published.
	require.NoError(t, os.Rename(filepath.Join(dir, "wildfire.sqlite"), filepath.Join(dir, "moved.sqlite")))
	api.request(t, http.MethodPost, "/-/reload", nil, nil, 500)
	api.grouped(t, fleet, "fleet", at, map[string]string{"甲": "1", "乙": "2"})
}

func TestGeoStaticAreasHTTP(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "prometheus.yml")
	require.NoError(t, os.WriteFile(path, []byte("{}\n"), 0o600))
	const cfg = `static:
  file: wildfire.sqlite
  layers:
    zones:
      key: id
      type: area
      geometry: geom
      crs: "OGC:CRS84"
      fields: {id: string, region: string}
      coverage: {fire_hotspots: states}
    lines:
      key: id
      type: line
      geometry: geom
      crs: "OGC:CRS84"
      fields: {id: string}
metrics:
  fire_hotspots:
    geometry: multipoint
    default_crs: "OGC:CRS84"
    identity_labels: [source]
    observation_attributes: {quality: string, states: string}
    max_age: 10m
  wrong_crs:
    geometry: point
    default_crs: "EPSG:4269"
    max_age: 10m
`
	require.NoError(t, os.WriteFile(filepath.Join(dir, "geo.yml"), []byte(cfg), 0o600))
	updateReference(t, dir, `CREATE TABLE zones(id,region,geom);
 INSERT INTO zones VALUES
  ('a','west',GeomFromText('MULTIPOLYGON(((0 0,8 0,8 8,0 8,0 0),(1 1,1 2,2 2,2 1,1 1)),((10 0,12 0,12 1,10 1,10 0)))',4326)),
  ('b','east',GeomFromText('POLYGON((8 0,9 0,9 4,8 4,8 0))',4326)),
  ('a2','west',GeomFromText('POLYGON((3 3,5 3,5 5,3 5,3 3))',4326)),
  ('c','overlap',GeomFromText('POLYGON((3 3,6 3,6 6,3 6,3 3))',4326));
 CREATE TABLE lines(id,geom);
 INSERT INTO lines VALUES ('road',GeomFromText('MULTILINESTRING((1 1,2 2),(3 3,4 4))',4326));`)
	at := geoFixtureTime()
	const count = `geo_count_by(geo_tsdb(fire_hotspots),geo_static(zones),"region")`
	const filter = `geo_contain(geo_tsdb(fire_hotspots),geo_static(zones))`
	for _, phase := range []string{"initial", "reopened"} {
		t.Run(phase, func(t *testing.T) {
			api := openGeoTestAPI(t, path, dir)
			if phase == "initial" {
				var points []*geotest.Point
				for _, xy := range [][2]float64{{0, 0}, {0, 1}, {1.5, 1.5}, {2, 1.5}, {9.5, .5}, {11, .5}, {8, 2}, {4, 4}, {4, 4}} {
					points = append(points, &geotest.Point{X: proto.Float64(xy[0]), Y: proto.Float64(xy[1])})
				}
				api.writeGeo(t, wildfireScan(at, "a", "*", points...), wildfireScan(at.Add(time.Minute), "a", "a,b"), wildfireScan(at.Add(2*time.Minute), "a", "a,b,a2"))
			}
			multi := api.staticAt(t, `geo_static(zones{id="a"})`, at).Result[0].Geometry
			require.Equal(t, "MultiPolygon", multi.Type)
			var coords [][][][2]float64
			require.NoError(t, json.Unmarshal(multi.Coordinates, &coords))
			require.Len(t, coords, 2)
			require.Len(t, coords[0], 2)
			require.Len(t, coords[1], 1)
			require.Equal(t, "MultiLineString", api.staticAt(t, "geo_static(lines)", at).Result[0].Geometry.Type)
			api.grouped(t, count, "region", at, map[string]string{"west": "7", "east": "1", "overlap": "2"})
			api.grouped(t, count, "region", at.Add(time.Minute), map[string]string{"east": "0"})
			api.grouped(t, count, "region", at.Add(2*time.Minute), map[string]string{"east": "0", "west": "0"})
			got := api.geometry(t, filter, at)
			require.Len(t, got.Observations, 1)
			var xy [][2]float64
			for _, p := range got.Observations[0].Points {
				xy = append(xy, [2]float64{p.X, p.Y})
			}
			require.Equal(t, [][2]float64{{0, 0}, {0, 1}, {2, 1.5}, {11, .5}, {8, 2}, {4, 4}, {4, 4}}, xy)
			for _, q := range []string{count, filter} {
				raw := api.mapAt(t, strings.Replace(q, "fire_hotspots", "wrong_crs", 1), at, 400)
				require.Contains(t, string(raw), "CRS")
			}
		})
	}
}

func TestGeoStaticRuleChecksHTTP(t *testing.T) {
	tool := os.Getenv("GEOPROMETHEUS_PROMTOOL_BINARY")
	if tool == "" {
		t.Skip("set GEOPROMETHEUS_PROMTOOL_BINARY to test the server and CLI together")
	}
	dir := wildfireFixture(t)
	cfg := filepath.Join(dir, "prometheus.yml")
	rules := filepath.Join(dir, "rules.yml")
	require.NoError(t, os.WriteFile(cfg, []byte("rule_files: [rules.yml]\n"), 0o600))
	check := func(valid bool) {
		t.Helper()
		out, err := exec.CommandContext(t.Context(), tool, "--enable-feature=geo", "--geo.config.file="+filepath.Join(dir, "geo.yml"), "check", "config", cfg).CombinedOutput()
		if valid {
			require.NoError(t, err, "%s", out)
		} else {
			require.Error(t, err)
			require.Contains(t, string(out), "a spatial rule must return")
		}
	}
	check(true)
	api := openGeoTestAPI(t, cfg, dir)
	for _, expression := range []string{"static(devices)", "geo_static(us_states)", "geo_contain(geo_tsdb(fire_hotspots),geo_static(us_states))"} {
		rule := fmt.Sprintf("groups:\n- name: invalid\n  rules:\n  - record: incorrect\n    expr: %s\n", expression)
		require.NoError(t, os.WriteFile(rules, []byte(rule), 0o600))
		check(false)
		api.request(t, http.MethodPost, "/-/reload", nil, nil, 500)
		require.Contains(t, string(api.request(t, http.MethodGet, "/api/v1/rules", nil, nil, 200)), "RegionFireHotspotsHigh")
	}
}

// A missing required input must not resolve a firing alert on its next
// evaluation. Exercise the real rule evaluator with all four sources in use.
func TestGeoStaticJointAlertHTTP(t *testing.T) {
	dir := wildfireFixture(t)
	cfg := filepath.Join(dir, "prometheus.yml")
	require.NoError(t, os.WriteFile(cfg, []byte("rule_files: [rules.yml]\n"), 0o600))
	const rules = `groups:
- name: joint
  interval: 1s
  rules:
  - alert: StateLimitExceeded
    expr: |
      geo_count_by(
        geo_attr_ge(geo_tsdb(fire_hotspots), "confidence", scalar(avg(confidence_threshold))),
        geo_static(us_states), "state_code"
      ) > on(state_code) static_value(static(state_limits), "limit", "state_code")
`
	require.NoError(t, os.WriteFile(filepath.Join(dir, "rules.yml"), []byte(rules), 0o600))
	api := openGeoTestAPI(t, cfg, dir)
	now := time.Now().UTC().Truncate(time.Millisecond)
	api.writeNative(t, prompb.TimeSeries{
		Labels:  []prompb.Label{{Name: "__name__", Value: "confidence_threshold"}},
		Samples: []prompb.Sample{{Timestamp: now.UnixMilli(), Value: .90}},
	})
	var points []*geotest.Point
	for i, confidence := range []float64{.96, .90, .81} {
		points = append(points, &geotest.Point{
			X: proto.Float64(-97.5 + float64(i)/100), Y: proto.Float64(35.5),
			Attrs: map[string]*geotest.Attribute{"confidence": numericAttr(confidence)},
		})
	}
	api.writeGeo(t, wildfireScan(now, "satellite_a", "*", points...))

	type status struct {
		Health, State, LastError string
		LastEvaluation           time.Time
		Alerts                   []struct {
			ActiveAt time.Time
			Labels   map[string]string
			Value    string
		}
	}
	wait := func(want string) time.Time {
		t.Helper()
		after := time.Now()
		var rule status
		require.Eventually(t, func() bool {
			var res struct {
				Data struct{ Groups []struct{ Rules []status } }
			}
			raw := api.request(t, http.MethodGet, "/api/v1/rules", nil, nil, 200)
			require.NoError(t, json.Unmarshal(raw, &res))
			if len(res.Data.Groups) != 1 || len(res.Data.Groups[0].Rules) != 1 {
				return false
			}
			rule = res.Data.Groups[0].Rules[0]
			return rule.LastEvaluation.After(after) && rule.State == want
		}, 10*time.Second, 100*time.Millisecond)
		require.Equal(t, "ok", rule.Health, rule.LastError)
		t.Logf("evaluated=%s state=%s alerts=%v", rule.LastEvaluation, rule.State, rule.Alerts)
		if want == "inactive" {
			require.Empty(t, rule.Alerts)
			return time.Time{}
		}
		require.Len(t, rule.Alerts, 1)
		require.Equal(t, "OK", rule.Alerts[0].Labels["state_code"])
		require.Equal(t, "2e+00", rule.Alerts[0].Value)
		return rule.Alerts[0].ActiveAt
	}
	active := wait("firing")
	require.False(t, active.IsZero())
	db := filepath.Join(dir, "wildfire.sqlite")
	original, err := os.ReadFile(db)
	require.NoError(t, err)
	for _, table := range []string{"state_limits", "us_states"} {
		updateReference(t, dir, "DELETE FROM "+table+" WHERE state_code='OK'")
		api.request(t, http.MethodPost, "/-/reload", nil, nil, 500)
		require.Equal(t, active, wait("firing"))
		require.NoError(t, os.WriteFile(db, original, 0o600))
	}
	updateReference(t, dir, `UPDATE state_limits SET "limit"=2 WHERE state_code='OK'`)
	api.request(t, http.MethodPost, "/-/reload", nil, nil, 200)
	wait("inactive")
}
