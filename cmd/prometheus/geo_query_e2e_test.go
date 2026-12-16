// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo/geotest"
	"github.com/prometheus/prometheus/prompb"
)

type mapPoint struct {
	X, Y  float64
	Attrs map[string]any
}

type mapObservation struct {
	Labels        map[string]string
	MS            int64 `json:"observation_ms"`
	Geometry, CRS string
	Attrs         map[string]any
	Points        []mapPoint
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

func (a geoTestAPI) geometry(t *testing.T, query string, at time.Time) mapResponse {
	t.Helper()
	var reply struct {
		Status string
		Data   mapResponse
	}
	require.NoError(t, json.Unmarshal(a.mapAt(t, query, at, http.StatusOK), &reply))
	require.Equal(t, "success", reply.Status)
	require.Equal(t, at.UnixMilli(), reply.Data.EvaluationMS)
	return reply.Data
}

func (a geoTestAPI) writeNative(t *testing.T, series ...prompb.TimeSeries) {
	t.Helper()
	raw, err := (&prompb.WriteRequest{Timeseries: series}).Marshal()
	require.NoError(t, err)
	a.writeProto(t, "/api/v1/write", "prometheus.WriteRequest", raw)
}

func (a geoTestAPI) checkSample(t *testing.T, q string, at time.Time, labels map[string]string, want string) {
	t.Helper()
	rows := a.projectInstant(t, q, at)
	require.Len(t, rows, 1, q)
	require.Equal(t, labels, rows[0].Metric, q)
	require.Equal(t, []any{float64(at.UnixMilli()) / 1000, want}, rows[0].Value, q)
}

func newHybridTestAPI(t *testing.T) geoTestAPI {
	t.Helper()
	dir := t.TempDir()
	cfg := filepath.Join(dir, "prometheus.yml")
	require.NoError(t, os.WriteFile(cfg, []byte("{}\n"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "geo.yml"), []byte(`metrics:
  fire_hotspots:
    geometry: multipoint
    max_age: 10m
    default_crs: LOCAL
    observation_attributes: {quality: string}
    point_attributes: {confidence: float64, class: string}
  car_location:
    geometry: point
    max_age: 10m
    default_crs: LOCAL
    observation_attributes: {quality: string}
    point_attributes: {speed: float64, gear: string}
`), 0o600))
	api := openGeoTestAPI(t, cfg, dir)
	api.recordQueries = true
	return api
}

func numericAttr(n float64) *geotest.Attribute {
	return &geotest.Attribute{Value: &geotest.NumberValue{Number: n}}
}

func stringAttr(s string) *geotest.Attribute {
	return &geotest.Attribute{Value: &geotest.TextValue{Text: s}}
}

func carObservation(id string, at time.Time, x, y float64, attrs map[string]*geotest.Attribute) *geotest.Series {
	p := &geotest.Point{X: &x, Y: &y, Attrs: attrs}
	return &geotest.Series{Labels: map[string]string{"__name__": "car_location", "car_id": id}, Observations: []*geotest.Observation{{
		TimestampMs: proto.Int64(at.UnixMilli()), Attrs: map[string]*geotest.Attribute{"quality": stringAttr("good")}, Geometry: &geotest.PointGeometry{Point: p},
	}}}
}

const inRegion = `geo_contain(geo_tsdb(car_location),0,0,1,0,1,1,0,1,0,0)`

func TestGeoQueryHTTP(t *testing.T) {
	// Each group starts with empty stores so stale and absent samples are unambiguous.
	at := geoFixtureTime()
	t.Logf("fixture evaluation time %s", at.Format(time.RFC3339))
	t.Run("dynamic confidence and mixed PromQL", func(t *testing.T) {
		api := newHybridTestAPI(t)
		fireLabels := map[string]string{"__name__": "fire_hotspots", "region": "forest_17", "source": "satellite_a"}
		scan := func(when time.Time, pts ...*geotest.Point) *geotest.Series {
			return &geotest.Series{Labels: fireLabels, Observations: []*geotest.Observation{{
				TimestampMs: proto.Int64(when.UnixMilli()), Attrs: map[string]*geotest.Attribute{"quality": stringAttr("good")},
				Geometry: &geotest.ScanGeometry{Multipoint: &geotest.MultiPoint{Points: pts}},
			}}}
		}
		point := func(x float64, conf *float64, class string) *geotest.Point {
			attrs := map[string]*geotest.Attribute{"class": stringAttr(class)}
			if conf != nil {
				attrs["confidence"] = numericAttr(*conf)
			}
			return &geotest.Point{X: &x, Y: proto.Float64(2), Attrs: attrs}
		}
		api.writeGeo(t, scan(at, point(1, proto.Float64(.96), "hot"), point(3, proto.Float64(.81), "warm")))
		t1, t2 := at.Add(time.Minute), at.Add(2*time.Minute)
		t11 := at.Add(11 * time.Minute)
		api.writeNative(t,
			prompb.TimeSeries{Labels: []prompb.Label{{Name: "__name__", Value: "confidence_threshold"}}, Samples: []prompb.Sample{{Timestamp: t1.UnixMilli(), Value: .90}, {Timestamp: t2.UnixMilli(), Value: .80}, {Timestamp: t11.UnixMilli(), Value: .80}}},
			prompb.TimeSeries{Labels: []prompb.Label{{Name: "__name__", Value: "fire_hotspots"}, {Name: "region", Value: "forest_17"}, {Name: "source", Value: "satellite_a"}}, Samples: []prompb.Sample{{Timestamp: t2.UnixMilli(), Value: 40}}},
			prompb.TimeSeries{Labels: []prompb.Label{{Name: "__name__", Value: "__geo_slot_1"}}, Samples: []prompb.Sample{{Timestamp: t2.UnixMilli(), Value: 40}}},
		)
		const latest = "geo_tsdb(fire_hotspots,10m)"
		const dynamic = `geo_attr_ge(` + latest + `,"confidence",scalar(avg(confidence_threshold)))`
		const count = "geo_count(" + latest + ")"
		const mixed = "sum by(region)(geo_count(" + dynamic + "))"
		t.Run("simultaneous requests at separate times", func(t *testing.T) {
			for i, ts := range []time.Time{t1, t2} {
				t.Run(ts.Format("15-04"), func(t *testing.T) {
					t.Parallel()
					api.checkSample(t, mixed, ts, map[string]string{"region": "forest_17"}, strconv.Itoa(i+1))
				})
			}
		})
		frame := api.geometry(t, dynamic, t1)
		require.Len(t, frame.Observations, 1)
		require.Equal(t, mapObservation{Labels: fireLabels, MS: at.UnixMilli(), Geometry: "MultiPoint", CRS: "LOCAL", Attrs: map[string]any{"quality": "good"}, Points: []mapPoint{{X: 1, Y: 2, Attrs: map[string]any{"confidence": .96, "class": "hot"}}}}, frame.Observations[0])
		want := map[string]string{"region": "forest_17", "source": "satellite_a"}
		api.checkSample(t, "fire_hotspots + on(region,source) "+count, t2, want, "42")
		api.checkSample(t, "count by(__name__)("+count+")", t2, map[string]string{}, "1")
		api.checkSample(t, "sqrt(abs(sum("+count+")^2))", t2, map[string]string{}, "2")
		for _, selector := range []string{`{__name__="__geo_slot_1"}`, `{__name__=~"__geo_slot_.*"}`} {
			api.checkSample(t, "sum("+selector+") + sum("+count+")", t2, map[string]string{}, "42")
		}
		api.checkSample(t, `count({__name__=~"__geo_slot_.*"})`, t2, map[string]string{}, "1")
		api.checkSample(t, "avg(confidence_threshold)", t11, map[string]string{}, "0.8")
		require.JSONEq(t, `{"status":"success","data":{"resultType":"vector","result":[]}}`, string(api.mapAt(t, mixed, t11, http.StatusOK)))
		for _, threshold := range []string{"scalar(avg(absent_threshold))", "+Inf", "-Inf"} {
			q := `geo_attr_ge(` + latest + `,"confidence",` + threshold + `)`
			var reply struct{ ErrorType, Error string }
			require.NoError(t, json.Unmarshal(api.mapAt(t, q, t1, http.StatusBadRequest), &reply))
			require.Equal(t, "bad_data", reply.ErrorType)
			require.Contains(t, reply.Error, "threshold")
		}
		api.writeGeo(t, scan(at.Add(12*time.Minute), point(1, nil, "missing"), point(2, proto.Float64(0), "zero")))
		got := api.geometry(t, `geo_attr_ge(`+latest+`,"confidence",0)`, at.Add(12*time.Minute))
		require.Len(t, got.Observations, 1)
		require.Len(t, got.Observations[0].Points, 1)
		require.Equal(t, "zero", got.Observations[0].Points[0].Attrs["class"])
		api.writeGeo(t, scan(at.Add(13*time.Minute)))
		api.checkSample(t, count, at.Add(13*time.Minute), want, "0")

		for _, q := range []string{"sum(geo_tsdb(car_location))", "avg_over_time(geo_count(geo_tsdb(car_location))[2m:1m])"} {
			api.mapAt(t, q, at, http.StatusBadRequest)
		}
		body, err := json.Marshal(map[string]string{"query": count, "start": at.Format(time.RFC3339), "end": t2.Format(time.RFC3339), "step": "1m"})
		require.NoError(t, err)
		api.request(t, http.MethodPost, "/api/geo/v1/query", http.Header{"Content-Type": {"application/json"}}, body, http.StatusBadRequest)
	})
	t.Run("mean speed", func(t *testing.T) {
		api := newHybridTestAPI(t)
		api.writeGeo(t, carObservation("A", at, .2, .2, map[string]*geotest.Attribute{"speed": numericAttr(30), "gear": stringAttr("")}), carObservation("B", at, .4, .4, map[string]*geotest.Attribute{"speed": numericAttr(0)}), carObservation("C", at, .6, .6, nil), carObservation("D", at, 2, 2, map[string]*geotest.Attribute{"speed": numericAttr(90)}))
		got := api.geometry(t, inRegion, at)
		require.Len(t, got.Observations, 3)
		rows := map[string]mapObservation{}
		for _, o := range got.Observations {
			rows[o.Labels["car_id"]] = o
		}
		require.Equal(t, []string{"A", "B", "C"}, slices.Sorted(maps.Keys(rows)))
		require.Equal(t, "good", rows["A"].Attrs["quality"])
		require.Contains(t, rows["A"].Points[0].Attrs, "gear")
		require.IsType(t, "", rows["A"].Points[0].Attrs["gear"])
		require.Empty(t, rows["A"].Points[0].Attrs["gear"])
		require.NotContains(t, rows["B"].Points[0].Attrs, "gear")
		const project = `geo_point_value(` + inRegion + `,"speed")`
		require.ElementsMatch(t, []geoTestSample{
			{map[string]string{"car_id": "A"}, []any{float64(at.Unix()), "30"}},
			{map[string]string{"car_id": "B"}, []any{float64(at.Unix()), "0"}},
		}, api.projectInstant(t, project, at))
		api.checkSample(t, "avg("+project+")", at, map[string]string{}, "15")
	})
	t.Run("rank and select original observations", func(t *testing.T) {
		api := newHybridTestAPI(t)
		type vehicle struct {
			id, gear string
			speed    *float64
			x, y     float64
			age      time.Duration
		}
		cars := []vehicle{
			{"C", "D", proto.Float64(23), .2, .7, 7 * time.Second},
			{"A", "D", proto.Float64(18), .3, .4, 6 * time.Second},
			{"E", "D", proto.Float64(16), .4, .6, 5 * time.Second},
			{"D", "D", proto.Float64(8), .5, .3, 4 * time.Second},
			{"F", "D", proto.Float64(4), .6, .2, 3 * time.Second},
			{"B", "D", proto.Float64(0), .5, .5, 10 * time.Second},
			{"G", "R", proto.Float64(7), .5, .5, 10 * time.Second},
			{"H", "N", proto.Float64(12), .5, .5, 10 * time.Second},
			{"I", "P", proto.Float64(0), .5, .5, 10 * time.Second},
			{"J", "", proto.Float64(25), .5, .5, 10 * time.Second},
			{"K", "D", nil, .5, .5, 10 * time.Second},
			{"L", "D", proto.Float64(30), 2, 2, 10 * time.Second},
		}
		var series []*geotest.Series
		carsByID := make(map[string]vehicle, len(cars))
		for _, car := range cars {
			carsByID[car.id] = car
			attrs := map[string]*geotest.Attribute{}
			if car.gear != "" {
				attrs["gear"] = stringAttr(car.gear)
			}
			if car.speed != nil {
				attrs["speed"] = numericAttr(*car.speed)
			}
			series = append(series, carObservation(car.id, at.Add(-car.age), car.x, car.y, attrs))
		}
		api.writeGeo(t, series...)
		const eligible = `geo_attr_eq(` + inRegion + `,"gear","D")`
		const speeds = `geo_point_value(` + eligible + `,"speed")`
		const ranked = `topk(5,` + speeds + `)`
		const selected = `geo_select_by(` + eligible + `,` + ranked + `,"car_id")`
		checkCars := func(q string, ids ...string) {
			t.Helper()
			g := api.geometry(t, q, at)
			got := map[string]mapObservation{}
			for _, o := range g.Observations {
				got[o.Labels["car_id"]] = o
			}
			require.Len(t, g.Observations, len(ids))
			for _, id := range ids {
				require.Contains(t, got, id)
				car, obs := carsByID[id], got[id]
				attrs := map[string]any{"gear": "D"}
				if car.speed != nil {
					attrs["speed"] = *car.speed
				}
				require.Equal(t, at.Add(-car.age).UnixMilli(), obs.MS, id)
				require.Equal(t, "Point", obs.Geometry, id)
				require.Equal(t, []mapPoint{{X: car.x, Y: car.y, Attrs: attrs}}, obs.Points, id)
			}
		}
		checkCars(eligible, "A", "B", "C", "D", "E", "F", "K")
		var expectedSpeeds []geoTestSample
		for id, speed := range map[string]string{"A": "18", "B": "0", "C": "23", "D": "8", "E": "16", "F": "4"} {
			expectedSpeeds = append(expectedSpeeds, geoTestSample{Metric: map[string]string{"car_id": id}, Value: []any{float64(at.Unix()), speed}})
		}
		require.ElementsMatch(t, expectedSpeeds, api.projectInstant(t, speeds, at))
		got := api.projectInstant(t, ranked, at)
		require.Len(t, got, 5)
		for i, car := range cars[:5] {
			require.Equal(t, geoTestSample{Metric: map[string]string{"car_id": car.id}, Value: []any{float64(at.Unix()), fmt.Sprint(*car.speed)}}, got[i])
		}
		checkCars(selected, "C", "A", "E", "D", "F")
		checkCars(`geo_attr_ge(`+selected+`,"speed",16)`, "C", "A", "E")
		api.writeGeo(t, carObservation("C", at.Add(-time.Second), 2, 2, map[string]*geotest.Attribute{"gear": stringAttr("N"), "speed": numericAttr(0)}))
		checkCars(selected, "A", "E", "D", "F", "B")
	})
	t.Run("same name in both stores", func(t *testing.T) {
		api := newHybridTestAPI(t)
		api.writeGeo(t, carObservation("A", at.Add(-20*time.Second), .1, .1, nil), carObservation("A", at.Add(-7*time.Second), .3, .4, map[string]*geotest.Attribute{"speed": numericAttr(18), "gear": stringAttr("D")}), carObservation("A", at.Add(2*time.Second), 2, 2, nil))
		api.writeNative(t, prompb.TimeSeries{Labels: []prompb.Label{{Name: "__name__", Value: "car_location"}, {Name: "car_id", Value: "A"}}, Samples: []prompb.Sample{{Timestamp: at.UnixMilli(), Value: 40}}})
		api.checkSample(t, "car_location", at, map[string]string{"__name__": "car_location", "car_id": "A"}, "40")
		got := api.geometry(t, "geo_tsdb(car_location)", at)
		require.Len(t, got.Observations, 1)
		require.Equal(t, at.Add(-7*time.Second).UnixMilli(), got.Observations[0].MS)
		require.Equal(t, []mapPoint{{X: .3, Y: .4, Attrs: map[string]any{"speed": 18.0, "gear": "D"}}}, got.Observations[0].Points)
		api.checkSample(t, `car_location + on(car_id) geo_point_value(geo_tsdb(car_location),"speed")`, at, map[string]string{"car_id": "A"}, "58")
		require.Contains(t, string(api.mapAt(t, "geo_contain(car_location,0,0,1,0,1,1,0,1,0,0)", at, 400)), "geo_tsdb(car_location)")
		api.writeGeo(t, carObservation("boundary", at.Add(-10*time.Minute), .4, .4, nil))
		const boundary = `geo_tsdb(car_location{car_id="boundary"})`
		require.Len(t, api.geometry(t, boundary, at).Observations, 1)
		require.Empty(t, api.geometry(t, boundary, at.Add(time.Millisecond)).Observations)
	})
}
