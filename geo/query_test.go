// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/prometheus/common/model"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo/geotest"
	"github.com/prometheus/prometheus/model/labels"
)

func metricMatchers(metric string) []*labels.Matcher {
	return []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, metric)}
}

func attributeNumber(v float64) *geotest.Attribute {
	return &geotest.Attribute{Value: &geotest.NumberValue{Number: v}}
}

func attributeText(v string) *geotest.Attribute {
	return &geotest.Attribute{Value: &geotest.TextValue{Text: v}}
}

func TestPointGeometryPlan(t *testing.T) {
	for _, mode := range []string{"wal", "block"} {
		t.Run(mode, func(t *testing.T) {
			d := t.TempDir()
			s, err := Open(d, DefaultStoreOptions())
			require.NoError(t, err)
			age := model.Duration(10 * time.Minute)
			schema := MetricSchema{Geometry: "point", DefaultCRS: "local", MaxAge: &age, PointAttributes: map[string]string{"speed": "float64", "gear": "string"}, ObservationAttributes: map[string]string{"quality": "string"}}
			write := func(id string, ms int64, x, y float64, gear string, speed *float64) {
				attrs := map[string]*geotest.Attribute{"gear": attributeText(gear)}
				if speed != nil {
					attrs["speed"] = attributeNumber(*speed)
				}
				o := &geotest.Observation{TimestampMs: &ms, Attrs: map[string]*geotest.Attribute{"quality": attributeText("")}, Geometry: &geotest.PointGeometry{Point: &geotest.Point{X: &x, Y: &y, Attrs: attrs}}}
				r, err := observationRecord(`{"__name__":"car","car_id":"`+id+`"}`, schema, o)
				require.NoError(t, err)
				require.NoError(t, s.Write(t.Context(), []Record{r}))
			}
			write("A", 3, 0, 0, "D", proto.Float64(30))
			write("B", 4, 1, 0, "D", proto.Float64(0))
			write("C", 5, 0.2, 0.2, "D", nil)
			write("D", 6, 0.3, 0.8, "N", proto.Float64(90))
			write("E", 7, 1.75, 1.5, "D", proto.Float64(90))
			write("A", 101, 20, 20, "R", proto.Float64(0))
			if mode == "block" {
				require.NoError(t, s.Close())
				s, err = Open(d, DefaultStoreOptions())
				require.NoError(t, err)
			}
			t.Cleanup(func() { require.NoError(t, s.Close()) })
			q := NewQuery(s.Snapshot(), map[string]MetricSchema{"car": schema}, DefaultQueryLimits())
			g, err := q.ReadFiltered(t.Context(), metricMatchers("car"), 100, nil, nil)
			require.NoError(t, err)
			require.Len(t, g.Observations, 5)
			// E lies inside the envelope but outside this concave polygon.
			ring := []float64{0, 0, 2, 0, 2, 1, 1, 1, 1, 2, 0, 2, 0, 0}
			inside, err := q.Filter(t.Context(), g, []Predicate{{Op: "geo_contain", Coordinates: ring}})
			require.NoError(t, err)
			require.Len(t, inside.Observations, 4)
			drive, err := q.Filter(t.Context(), inside, []Predicate{{Op: "geo_attr_eq", Field: "gear", Text: "D"}})
			require.NoError(t, err)
			require.Len(t, drive.Observations, 3)
			frozen, err := q.PointValues(t.Context(), drive, "speed", 2)
			require.NoError(t, err)
			require.Len(t, frozen, 2)
			require.True(t, labels.Equal(labels.FromStrings("car_id", "A"), frozen[0].Labels))
			require.Equal(t, 30., frozen[0].Value)
			require.True(t, labels.Equal(labels.FromStrings("car_id", "B"), frozen[1].Labels))
			require.Zero(t, frozen[1].Value)
			q.ReleaseSamples(frozen)
			_, err = q.PointValues(t.Context(), drive, "speed", 1)
			require.ErrorIs(t, err, ErrQueryLimit)
			write("A", 99, 4, 4, "N", proto.Float64(0))
			chosen, err := q.SelectBy(t.Context(), drive, []labels.Labels{labels.FromStrings("car_id", "A")}, []string{"car_id"})
			require.NoError(t, err)
			require.Len(t, chosen.Observations, 1)
			require.Equal(t, int64(3), chosen.Observations[0].Time)
			payload, err := json.Marshal(chosen)
			require.NoError(t, err)
			require.Contains(t, string(payload), `"quality":""`)
			require.Contains(t, string(payload), `"speed":30`)
			_, err = q.SelectBy(t.Context(), drive, []labels.Labels{labels.EmptyLabels()}, []string{"car_id"})
			require.ErrorIs(t, err, ErrQuery)
			fresh := NewQuery(s.Snapshot(), map[string]MetricSchema{"car": schema}, DefaultQueryLimits())
			newRows, err := fresh.ReadFiltered(t.Context(), metricMatchers("car"), 100, nil, nil)
			require.NoError(t, err)
			require.Equal(t, int64(99), newRows.Observations[0].Time)
			newRows.Release()
			g.Release()
			inside.Release()
			drive.Release()
			chosen.Release()
			require.Equal(t, DefaultQueryLimits().MaxBytes, q.memoryLeft)
			_, err = q.Bind(metricMatchers("unknown"), nil)
			require.ErrorIs(t, err, ErrInvalidArgument)
			_, err = q.ReadFiltered(t.Context(), metricMatchers("unknown"), 100, nil, nil)
			require.ErrorIs(t, err, ErrInvalidArgument)
		})
	}
}

func TestFreshnessSchemaAndScan(t *testing.T) {
	age := model.Duration(time.Minute)
	schema := MetricSchema{Geometry: "multipoint", MaxAge: &age, PointAttributes: map[string]string{"confidence": "float64"}}
	at := int64(100)
	r, err := observationRecord(`{"__name__":"scan"}`, schema, &geotest.Observation{TimestampMs: &at, Geometry: &geotest.ScanGeometry{Multipoint: &geotest.MultiPoint{}}})
	require.NoError(t, err)
	s, err := Open(t.TempDir(), DefaultStoreOptions())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	require.NoError(t, s.Write(t.Context(), []Record{r}))
	q := NewQuery(s.Snapshot(), map[string]MetricSchema{"scan": schema}, DefaultQueryLimits())
	for _, tc := range []struct {
		t int64
		n int
	}{{99, 0}, {100, 1}, {60100, 1}, {60101, 0}} {
		g, err := q.ReadFiltered(t.Context(), metricMatchers("scan"), tc.t, nil, nil)
		require.NoError(t, err)
		require.Len(t, g.Observations, tc.n)
		v, err := q.CountValues(t.Context(), g, tc.n)
		require.NoError(t, err)
		if tc.n == 1 {
			require.Len(t, v, 1)
			require.Zero(t, v[0].Value)
		} else {
			require.Empty(t, v)
		}
		q.ReleaseSamples(v)
		_, err = q.PointValues(t.Context(), g, "confidence", 4)
		require.ErrorIs(t, err, ErrInvalidArgument)
		_, err = q.Filter(t.Context(), g, []Predicate{{Op: "geo_attr_ge", Field: "confidence", Number: math.NaN()}})
		require.ErrorIs(t, err, ErrInvalidArgument)
		g.Release()
	}
	wrong := MetricSchema{Geometry: "point", MaxAge: &age}
	reload := NewQuery(s.Snapshot(), map[string]MetricSchema{"scan": wrong}, DefaultQueryLimits())
	_, err = reload.ReadFiltered(t.Context(), metricMatchers("scan"), 100, nil, nil)
	require.ErrorIs(t, err, ErrQuery)
	undeclared := NewQuery(s.Snapshot(), nil, DefaultQueryLimits())
	wide, err := undeclared.ReadFiltered(t.Context(), []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, labels.MetricName, "s.*")}, 100, nil, nil)
	require.NoError(t, err)
	require.Empty(t, wide.Observations)
	wide.Release()
	noDefault := NewQuery(s.Snapshot(), map[string]MetricSchema{"scan": {Geometry: "multipoint"}}, DefaultQueryLimits())
	_, err = noDefault.ReadFiltered(t.Context(), metricMatchers("scan"), at, nil, nil)
	require.ErrorIs(t, err, ErrInvalidArgument)
	zero := int64(0)
	exact, err := noDefault.ReadFiltered(t.Context(), metricMatchers("scan"), at, &zero, nil)
	require.NoError(t, err)
	require.Len(t, exact.Observations, 1)
	exact.Release()
	require.Equal(t, DefaultQueryLimits().MaxBytes, q.memoryLeft)
}

func TestPolygonAndQueryBudgets(t *testing.T) {
	q := NewQuery(View{}, nil, DefaultQueryLimits())
	g := q.geometry(nil, nil)
	for _, coords := range [][]float64{{0, 0, 1, 1}, {0, 0, 1, 0, 2, 0, 0, 0}, {0, 0, 2, 2, 0, 2, 2, 0, 0, 0}, {0, 0, 1, 0, 1, 1, 2, 2}, {0, 0, 1, 0, 1, 1, math.Inf(1), 0}} {
		_, err := q.Filter(t.Context(), g, []Predicate{{Op: "geo_contain", Coordinates: coords}})
		require.ErrorIs(t, err, ErrInvalidArgument)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := q.Filter(ctx, g, []Predicate{{Op: "geo_contain", Coordinates: []float64{0, 0, 1, 0, 1, 1, 0, 0}}})
	require.ErrorIs(t, err, context.Canceled)
	small := DefaultQueryLimits()
	small.MaxMembers = 2
	q = NewQuery(View{}, nil, small)
	_, err = q.Filter(t.Context(), q.geometry(nil, nil), []Predicate{{Op: "geo_contain", Coordinates: []float64{0, 0, 1, 0, 1, 1, 0, 0}}})
	require.ErrorIs(t, err, ErrQueryLimit)
	require.Equal(t, small.MaxBytes, q.memoryLeft)
	require.ErrorIs(t, q.ReserveBytes(small.MaxBytes+1), ErrQueryLimit)
}

func TestNumericAttributePresenceAndScope(t *testing.T) {
	schema := MetricSchema{Geometry: "point", DefaultCRS: "local", PointAttributes: map[string]string{"v": "float64", "name": "string"}, ObservationAttributes: map[string]string{"v": "string"}}
	staleBits := math.Float64frombits(0x7ff0000000000002)
	var rows []Record
	for _, tc := range []struct {
		id   string
		v    *float64
		name *string
	}{
		{"A", nil, nil}, {"B", proto.Float64(0), proto.String("")}, {"C", &staleBits, proto.String("NaN")}, {"D", proto.Float64(math.Inf(1)), nil},
	} {
		attrs := map[string]*geotest.Attribute{}
		if tc.v != nil {
			attrs["v"] = attributeNumber(*tc.v)
		}
		if tc.name != nil {
			attrs["name"] = attributeText(*tc.name)
		}
		raw := &geotest.Observation{TimestampMs: proto.Int64(10), Attrs: map[string]*geotest.Attribute{"v": attributeText("sensor")}, Geometry: &geotest.PointGeometry{Point: &geotest.Point{X: proto.Float64(0), Y: proto.Float64(0), Attrs: attrs}}}
		r, err := observationRecord(`{"__name__":"p","car_id":"`+tc.id+`"}`, schema, raw)
		require.NoError(t, err)
		rows = append(rows, r)
	}
	s, err := Open(t.TempDir(), DefaultStoreOptions())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	require.NoError(t, s.Write(t.Context(), rows))
	q := NewQuery(s.Snapshot(), map[string]MetricSchema{"p": schema}, DefaultQueryLimits())
	exact := int64(0)
	all, err := q.ReadFiltered(t.Context(), metricMatchers("p"), 10, &exact, nil)
	require.NoError(t, err)
	qvalues, err := q.PointValues(t.Context(), all, "v", 3)
	require.NoError(t, err)
	require.Len(t, qvalues, 3)
	require.Zero(t, qvalues[0].Value)
	require.True(t, math.IsNaN(qvalues[1].Value))
	require.NotEqual(t, math.Float64bits(staleBits), math.Float64bits(qvalues[1].Value))
	require.True(t, math.IsInf(qvalues[2].Value, 1))
	// The iterator projection returns the same ordered values as projecting
	// retained geometry, including explicit zero and a normalized NaN.
	stage, err := q.PrepareSelection(t.Context(), metricMatchers("p"), 10, &exact, nil)
	require.NoError(t, err)
	projected, err := stage.Projected(proto.String("v"), 3)
	require.NoError(t, err)
	require.Len(t, projected, len(qvalues))
	for i := range qvalues {
		require.True(t, labels.Equal(qvalues[i].Labels, projected[i].Labels))
		require.Equal(t, math.Float64bits(qvalues[i].Value), math.Float64bits(projected[i].Value))
	}
	q.ReleaseSamples(projected)
	stage.Close()
	stage.Close()
	_, err = stage.Geometry()
	require.ErrorIs(t, err, ErrQuery)

	before := q.memoryLeft
	_, err = q.ReadProjected(t.Context(), metricMatchers("p"), 10, &exact, nil, proto.String("v"), 1)
	require.ErrorIs(t, err, ErrQueryLimit)
	require.Equal(t, before, q.memoryLeft)
	// No rows exist at t=0, but the declared string field still fails validation.
	_, err = q.ReadProjected(t.Context(), metricMatchers("p"), 0, &exact, nil, proto.String("name"), 3)
	require.ErrorIs(t, err, ErrInvalidArgument)
	require.Equal(t, before, q.memoryLeft)
	q.ReleaseSamples(qvalues)
	jsonValue, err := json.Marshal(all)
	require.NoError(t, err)
	require.Contains(t, string(jsonValue), `"v":{"number":"NaN"}`)
	matched, err := q.Filter(t.Context(), all, []Predicate{{Op: "geo_attr_ge", Field: "v", Number: 0}})
	require.NoError(t, err)
	require.Len(t, matched.Observations, 2)
	v, err := q.CountValues(t.Context(), matched, 4)
	require.NoError(t, err)
	require.Len(t, v, 4)
	q.ReleaseSamples(v)
	emptyName, err := q.Filter(t.Context(), all, []Predicate{{Op: "geo_attr_eq", Field: "name", Text: ""}})
	require.NoError(t, err)
	require.Len(t, emptyName.Observations, 1)
	require.Equal(t, "B", emptyName.Observations[0].Labels.Get("car_id"))
	absent, err := q.Filter(t.Context(), all, []Predicate{{Op: "geo_attr_eq", Field: "name", Text: "unreported"}})
	require.NoError(t, err)
	v, err = q.PointValues(t.Context(), absent, "v", 0)
	require.NoError(t, err)
	require.Empty(t, v)
	q.ReleaseSamples(v)
	_, err = q.CountValues(t.Context(), matched, 0)
	require.ErrorIs(t, err, ErrQueryLimit)
	_, err = q.PointValues(t.Context(), all, "name", 5)
	require.ErrorIs(t, err, ErrInvalidArgument)
	for _, g := range []*GeometryResult{all, matched, emptyName, absent} {
		g.Release()
	}
	require.Equal(t, DefaultQueryLimits().MaxBytes, q.memoryLeft)
}

func TestQuerySchemaReloadRevokesPersistedMetrics(t *testing.T) {
	s, err := Open(t.TempDir(), DefaultStoreOptions())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	config := filepath.Join(t.TempDir(), "geo.yml")
	load := func(configText string) ReceiverOptions {
		require.NoError(t, os.WriteFile(config, []byte(configText), 0o600))
		opts, _, err := LoadReceiverConfig(config)
		require.NoError(t, err)
		return opts
	}
	opts := load("metrics:\n  car: {geometry: point, max_age: 10m, point_attributes: {speed: float64}}\n  retired: {geometry: point, max_age: 10m}\n")
	receiver, err := NewReceiver(s, opts)
	require.NoError(t, err)
	for _, name := range []string{"car", "retired"} {
		p := &geotest.Point{X: proto.Float64(2), Y: proto.Float64(3)}
		if name == "car" {
			p.Attrs = map[string]*geotest.Attribute{"speed": attributeNumber(30)}
		}
		obs := &geotest.Observation{TimestampMs: proto.Int64(10), Geometry: &geotest.PointGeometry{Point: p}}
		r, err := observationRecord(`{"__name__":"`+name+`","id":"A"}`, opts.Metrics[name], obs)
		require.NoError(t, err)
		require.NoError(t, s.Write(t.Context(), []Record{r}))
	}
	query := func() *Query { return NewQuery(s.Snapshot(), receiver.QuerySchemas(), DefaultQueryLimits()) }
	old := query()
	*opts.Metrics["car"].MaxAge = 0
	opts = load("metrics:\n  car: {geometry: point, max_age: 0s, point_attributes: {speed: float64}}\n")
	require.NoError(t, receiver.ApplyOptions(opts))
	wide := []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, labels.MetricName, ".+")}
	oldRows, err := old.ReadFiltered(t.Context(), wide, 11, nil, nil)
	require.NoError(t, err)
	require.Len(t, oldRows.Observations, 2)
	oldRows.Release()
	fresh := query()
	surviving, err := fresh.ReadFiltered(t.Context(), wide, 10, nil, nil)
	require.NoError(t, err)
	require.Len(t, surviving.Observations, 1)
	require.Equal(t, "car", surviving.Observations[0].Labels.Get(labels.MetricName))
	surviving.Release()
	expired, err := fresh.ReadFiltered(t.Context(), wide, 11, nil, nil)
	require.NoError(t, err)
	require.Empty(t, expired.Observations)
	expired.Release()
	_, err = fresh.ReadFiltered(t.Context(), metricMatchers("retired"), 10, nil, nil)
	require.ErrorIs(t, err, ErrInvalidArgument)
	for _, conf := range []string{
		"metrics: {car: {geometry: point, max_age: 1m, point_attributes: {speed: string}}}",
		"metrics: {car: {geometry: multipoint, max_age: 1m, point_attributes: {speed: float64}}}",
	} {
		require.NoError(t, receiver.ApplyOptions(load(conf)))
		changed := query()
		rows, err := changed.ReadFiltered(t.Context(), wide, 10, nil, nil)
		require.Nil(t, rows)
		require.ErrorIs(t, err, ErrQuery)
		require.ErrorContains(t, err, "car")
		require.Equal(t, DefaultQueryLimits().MaxBytes, changed.memoryLeft)
	}
	// Queries opened before the two incompatible reloads still own their previous declaration.
	stable, err := fresh.ReadFiltered(t.Context(), wide, 10, nil, nil)
	require.NoError(t, err)
	require.Len(t, stable.Observations, 1)
	stable.Release()
}

func TestLatestScanWorkAndSharedGeometryLifetime(t *testing.T) {
	s, err := Open(t.TempDir(), DefaultStoreOptions())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	age := model.Duration(time.Hour)
	schema := MetricSchema{Geometry: "point", MaxAge: &age, PointAttributes: map[string]string{"gear": "string"}}
	for i := range 4 {
		p := &geotest.Point{X: proto.Float64(0), Y: proto.Float64(0), Attrs: map[string]*geotest.Attribute{"gear": attributeText("D")}}
		obs := &geotest.Observation{TimestampMs: proto.Int64(int64(i)), Geometry: &geotest.PointGeometry{Point: p}}
		r, err := observationRecord(`{"__name__":"car","id":"A"}`, schema, obs)
		require.NoError(t, err)
		require.NoError(t, s.Write(t.Context(), []Record{r}))
	}
	limits := DefaultQueryLimits()
	limits.MaxObservations = 3
	schemas := map[string]MetricSchema{"car": schema}
	q := NewQuery(s.Snapshot(), schemas, limits)
	// Historical reads must search the visible candidates. The current maximum
	// uses the per-series latest pointer and needs only one inspection.
	_, err = q.ReadFiltered(t.Context(), metricMatchers("car"), 2, nil, nil)
	require.ErrorIs(t, err, ErrQueryLimit)
	require.Equal(t, limits.MaxBytes, q.memoryLeft)
	require.Zero(t, q.readBuffers)
	q = NewQuery(s.Snapshot(), schemas, DefaultQueryLimits())
	g, err := q.ReadFiltered(t.Context(), metricMatchers("car"), 100, nil, nil)
	require.NoError(t, err)
	a, err := q.Filter(t.Context(), g, []Predicate{{Op: "geo_attr_eq", Field: "gear", Text: "D"}})
	require.NoError(t, err)
	b, err := q.Filter(t.Context(), g, []Predicate{{Op: "geo_attr_eq", Field: "gear", Text: "D"}})
	require.NoError(t, err)
	g.Release()
	g.Release()
	a.Release()
	require.Len(t, b.Observations, 1)
	require.Equal(t, "D", b.Observations[0].Points[0].Attrs["gear"].Text)
	require.Positive(t, q.memoryLeft)
	require.Less(t, q.memoryLeft, DefaultQueryLimits().MaxBytes)
	b.Release()
	require.Equal(t, DefaultQueryLimits().MaxBytes, q.memoryLeft)
}

func TestFusedFiltersShareOneMemberTraversal(t *testing.T) {
	opts := DefaultStoreOptions()
	s, err := Open(t.TempDir(), opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	age := model.Duration(time.Hour)
	schema := MetricSchema{Geometry: "multipoint", MaxAge: &age, DefaultCRS: "local", PointAttributes: map[string]string{"gear": "string", "v": "float64"}}
	point := func(x, v float64, gear string) *geotest.Point {
		return &geotest.Point{X: proto.Float64(x), Y: proto.Float64(1), Attrs: map[string]*geotest.Attribute{"v": attributeNumber(v), "gear": attributeText(gear)}}
	}
	obs := &geotest.Observation{TimestampMs: proto.Int64(6), Geometry: &geotest.ScanGeometry{Multipoint: &geotest.MultiPoint{Points: []*geotest.Point{point(0, 6, "D"), point(1, 4, "D"), point(2, 6, "N")}}}}
	r, err := observationRecord(`{"__name__":"scan"}`, schema, obs)
	require.NoError(t, err)
	require.NoError(t, s.Write(t.Context(), []Record{r}))
	schemas := map[string]MetricSchema{"scan": schema}
	matches := metricMatchers("scan")
	filters := []Predicate{{Op: "geo_attr_eq", Field: "gear", Text: "D"}, {Op: "geo_attr_ge", Field: "v", Number: 5}}
	query := func() *Query { return NewQuery(s.Snapshot(), schemas, DefaultQueryLimits()) }
	fused := query()
	direct, err := fused.ReadFiltered(t.Context(), matches, 7, nil, filters)
	require.NoError(t, err)
	require.Nil(t, direct.parent)
	require.Len(t, direct.Observations, 1)
	require.Len(t, direct.Observations[0].Points, 1)
	require.Zero(t, direct.Observations[0].Points[0].X)
	require.Equal(t, int64(6), direct.Observations[0].Time)
	// One raw scan visits three members. Three gear checks and two numeric checks follow.
	require.Equal(t, 8, DefaultQueryLimits().MaxMembers-fused.left.MaxMembers)
	require.Equal(t, 2, DefaultQueryLimits().MaxResults-fused.left.MaxResults)
	counted := query()
	values, err := counted.ReadProjected(t.Context(), matches, 7, nil, filters, nil, 1)
	require.NoError(t, err)
	require.Len(t, values, 1)
	require.Equal(t, 1., values[0].Value)
	require.Equal(t, 8, DefaultQueryLimits().MaxMembers-counted.left.MaxMembers)
	require.Equal(t, 3, DefaultQueryLimits().MaxResults-counted.left.MaxResults)
	counted.ReleaseSamples(values)
	require.Equal(t, DefaultQueryLimits().MaxBytes, counted.memoryLeft)
	separate := query()
	raw, err := separate.ReadFiltered(t.Context(), matches, 7, nil, nil)
	require.NoError(t, err)
	both, err := separate.Filter(t.Context(), raw, filters)
	require.NoError(t, err)
	require.Equal(t, 11, DefaultQueryLimits().MaxMembers-separate.left.MaxMembers)
	first, err := separate.Filter(t.Context(), raw, filters[:1])
	require.NoError(t, err)
	second, err := separate.Filter(t.Context(), first, filters[1:])
	require.NoError(t, err)
	want, err := json.Marshal(direct)
	require.NoError(t, err)
	for _, res := range []*GeometryResult{both, second} {
		data, err := json.Marshal(res)
		require.NoError(t, err)
		require.JSONEq(t, string(want), string(data))
	}
	for _, res := range []*GeometryResult{direct, raw, first, second, both} {
		res.Release()
	}
	require.Equal(t, DefaultQueryLimits().MaxBytes, fused.memoryLeft)
	require.Equal(t, DefaultQueryLimits().MaxBytes, separate.memoryLeft)
	// Even an empty input validates all predicate parameters and records the original position.
	invalid := append([]Predicate{}, filters...)
	invalid[1].Number = math.Inf(1)
	_, err = fused.ReadFiltered(t.Context(), matches, 1, nil, invalid)
	var predicate *PredicateError
	require.ErrorAs(t, err, &predicate)
	require.Equal(t, 1, predicate.Index)
	require.ErrorIs(t, err, ErrInvalidArgument)
	obs.TimestampMs = proto.Int64(9)
	obs.Attrs = map[string]*geotest.Attribute{"crs": attributeText("other")}
	r, err = observationRecord(r.Series, schema, obs)
	require.NoError(t, err)
	require.NoError(t, s.Write(t.Context(), []Record{r}))
	wrong := query()
	_, err = wrong.ReadFiltered(t.Context(), matches, 9, nil, []Predicate{filters[0], {Op: "geo_contain", Coordinates: []float64{0, 0, 1, 0, 1, 1, 0, 0}}})
	require.ErrorAs(t, err, &predicate)
	require.Equal(t, 1, predicate.Index)
	require.ErrorIs(t, err, ErrQuery)
	require.Equal(t, DefaultQueryLimits().MaxBytes, wrong.memoryLeft)
}

func TestPointCursorReadsTypedAttributes(t *testing.T) {
	view := ObservationView{points: []nativePoint{
		{attrs: []nativeAttr{{name: "confidence", bits: math.Float64bits(0.9)}, {name: "region", isText: true, text: ""}}},
		{},
	}}
	points := view.Points()
	require.True(t, points.Next())
	point := points.At()
	confidence, ok := point.Number("confidence")
	require.True(t, ok)
	require.Equal(t, 0.9, confidence)
	region, ok := point.Text("region")
	require.True(t, ok)
	require.Empty(t, region)
	_, ok = point.Text("confidence")
	require.False(t, ok)
	_, ok = point.Number("region")
	require.False(t, ok)
	_, ok = point.Text("unknown")
	require.False(t, ok)
	require.True(t, points.Next())
	_, ok = points.At().Text("region")
	require.False(t, ok)
	require.False(t, points.Next())
}

func TestQueryAttributesJSON(t *testing.T) {
	for _, a := range []Attributes{
		nil,
		{},
		{"only": {Number: math.Copysign(0, -1)}},
		{"text\"": {Text: "<&>\n\u2028\t\U0001f680", IsText: true}},
		{"a": {Number: math.NaN()}, "b": {Number: math.Inf(1)}, "c": {Number: math.Inf(-1)}},
		{
			"start": {Number: 1e-6}, "end": {Number: 1e21}, "inside": {Number: 1.22e20}, "negative": {Number: -1.25e-7},
			"a\xff": {Text: "\xff\t", IsText: true}, "x": {Number: math.SmallestNonzeroFloat64}, "y": {Number: -math.MaxFloat64}, "z": {Text: "", IsText: true}, "zero": {},
		},
	} {
		fields := map[string]any{}
		for k, v := range a {
			switch {
			case v.IsText:
				fields[k] = v.Text
			case math.IsNaN(v.Number):
				fields[k] = map[string]string{"number": "NaN"}
			case math.IsInf(v.Number, 1):
				fields[k] = map[string]string{"number": "+Inf"}
			case math.IsInf(v.Number, -1):
				fields[k] = map[string]string{"number": "-Inf"}
			default:
				fields[k] = v.Number
			}
		}
		want, err := json.Marshal(fields)
		require.NoError(t, err)
		got, err := a.MarshalJSON()
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
}

func BenchmarkGeometryJSON(b *testing.B) {
	rows := make([]QueryPoint, 128)
	for i := range rows {
		rows[i] = QueryPoint{X: float64(i+9519) / 100, Y: float64(148927+i) / 1000, Attrs: Attributes{"reading": {Number: float64(i-81) / 100}}}
	}
	for _, kind := range []string{"number", "mixed"} {
		if kind == "mixed" {
			for i := range rows {
				rows[i].Attrs["label"] = Attribute{Text: "A", IsText: true}
				rows[i].Attrs["zero"] = Attribute{}
			}
		}
		b.Run(kind, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_, err := json.Marshal(rows)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
