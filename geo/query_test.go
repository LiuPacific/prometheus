// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/prometheus/prometheus/geo/plan"
	"github.com/prometheus/prometheus/geo/writepb"
	"github.com/prometheus/prometheus/model/labels"
)

const (
	minuteMS     int64 = 60000
	forestLabels       = `{"__name__":"fire","region":"17","source":"sat"}`
)

func attributeNumber(v float64) *writepb.Attribute {
	return &writepb.Attribute{Value: &writepb.Attribute_Number{Number: v}}
}

func attributeText(v string) *writepb.Attribute {
	return &writepb.Attribute{Value: &writepb.Attribute_Text{Text: v}}
}

func detection(x, y float64, attrs map[string]*writepb.Attribute) *writepb.Point {
	return &writepb.Point{X: &x, Y: &y, Attrs: attrs}
}

func queryFixtures(t *testing.T) (MetricSchema, []Record) {
	t.Helper()
	schema := MetricSchema{Geometry: "multipoint", DefaultCRS: "A", PointAttributes: map[string]string{"confidence": "float64", "class": "string"}}
	scan := func(minutes int64, crs string, points ...*writepb.Point) Record {
		ms := minutes * minuteMS
		obs := &writepb.Observation{TimestampMs: &ms, Geometry: &writepb.Observation_Multipoint{Multipoint: &writepb.MultiPoint{Points: points}}}
		r, err := observationRecord(forestLabels, schema, obs)
		require.NoError(t, err)
		r.CRS = crs
		return r
	}
	high := detection(2, 3, map[string]*writepb.Attribute{"confidence": attributeNumber(.96), "class": attributeText("")})
	low := detection(2, 3, map[string]*writepb.Attribute{"confidence": attributeNumber(.81)})
	return schema, []Record{scan(100, "A", high, low), scan(105, "A"), scan(120, "", high), scan(125, "B", high), scan(130, "A", detection(5, 0, nil))}
}

func fixedMatchers(metric, region, source string) []*labels.Matcher {
	out := []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, metric)}
	if region != "" {
		out = append(out, labels.MustNewMatcher(labels.MatchEqual, "region", region))
	}
	if source != "" {
		out = append(out, labels.MustNewMatcher(labels.MatchEqual, "source", source))
	}
	return out
}

func TestGeoQueryObservationSemantics(t *testing.T) {
	schema, records := queryFixtures(t)
	for _, sealed := range []bool{false, true} {
		name := "WAL"
		if sealed {
			name = "block"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			s, err := Open(dir, DefaultStoreOptions())
			require.NoError(t, err)
			require.NoError(t, s.Write(t.Context(), records))
			if sealed {
				require.NoError(t, s.Close())
				s, err = Open(dir, DefaultStoreOptions())
				require.NoError(t, err)
			}
			t.Cleanup(func() { require.NoError(t, s.Close()) })
			q := NewQuery(s.Snapshot(), map[string]MetricSchema{"fire": schema}, DefaultQueryLimits())
			base := plan.Expr{Matchers: fixedMatchers("fire", "17", "sat"), Window: 10 * minuteMS}
			bbox := plan.Filter{Op: "geo_bbox", Bounds: [4]float64{0, 0, 2, 3}, CRS: "A"}
			high := plan.Filter{Op: "geo_attr_ge", Field: "confidence", Number: .9}
			empty := plan.Filter{Op: "geo_attr_eq", Field: "class", Text: ""}
			check := func(p plan.Expr, at int64, want float64) {
				t.Helper()
				got, err := q.Count(t.Context(), &p, at*minuteMS)
				require.NoError(t, err)
				require.Len(t, got, 1)
				require.Equal(t, labels.FromStrings("region", "17", "source", "sat"), got[0].Labels)
				require.Equal(t, want, got[0].Value)
			}
			check(base, 102, 2)
			check(base, 105, 0)
			check(base, 115, 0)
			p := base
			p.Filters = []plan.Filter{bbox, high, empty}
			check(p, 102, 1)
			m, err := q.Geometry(t.Context(), &p, 102*minuteMS)
			require.NoError(t, err)
			require.Empty(t, m.Diagnostics)
			require.Len(t, m.Observations, 1)
			row := m.Observations[0]
			require.Equal(t, 100*minuteMS, row.Time)
			require.Equal(t, "A", row.CRS)
			require.Equal(t, "MultiPoint", row.Type)
			require.Equal(t, []QueryPoint{{X: 2, Y: 3, Attrs: map[string]any{"confidence": .96, "class": ""}}}, row.Points)
			p = base
			p.History = true
			check(p, 105, 2)
			raw, err := q.Geometry(t.Context(), &p, 105*minuteMS)
			require.NoError(t, err)
			require.Len(t, raw.Observations, 2)
			require.Len(t, raw.Observations[0].Points, 2)
			require.Equal(t, []QueryPoint{}, raw.Observations[1].Points)
			check(p, 110, 0)
			p = base
			p.Filters = []plan.Filter{bbox}
			check(p, 130, 0)
			for _, tc := range []struct {
				at       int64
				p        plan.Expr
				code     string
				observed int64
			}{{116, base, "stale", 105}, {80, base, "missing", 0}, {120, p, "incompatible_crs", 120}, {125, p, "incompatible_crs", 125}} {
				result, err := q.Geometry(t.Context(), &tc.p, tc.at*minuteMS)
				require.NoError(t, err)
				require.Empty(t, result.Observations)
				require.Len(t, result.Diagnostics, 1)
				d := result.Diagnostics[0]
				require.Equal(t, tc.code, d.Code)
				if tc.observed != 0 {
					require.NotNil(t, d.ObservationTime)
					require.Equal(t, tc.observed*minuteMS, *d.ObservationTime)
				}
				_, err = q.Count(t.Context(), &tc.p, tc.at*minuteMS)
				require.ErrorIs(t, err, ErrQuery)
				require.ErrorContains(t, err, tc.code)
			}
			check(base, 120, 1)
			p = base
			p.Window = 0
			check(p, 100, 2)
			_, err = q.Count(t.Context(), &p, 100*minuteMS+1)
			require.ErrorContains(t, err, "stale")
			p = base
			p.History = true
			p.Window = minuteMS
			_, err = q.Count(t.Context(), &p, 116*minuteMS)
			require.ErrorContains(t, err, "missing")
			p = base
			p.Filters = []plan.Filter{{Op: "geo_attr_ge", Field: "class", Number: 1}}
			_, err = q.Count(t.Context(), &p, 105*minuteMS)
			require.ErrorIs(t, err, ErrQuery)
			p = base
			p.Filters = []plan.Filter{{Op: "geo_attr_eq", Field: "absent", Text: ""}}
			check(p, 102, 0)
		})
	}
}

func TestGeoQueryExpectedAndDiscoveredKeys(t *testing.T) {
	schema, records := queryFixtures(t)
	dir := t.TempDir()
	s, err := Open(dir, DefaultStoreOptions())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	require.NoError(t, s.Write(t.Context(), records[:1]))
	for _, declare := range []bool{false, true} {
		if declare {
			schema.IdentityLabels = []string{"region", "source"}
		}
		q := NewQuery(s.Snapshot(), map[string]MetricSchema{"fire": schema}, DefaultQueryLimits())
		for _, tc := range []struct {
			metric, region, source string
			missing                bool
		}{{"fire", "unknown", "", false}, {"fire", "unknown", "sat", true}, {"never", "", "", false}, {"never", "unknown", "sat", true}} {
			p := plan.Expr{Matchers: fixedMatchers(tc.metric, tc.region, tc.source), Window: minuteMS}
			out, err := q.Geometry(t.Context(), &p, 100*minuteMS)
			require.NoError(t, err)
			if tc.missing {
				require.Len(t, out.Diagnostics, 1)
				require.Equal(t, "missing", out.Diagnostics[0].Code)
			} else {
				require.Empty(t, out.Diagnostics)
			}
			_, err = q.Count(t.Context(), &p, 100*minuteMS)
			if tc.missing {
				require.ErrorIs(t, err, ErrQuery)
			} else {
				require.NoError(t, err)
			}
		}
		p := plan.Expr{Matchers: []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, "source", "s.*"), labels.MustNewMatcher(labels.MatchNotEqual, "region", "18"), labels.MustNewMatcher(labels.MatchEqual, "absent", "")}, Window: minuteMS}
		out, err := q.Count(t.Context(), &p, 100*minuteMS)
		require.NoError(t, err)
		require.Len(t, out, 1)
		out, err = q.Count(t.Context(), &p, 105*minuteMS)
		require.NoError(t, err)
		require.Empty(t, out)
	}
}

func TestGeoQuerySnapshotAndBudgets(t *testing.T) {
	schema, records := queryFixtures(t)
	s, err := Open(t.TempDir(), DefaultStoreOptions())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	unrelated := records[0]
	unrelated.Series = `{"__name__":"different","padding":"` + strings.Repeat("x", 8192) + `"}`
	require.NoError(t, s.Write(t.Context(), []Record{records[0], unrelated}))
	old := s.Snapshot()
	require.NoError(t, s.Write(t.Context(), records[1:2]))
	p := plan.Expr{Matchers: fixedMatchers("fire", "17", "sat"), Window: 10 * minuteMS}
	limits := DefaultQueryLimits()
	limits.MaxSeries = 1
	limits.MaxBytes = 2048
	q := NewQuery(old, map[string]MetricSchema{"fire": schema}, limits)
	for range 2 {
		got, err := q.Count(t.Context(), &p, 105*minuteMS)
		require.NoError(t, err)
		require.Equal(t, 2., got[0].Value)
	}
	for _, name := range []string{"candidate", "observations", "members", "results", "bytes"} {
		l := DefaultQueryLimits()
		switch name {
		case "candidate":
			l.MaxSeries = 0
		case "observations":
			l.MaxObservations = 0
		case "members":
			l.MaxMembers = 1
		case "results":
			l.MaxResults = 1
		case "bytes":
			l.MaxBytes = 1
		}
		q := NewQuery(old, nil, l)
		_, err := q.Geometry(t.Context(), &p, 100*minuteMS)
		require.ErrorIs(t, err, ErrQueryLimit)
		require.ErrorContains(t, err, name)
	}
	limits = DefaultQueryLimits()
	limits.MaxObservations = 1
	q = NewQuery(old, nil, limits)
	_, err = q.Count(t.Context(), &p, 100*minuteMS)
	require.NoError(t, err)
	_, err = q.Count(t.Context(), &p, 100*minuteMS)
	require.ErrorIs(t, err, ErrQueryLimit)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = q.Geometry(ctx, &p, 100*minuteMS)
	require.ErrorIs(t, err, context.Canceled)
}

func TestGeoQueryUnfilteredBlockCountReadsOnlyDirectory(t *testing.T) {
	_, records := queryFixtures(t)
	dir := t.TempDir()
	s, err := Open(dir, DefaultStoreOptions())
	require.NoError(t, err)
	require.NoError(t, s.Write(t.Context(), records[:1]))
	require.NoError(t, s.Close())
	s, err = Open(dir, DefaultStoreOptions())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	// After opening the tested view, truncate a coordinate column. A projection
	// that actually needs coordinates must fail and must not leak partial rows.
	files, err := filepath.Glob(filepath.Join(dir, "blocks", "*", "x"))
	require.NoError(t, err)
	require.Len(t, files, 1)
	require.NoError(t, os.Truncate(files[0], 0))
	p := plan.Expr{Matchers: fixedMatchers("fire", "17", "sat"), Window: minuteMS}
	q := NewQuery(s.Snapshot(), nil, DefaultQueryLimits())
	out, err := q.Count(t.Context(), &p, 100*minuteMS)
	require.NoError(t, err)
	require.Equal(t, 2., out[0].Value)
	rows, err := q.Geometry(t.Context(), &p, 100*minuteMS)
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrQuery)
	require.Empty(t, rows.Observations)
}

func TestGeoQueryJSONNumbersAndTimeModifiers(t *testing.T) {
	payload, err := json.Marshal(attributeValues(map[string]*writepb.Attribute{"float": attributeNumber(math.NaN()), "string": attributeText("NaN")}))
	require.NoError(t, err)
	require.JSONEq(t, `{"float":{"number":"NaN"},"string":"NaN"}`, string(payload))
	fixed := int64(7500)
	for _, tc := range []struct {
		p    plan.Expr
		want int64
	}{{plan.Expr{Offset: 200}, 9800}, {plan.Expr{Timestamp: &fixed, Offset: -200}, 7700}, {plan.Expr{AtStart: true, Offset: 200}, 800}, {plan.Expr{AtEnd: true, Offset: 200}, 19800}} {
		out, err := tc.p.ReferenceTime(10000, 1000, 20000)
		require.NoError(t, err)
		require.Equal(t, tc.want, out)
	}
	_, err = (&plan.Expr{Offset: 1}).ReferenceTime(math.MinInt64, 0, 0)
	require.Error(t, err)
}

func TestGeoQueryMovementAndRepeatedDetections(t *testing.T) {
	series := `{"__name__":"position","fleet":"east","vehicle_id":"42"}`
	schema := MetricSchema{Geometry: "point", DefaultCRS: "A", PointAttributes: map[string]string{"speed": "float64"}, ObservationAttributes: map[string]string{"source": "string"}}
	s, err := Open(t.TempDir(), DefaultStoreOptions())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	for _, fix := range []struct {
		at int64
		x  float64
	}{{100, 1}, {103, 1}, {104, 2}} {
		point := detection(fix.x, 0, map[string]*writepb.Attribute{"speed": attributeNumber(0)})
		obs := &writepb.Observation{TimestampMs: &fix.at, Attrs: map[string]*writepb.Attribute{"source": attributeText("gps")}, Geometry: &writepb.Observation_Point{Point: point}}
		r, err := observationRecord(series, schema, obs)
		require.NoError(t, err)
		require.NoError(t, s.Write(t.Context(), []Record{r}))
	}
	q := NewQuery(s.Snapshot(), map[string]MetricSchema{"position": schema}, DefaultQueryLimits())
	p := plan.Expr{Matchers: fixedMatchers("position", "", ""), Window: 10, Filters: []plan.Filter{{Op: "geo_bbox", Bounds: [4]float64{0, 0, 1, 1}, CRS: "A"}}}
	out, err := q.Geometry(t.Context(), &p, 104)
	require.NoError(t, err)
	require.Len(t, out.Observations, 1)
	require.Equal(t, "Point", out.Observations[0].Type)
	require.Empty(t, out.Observations[0].Points)
	require.Equal(t, map[string]any{"source": "gps"}, out.Observations[0].Attrs)
	p.History = true
	counts, err := q.Count(t.Context(), &p, 104)
	require.NoError(t, err)
	require.Equal(t, 2., counts[0].Value)
	raw, err := q.Geometry(t.Context(), &p, 104)
	require.NoError(t, err)
	require.Len(t, raw.Observations, 3)
	require.Equal(t, int64(100), raw.Observations[0].Time)
	require.Equal(t, int64(103), raw.Observations[1].Time)
	require.Equal(t, raw.Observations[0].Points, raw.Observations[1].Points)
	require.Equal(t, map[string]any{"speed": 0.}, raw.Observations[0].Points[0].Attrs)
}

func TestGeoQueryLongSeriesAndResponseBytes(t *testing.T) {
	dir := t.TempDir()
	schema, rows := queryFixtures(t)
	series := `{"__name__":"fire","long":"` + strings.Repeat("a", 128) + `","region":"17","source":"sat"}`
	// The block index has a long contiguous series and a distinct series which
	// sorts after it. Both must survive the jump to the next dictionary entry.
	s, err := Open(dir, DefaultStoreOptions())
	require.NoError(t, err)
	for i := range 40 {
		ts := int64(i)
		obs := &writepb.Observation{TimestampMs: &ts, Geometry: &writepb.Observation_Multipoint{Multipoint: &writepb.MultiPoint{}}}
		r, err := observationRecord(series, schema, obs)
		require.NoError(t, err)
		require.NoError(t, s.Write(t.Context(), []Record{r}))
	}
	other := rows[0]
	other.Series = `{"__name__":"z"}`
	require.NoError(t, s.Write(t.Context(), []Record{other}))
	require.NoError(t, s.Close())
	s, err = Open(dir, DefaultStoreOptions())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	got, err := s.Snapshot().Series(t.Context())
	require.NoError(t, err)
	require.Equal(t, []string{series, other.Series}, got)
	expr := plan.Expr{Matchers: fixedMatchers("fire", "17", "sat"), Window: 100, History: true}
	q := NewQuery(s.Snapshot(), nil, DefaultQueryLimits())
	result, err := q.Geometry(t.Context(), &expr, 40)
	require.NoError(t, err)
	require.Len(t, result.Observations, 40)
	body, err := json.Marshal(result)
	require.NoError(t, err)
	limits := DefaultQueryLimits()
	limits.MaxBytes = len(body) / 2
	q = NewQuery(s.Snapshot(), nil, limits)
	result, err = q.Geometry(t.Context(), &expr, 40)
	require.ErrorIs(t, err, ErrQueryLimit)
	require.Empty(t, result.Observations)
}
