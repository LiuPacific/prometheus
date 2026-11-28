// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/prometheus/prometheus/geo/plan"
	"github.com/prometheus/prometheus/geo/writepb"
	"github.com/prometheus/prometheus/model/labels"
)

func positionRecord(t *testing.T, ls labels.Labels, ts int64, x float64, crs string) Record {
	t.Helper()
	key, err := ls.MarshalJSON()
	require.NoError(t, err)
	obs := &writepb.Observation{TimestampMs: &ts, Geometry: &writepb.Observation_Point{Point: detection(x, 2, nil)}}
	r, err := observationRecord(string(key), MetricSchema{Geometry: "point", DefaultCRS: crs}, obs)
	require.NoError(t, err)
	return r
}

func TestGeoJoinCandidateKeys(t *testing.T) {
	s, err := Open(t.TempDir(), DefaultStoreOptions())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	const ts int64 = 36000000
	metric := func(fleet, id string) labels.Labels {
		return labels.FromStrings(labels.MetricName, "temperature", "fleet", fleet, "vehicle_id", id, "sensor", "engine")
	}
	position := func(fleet, id, feed string) labels.Labels {
		return labels.FromStrings(labels.MetricName, "position", "fleet", fleet, "vehicle_id", id, "feed", feed)
	}
	inputs := []Record{
		positionRecord(t, position("east", "42", "gps"), ts-18000, 1, "A"),
		positionRecord(t, position("west", "42", "gps"), ts-120000, 2, "A"),
		positionRecord(t, position("east", "stale", "gps"), ts-180000, 3, "A"),
		positionRecord(t, position("east", "crs", "gps"), ts-2000, 4, "B"),
		positionRecord(t, position("north", "unused", "gps"), ts-100, 5, "A"),
		positionRecord(t, position("north", "unused", "cell"), ts-100, 6, "A"),
		positionRecord(t, labels.FromStrings(labels.MetricName, "position", "vehicle_id", "missing"), ts-100, 6, "A"),
	}
	require.NoError(t, s.Write(t.Context(), inputs))
	p := &plan.Expr{Matchers: []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, "position")}, Window: 120000, Filters: []plan.Filter{{Op: "geo_bbox", Bounds: [4]float64{0, 0, 10, 10}, CRS: "A"}}}
	q := NewQuery(s.Snapshot(), nil, DefaultQueryLimits())
	calls := 0
	out, err := q.Join(t.Context(), p, []string{"vehicle_id", "fleet"}, ts, ts, func(yield func(labels.Labels, float64) error) error {
		calls++
		for _, r := range []struct {
			ls labels.Labels
			v  float64
		}{{metric("east", "42"), 94.5}, {metric("west", "42"), 95}, {metric("east", "stale"), 97}, {metric("east", "missing"), 92}, {metric("east", "crs"), 91}} {
			if err := yield(r.ls, r.v); err != nil {
				return err
			}
		}
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, 1, calls)
	require.Len(t, out.Rows, 2)
	require.Len(t, out.Diagnostics, 3)
	row := out.Rows[0]
	require.Equal(t, MetricValue(94.5), row.Value)
	require.Equal(t, ts, row.EvaluationMS)
	require.Equal(t, ts-18000, row.Time)
	require.Equal(t, metric("east", "42"), row.MetricLabels)
	require.Equal(t, position("east", "42", "gps"), row.Labels)
	require.Equal(t, labels.FromStrings("fleet", "east", "vehicle_id", "42"), row.Key)
	require.Equal(t, 2., out.Rows[1].Points[0].X)
	require.Equal(t, []string{"stale", "missing", "incompatible_crs"}, []string{out.Diagnostics[0].Code, out.Diagnostics[1].Code, out.Diagnostics[2].Code})
	require.Equal(t, labels.FromStrings("fleet", "east", "vehicle_id", "missing"), out.Diagnostics[1].Labels)
	for _, tc := range []struct {
		name    string
		read    MetricReader
		message string
	}{
		{"metric_missing", func(y func(labels.Labels, float64) error) error { return y(labels.FromStrings("fleet", "east"), 1) }, "missing join label"},
		{"metric_duplicate", func(y func(labels.Labels, float64) error) error {
			if err := y(metric("east", "42"), 1); err != nil {
				return err
			}
			return y(metric("east", "42"), 2)
		}, "duplicate metric"},
		{"geometry_duplicate", func(y func(labels.Labels, float64) error) error { return y(metric("north", "unused"), 1) }, "duplicate geometry"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := NewQuery(s.Snapshot(), nil, DefaultQueryLimits())
			out, err := q.Join(t.Context(), p, []string{"fleet", "vehicle_id"}, ts, ts, tc.read)
			require.ErrorIs(t, err, ErrQuery)
			require.ErrorContains(t, err, tc.message)
			require.Empty(t, out.Rows)
			require.Empty(t, out.Diagnostics)
		})
	}
}

func TestGeoJoinBudgetUnknownAndCancellation(t *testing.T) {
	s, err := Open(t.TempDir(), DefaultStoreOptions())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	p := &plan.Expr{Matchers: fixedMatchers("position", "", ""), Window: 100}
	keys := []string{"fleet", "vehicle_id"}
	east := labels.FromStrings("fleet", "east", "vehicle_id", "42")
	r := positionRecord(t, labels.FromStrings(labels.MetricName, "position", "fleet", "east", "vehicle_id", "42"), 5, 1, "A")
	require.NoError(t, s.Write(t.Context(), []Record{r}))
	read := func(y func(labels.Labels, float64) error) error { return y(east, math.Inf(1)) }
	for _, part := range []string{"candidate", "member", "result", "bytes"} {
		l := DefaultQueryLimits()
		switch part {
		case "candidate":
			l.MaxSeries = 1
		case "member":
			l.MaxMembers = 0
		case "result":
			l.MaxResults = 0
		case "bytes":
			l.MaxBytes = 1
		}
		out, err := NewQuery(s.Snapshot(), nil, l).Join(t.Context(), p, keys, 10, 10, read)
		require.ErrorIs(t, err, ErrQueryLimit)
		require.Empty(t, out.Rows)
	}
	out, err := NewQuery(s.Snapshot(), nil, DefaultQueryLimits()).Join(t.Context(), p, keys, 10, 10, read)
	require.NoError(t, err)
	body, err := json.Marshal(out)
	require.NoError(t, err)
	require.Contains(t, string(body), `"value":"+Inf"`)
	ctx, cancel := context.WithCancel(t.Context())
	out, err = NewQuery(s.Snapshot(), nil, DefaultQueryLimits()).Join(ctx, p, keys, 10, 10, func(y func(labels.Labels, float64) error) error { err := y(east, 1); cancel(); return err })
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, out.Rows)
	require.Empty(t, out.Diagnostics)
	injected := errors.New("native branch failure")
	out, err = NewQuery(s.Snapshot(), nil, DefaultQueryLimits()).Join(t.Context(), p, keys, 10, 10, func(y func(labels.Labels, float64) error) error {
		if err := y(east, 1); err != nil {
			return err
		}
		return injected
	})
	require.ErrorIs(t, err, injected)
	require.Empty(t, out.Rows)
	// Empty numeric results require no spatial access, even with a zero budget.
	out, err = NewQuery(s.Snapshot(), nil, QueryLimits{}).Join(t.Context(), p, keys, 10, 10, func(func(labels.Labels, float64) error) error { return nil })
	require.NoError(t, err)
	require.Empty(t, out.Rows)
	require.Empty(t, out.Diagnostics)
}
