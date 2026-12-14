// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"errors"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo/geotest"
)

type forbiddenBodyReads struct{ logBackend }

func (forbiddenBodyReads) readQueryRecord(context.Context, uint64, *Query, *mappedChunk) (Record, int, error) {
	return Record{}, 0, errors.New("unexpected disk body read")
}

func TestNativeHTTPQueryReadsBeforeFlush(t *testing.T) {
	opts, payload := receiverFixture()
	scan := payload.Series[0]
	payload.Series = append(payload.Series, &geotest.Series{Labels: map[string]string{"__name__": "vehicle_position"}, Observations: []*geotest.Observation{{
		TimestampMs: proto.Int64(0), Geometry: &geotest.PointGeometry{Point: &geotest.Point{X: proto.Float64(4), Y: proto.Float64(7)}},
	}}})
	stOpts := DefaultStoreOptions()
	stOpts.Durability = "memory"
	stOpts.FlushInterval = time.Hour
	s, err := Open(t.TempDir(), stOpts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	s.log = forbiddenBodyReads{s.log}
	h, err := NewReceiver(s, opts)
	require.NoError(t, err)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, receiverPost(t, payload))
	require.Equal(t, 204, w.Code, w.Body.String())
	for lsn := uint64(1); lsn <= 3; lsn++ {
		r, ok := s.residentRecord(lsn)
		require.True(t, ok)
		require.NotNil(t, r.native)
	}
	age := int64(1000)
	for _, tc := range []struct {
		name  string
		at    int64
		count int
	}{
		{"fire_hotspots", 0, len(scan.Observations[0].GetMultipoint().Points)},
		{"fire_hotspots", 1, 0},
		{"vehicle_position", 0, 1},
	} {
		q := NewQuery(s.Snapshot(), h.QuerySchemas(), DefaultQueryLimits())
		var predicates []Predicate
		if tc.name == "fire_hotspots" {
			predicates = []Predicate{{Op: "geo_attr_eq", Field: "cluster_id", Text: ""}}
		}
		g, err := q.ReadFiltered(t.Context(), metricMatchers(tc.name), tc.at, &age, predicates)
		require.NoError(t, err)
		require.Len(t, g.Observations, 1)
		require.Len(t, g.Observations[0].Points, tc.count)
		g.Release()
	}
}

func TestNativeCountFiltersLargeScanWithinResultBudget(t *testing.T) {
	cfg, input := receiverFixture()
	scan := input.Series[0]
	scan.Observations = scan.Observations[:1]
	members := scan.Observations[0].GetMultipoint()
	p := members.Points[0]
	members.Points = make([]*geotest.Point, 1024)
	for i := range members.Points {
		members.Points[i] = p
	}
	opts := DefaultStoreOptions()
	opts.Durability = "memory"
	s, err := Open(t.TempDir(), opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	h, err := NewReceiver(s, cfg)
	require.NoError(t, err)
	postStoreObservations(t, h, scan, 204)
	age := int64(1000)
	limits := DefaultQueryLimits()
	limits.MaxBytes = 200 << 10
	selector := metricMatchers("fire_hotspots")
	for _, match := range []struct {
		text string
		want float64
	}{{"", 1024}, {"no match", 0}} {
		q := NewQuery(s.Snapshot(), h.QuerySchemas(), limits)
		predicates := []Predicate{{Op: "geo_attr_eq", Field: "cluster_id", Text: match.text}}
		values, err := q.ReadProjected(t.Context(), selector, 0, &age, predicates, nil, 1)
		require.NoError(t, err)
		require.Len(t, values, 1)
		require.Equal(t, match.want, values[0].Value)
		q.ReleaseSamples(values)
	}
}
