// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo/writepb"
)

func TestNativeWireMatchesCanonicalObservation(t *testing.T) {
	opts, fixture := receiverFixture()
	obs := fixture.Series[0].Observations[0]
	obs.TimestampMs = proto.Int64(-37)
	// Signed zero, noncanonical NaN payloads, many present fields, empty
	// strings, duplicate members and optional fields survive the boundary.
	obs.GetMultipoint().Points[0].X = proto.Float64(math.Copysign(0, -1))
	schema := opts.Metrics["fire_hotspots"]
	for i := range 35 {
		name := fmt.Sprintf("s%02d", i)
		obs.GetMultipoint().Points[0].Attrs[name] = attributeText(name)
		schema.PointAttributes[name] = "string"
	}
	obs.GetMultipoint().Points[0].Attrs["confidence"] = attributeNumber(math.Float64frombits(0x7ff8000000001234))
	obs.ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 11, protowire.VarintType), 13))
	raw, err := proto.Marshal(obs)
	require.NoError(t, err)
	var cleaned writepb.Observation
	require.NoError(t, (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(raw, &cleaned))
	original, err := observationRecord("series", schema, &cleaned)
	require.NoError(t, err)
	ts, o, err := parseNative(raw, 700, nil)
	require.NoError(t, err)
	require.NoError(t, o.validate(schema))
	n := Record{native: o, Time: ts, Series: "series"}
	body, err := recordBody(n)
	require.NoError(t, err)
	require.Equal(t, original.Body, body)
	require.Equal(t, len(body), n.wireBodySize())
	require.True(t, recordsEqual(n, original))
	changed, err := nativeFromBody(body)
	require.NoError(t, err)
	a, _ := findNativeAttr(changed.members[0].attrs, "confidence")
	require.Equal(t, uint64(0x7ff8000000001234), a.bits)
	changed.members[0].attrs = addAttrForTest(t, changed.members[0].attrs, nativeAttr{name: "confidence", bits: a.bits + 1})
	require.False(t, recordsEqual(n, Record{Time: ts, native: changed}))
}

func addAttrForTest(t *testing.T, attrs []nativeAttr, value nativeAttr) []nativeAttr {
	t.Helper()
	out, err := addAttr(attrs, value, nil)
	require.NoError(t, err)
	return normalizeAttrs(out)
}

type forbiddenBodyReads struct{ logBackend }

func (forbiddenBodyReads) readQueryRecord(context.Context, uint64, *Query) (Record, int, error) {
	return Record{}, 0, errors.New("unexpected disk body read")
}

func TestNativeHTTPQueryReadsBeforeFlush(t *testing.T) {
	opts, payload := receiverFixture()
	scan := payload.Series[0]
	payload.Series = append(payload.Series, &writepb.Series{Labels: map[string]string{"__name__": "vehicle_position"}, Observations: []*writepb.Observation{{
		TimestampMs: proto.Int64(0), Geometry: &writepb.Observation_Point{Point: &writepb.Point{X: proto.Float64(4), Y: proto.Float64(7)}},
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
		require.Nil(t, r.Body)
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

func TestNativeWireMergeAndInvalidInput(t *testing.T) {
	field := func(n protowire.Number, raw []byte) []byte {
		return protowire.AppendBytes(protowire.AppendTag(nil, n, protowire.BytesType), raw)
	}
	ts := protowire.AppendVarint(protowire.AppendTag(nil, 1, protowire.VarintType), 0)
	x := protowire.AppendFixed64(protowire.AppendTag(nil, 1, protowire.Fixed64Type), math.Float64bits(12))
	y := protowire.AppendFixed64(protowire.AppendTag(nil, 2, protowire.Fixed64Type), math.Float64bits(15))
	attribute := func(name, value string) []byte {
		entry := wireStringField(nil, 1, name)
		return append(entry, field(2, wireStringField(nil, 2, value))...)
	}
	// Two instances of the same message-valued oneof merge subfields;
	// switching to another alternative drops them. Map entries overwrite.
	raw := append([]byte{}, ts...)
	raw = append(raw, field(4, nil)...)
	raw = append(raw, field(3, append(x, field(3, attribute("gear", "D"))...))...)
	raw = append(raw, field(3, append(y, field(3, attribute("gear", "P"))...))...)
	raw = append(raw, field(8, []byte("future field"))...)
	_, o, err := parseNative(raw, 10, nil)
	require.NoError(t, err)
	var pb writepb.Observation
	require.NoError(t, (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(raw, &pb))
	want, err := (proto.MarshalOptions{Deterministic: true}).Marshal(&pb)
	require.NoError(t, err)
	got, err := recordBody(Record{native: o, Time: 0})
	require.NoError(t, err)
	require.Equal(t, want, got)
	require.Equal(t, "P", o.point.attrs[0].text)
	// Invalid tags, truncated frames, invalid text and unbalanced groups.
	for _, bad := range [][]byte{
		protowire.AppendTag(nil, protowire.MaxValidNumber+1, protowire.VarintType),
		{0x1a, 0x80},
		{0x0b},
		{0x1c},
		field(3, field(3, attribute("gear", string([]byte{0xff})))),
	} {
		wire := append(append([]byte{}, raw...), bad...)
		_, _, err := parseNative(wire, 10, nil)
		require.Error(t, err)
		require.Error(t, (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(wire, &pb))
	}
}

func TestNativeLatestCacheAcrossFlushAndReplacement(t *testing.T) {
	opts := DefaultStoreOptions()
	opts.Durability = "memory"
	opts.FlushInterval = 100 * time.Millisecond
	s, err := Open(t.TempDir(), opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	cfg, _ := receiverFixture()
	h, err := NewReceiver(s, cfg)
	require.NoError(t, err)

	postStoreObservations(t, h, vehicleSeries(10, 4), 204)
	old := s.Snapshot()
	read := func(view View, wantX float64) {
		q := NewQuery(view, h.QuerySchemas(), DefaultQueryLimits())
		age := int64(1000)
		g, err := q.ReadFiltered(t.Context(), metricMatchers("vehicle_position"), 20, &age, nil)
		require.NoError(t, err)
		defer g.Release()
		require.Len(t, g.Observations, 1)
		require.Len(t, g.Observations[0].Points, 1)
		require.Equal(t, wantX, g.Observations[0].Points[0].X)
	}
	read(old, 4)
	require.Eventually(t, func() bool {
		s.indexMu.RLock()
		defer s.indexMu.RUnlock()
		return s.hot[old.lsn] > 0 && s.hotBytes <= opts.HeadBytes/32
	}, 5*time.Second, time.Millisecond)
	read(old, 4)

	postStoreObservations(t, h, vehicleSeries(20, 9), 204)
	_, retained := s.residentRecord(old.lsn)
	require.False(t, retained)
	read(old, 4)
	read(s.Snapshot(), 9)
}

func TestNativeCountFiltersLargeScanWithinResultBudget(t *testing.T) {
	cfg, input := receiverFixture()
	scan := input.Series[0]
	scan.Observations = scan.Observations[:1]
	members := scan.Observations[0].GetMultipoint()
	p := members.Points[0]
	members.Points = make([]*writepb.Point, 1024)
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
