// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geoapi

import (
	"bytes"
	"encoding/binary"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/iotest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo"
	"github.com/prometheus/prometheus/geo/queryservice"
	readv1 "github.com/prometheus/prometheus/geo/readpb/v1"
)

func lookupFixture(t *testing.T) (*geo.Store, http.Handler) {
	t.Helper()
	opts := geo.DefaultStoreOptions()
	opts.ParallelParts = true
	store, err := geo.Open(t.TempDir(), opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	s := queryservice.NewService(nil, nil, nil, func() *geo.Query {
		schemas := carSchemas()
		for _, kind := range []string{"linestring", "multilinestring", "polygon", "multipolygon"} {
			schemas[kind] = geo.MetricSchema{Geometry: kind, DefaultCRS: "EPSG:5070"}
		}
		return geo.NewQuery(store.Snapshot(), schemas, geo.DefaultQueryLimits())
	}, (&nativeEngineProbe{timeout: 10 * time.Second}).limits)
	return store, NewQueryHandler(s, 1)
}

func TestLookupUnary(t *testing.T) {
	store, h := lookupFixture(t)
	putCar(t, store, time.UnixMilli(1), "B", "D", 33, 2, 3)
	putCar(t, store, time.UnixMilli(1), "A", "P", 0, 1, 2)
	req := &readv1.LookupRequest{Metric: "car_location", Label: "car_id", Values: []string{"B", "A", "B"}, StartMs: 1}
	raw, err := proto.Marshal(req)
	require.NoError(t, err)
	for _, test := range []struct {
		data   []byte
		status int
	}{
		{raw, http.StatusOK},
		{[]byte{255}, http.StatusBadRequest},
		{nil, http.StatusBadRequest},
		{make([]byte, maxLookupBytes+1), http.StatusRequestEntityTooLarge},
	} {
		r := httptest.NewRequest(http.MethodPost, "/api/geo/v1/query", bytes.NewReader(test.data))
		r.Header.Set("Content-Type", lookupType)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		require.Equal(t, test.status, w.Code)
		if test.status == http.StatusOK {
			require.Equal(t, lookupType, w.Header().Get("Content-Type"))
			var response readv1.LookupResponse
			require.NoError(t, proto.Unmarshal(w.Body.Bytes(), &response))
			require.Len(t, response.Rows, 2)
			require.Equal(t, []float64{1}, response.Rows[0].X)
			require.Equal(t, []float64{3}, response.Rows[1].Y)
			require.Equal(t, readv1.Row_POINT, response.Rows[1].Kind)
			require.Equal(t, "OGC:CRS84", response.Rows[1].Crs)
			require.Equal(t, []string{"D"}, response.Rows[1].PointAttrs[0].Texts)
		}
	}
}

func TestLookupStreamRefreshesSnapshotAndReleasesSlot(t *testing.T) {
	store, h := lookupFixture(t)
	putCar(t, store, time.UnixMilli(1), "A", "P", 0, 1, 2)
	server := httptest.NewServer(h)
	defer server.Close()
	body, input := io.Pipe()
	defer input.Close()
	ctx := t.Context()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL, body)
	require.NoError(t, err)
	req.Header.Set("Content-Type", streamType)
	client := server.Client()
	client.Timeout = 5 * time.Second
	res, err := client.Do(req)
	require.NoError(t, err)
	defer res.Body.Close()
	require.Equal(t, 200, res.StatusCode)
	require.Equal(t, streamType, res.Header.Get("Content-Type"))
	call := func(raw []byte) *readv1.LookupResponse {
		frame := binary.BigEndian.AppendUint32(nil, uint32(len(raw)))
		_, err := input.Write(append(frame, raw...))
		require.NoError(t, err)
		var header [4]byte
		_, err = io.ReadFull(res.Body, header[:])
		require.NoError(t, err)
		n := binary.BigEndian.Uint32(header[:])
		require.Less(t, n, uint32(4096))
		data := make([]byte, n)
		_, err = io.ReadFull(res.Body, data)
		require.NoError(t, err)
		response := new(readv1.LookupResponse)
		require.NoError(t, proto.Unmarshal(data, response))
		return response
	}
	raw, err := proto.Marshal(&readv1.LookupRequest{Metric: "car_location", Label: "car_id", Values: []string{"A"}, StartMs: 2, Count: &readv1.Count{Field: "speed", Ge: 1}})
	require.NoError(t, err)
	first := call(raw)
	require.Len(t, first.Rows, 1)
	require.Zero(t, first.Rows[0].Count)
	require.Equal(t, int64(1), first.Rows[0].ObservationMs)
	rejected := call([]byte{255})
	require.Equal(t, uint32(400), rejected.StatusCode)
	require.Empty(t, rejected.Rows)
	// Lookup v1 cannot represent part boundaries. Reject the schema
	// before reading, including empty selections and numeric requests.
	for _, kind := range []string{"linestring", "multilinestring", "polygon", "multipolygon"} {
		for _, count := range []*readv1.Count{nil, {Field: "speed", Ge: 1}} {
			bad, err := proto.Marshal(&readv1.LookupRequest{Metric: kind, Label: "fire_id", Values: []string{"F1"}, StartMs: 2, Count: count})
			require.NoError(t, err)
			v := call(bad)
			require.Equal(t, uint32(400), v.StatusCode)
			require.Empty(t, v.Rows)
			require.Contains(t, v.Error, "use JSON")
			r := httptest.NewRequest(http.MethodPost, "/api/geo/v1/query", bytes.NewReader(bad))
			r.Header.Set("Content-Type", lookupType)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			require.Equal(t, http.StatusBadRequest, w.Code)
			require.Contains(t, w.Body.String(), "use JSON")
		}
	}
	// The session is idle. Another HTTP request can still use the only slot.
	other, err := client.Post(server.URL, lookupType, bytes.NewReader(raw))
	require.NoError(t, err)
	require.NoError(t, other.Body.Close())
	require.Equal(t, http.StatusOK, other.StatusCode)
	putCar(t, store, time.UnixMilli(2), "A", "D", 33, 2, 3)
	next := call(raw)
	require.Len(t, next.Rows, 1)
	require.Equal(t, uint64(1), next.Rows[0].Count)
	require.Equal(t, int64(2), next.Rows[0].ObservationMs)
	// A partial next message with a different projection must not
	// retain the previous count, key or start time.
	unfiltered, err := proto.Marshal(&readv1.LookupRequest{Metric: "car_location", Label: "car_id", Values: []string{"A"}, StartMs: 1})
	require.NoError(t, err)
	require.Equal(t, uint32(400), call(append(unfiltered, 0xff)).StatusCode)
	geometry := call(unfiltered)
	require.Len(t, geometry.Rows, 1)
	require.Equal(t, readv1.Row_POINT, geometry.Rows[0].Kind)
	require.Equal(t, int64(1), geometry.Rows[0].ObservationMs)
	require.NoError(t, input.Close())
	_, err = io.Copy(io.Discard, res.Body)
	require.NoError(t, err)
}

func TestLookupStreamFraming(t *testing.T) {
	store, h := lookupFixture(t)
	putCar(t, store, time.UnixMilli(1), "A", "P", 0, 1, 2)
	req := &readv1.LookupRequest{Metric: "car_location", Label: "car_id", Values: []string{"A"}, StartMs: 1}
	small, err := proto.Marshal(req)
	require.NoError(t, err)
	for range 1024 {
		req.Values = append(req.Values, "A")
	}
	large, err := proto.Marshal(req)
	require.NoError(t, err)
	require.Greater(t, len(large), 2048)
	var wire []byte
	for _, msg := range [][]byte{small, nil, large, small} {
		wire = binary.BigEndian.AppendUint32(wire, uint32(len(msg)))
		wire = append(wire, msg...)
	}
	wire = binary.BigEndian.AppendUint32(wire, maxLookupBytes+1)
	for _, input := range []io.Reader{bytes.NewReader(wire), iotest.OneByteReader(bytes.NewReader(wire))} {
		r := httptest.NewRequest(http.MethodPost, "/api/geo/v1/query", input)
		r.ProtoMajor = 2
		r.Header.Set("Content-Type", streamType)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		require.Equal(t, 200, w.Code)
		for _, status := range []uint32{0, 400, 0, 0, 413} {
			require.GreaterOrEqual(t, w.Body.Len(), 4)
			n := int(binary.BigEndian.Uint32(w.Body.Next(4)))
			require.LessOrEqual(t, n, w.Body.Len())
			var res readv1.LookupResponse
			require.NoError(t, proto.Unmarshal(w.Body.Next(n), &res))
			require.Equal(t, status, res.StatusCode)
			if status == 0 {
				require.Len(t, res.Rows, 1)
				require.Equal(t, []float64{1}, res.Rows[0].X)
			} else {
				require.Empty(t, res.Rows)
			}
		}
		require.Zero(t, w.Body.Len())
	}
}
