// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bytes"
	"context"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/golang/snappy"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo/writepb"
)

type receiverWriteFunc func(context.Context, []Record) error

func (f receiverWriteFunc) Write(ctx context.Context, recs []Record) error {
	return f(ctx, recs)
}

func receiverFixture() (ReceiverOptions, *writepb.Request) {
	opts := DefaultReceiverOptions()
	opts.Metrics = map[string]MetricSchema{
		"fire_hotspots": {
			Geometry: "multipoint", DefaultCRS: "OGC:CRS84",
			ObservationAttributes: map[string]string{"state": "string"},
			PointAttributes:       map[string]string{"confidence": "float64", "cluster_id": "string"},
		},
		"vehicle_position": {Geometry: "point"},
	}
	p := &writepb.Point{X: proto.Float64(0), Y: proto.Float64(0), Attrs: map[string]*writepb.Attribute{
		"confidence": {Value: &writepb.Attribute_Number{Number: 0}},
		"cluster_id": {Value: &writepb.Attribute_Text{Text: ""}},
	}}
	obs := &writepb.Observation{
		TimestampMs: proto.Int64(0),
		Geometry:    &writepb.Observation_Multipoint{Multipoint: &writepb.MultiPoint{Points: []*writepb.Point{p, p}}},
		Attrs: map[string]*writepb.Attribute{
			"state": {Value: &writepb.Attribute_Text{Text: "ok"}},
		},
	}
	emptyScan := &writepb.Observation{TimestampMs: proto.Int64(1), Geometry: &writepb.Observation_Multipoint{Multipoint: &writepb.MultiPoint{}}}
	return opts, &writepb.Request{Series: []*writepb.Series{
		{Labels: map[string]string{"region": "forest_17", "__name__": "fire_hotspots"}, Observations: []*writepb.Observation{obs, emptyScan}},
	}}
}

func receiverPost(t *testing.T, req *writepb.Request) *http.Request {
	t.Helper()
	b, err := proto.Marshal(req)
	require.NoError(t, err)
	r := httptest.NewRequest(http.MethodPost, "/api/geo/v1/write", bytes.NewReader(snappy.Encode(nil, b)))
	r.Header.Set("Content-Type", "application/x-protobuf; proto="+messageName)
	r.Header.Set("Content-Encoding", "snappy")
	return r
}

func TestReceiverCanonicalBatch(t *testing.T) {
	opts, payload := receiverFixture()
	var got []Record
	h := Receiver{store: receiverWriteFunc(func(_ context.Context, recs []Record) error { got = recs; return nil })}
	require.NoError(t, h.ApplyOptions(opts))

	obs := payload.Series[0].Observations[0]
	obs.Attrs["crs"] = &writepb.Attribute{Value: &writepb.Attribute_Text{Text: "other"}}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, receiverPost(t, payload))
	require.Equal(t, http.StatusNoContent, w.Code)
	require.Equal(t, "2", w.Header().Get(AcknowledgedHeader))
	require.Empty(t, w.Body.String())
	require.Len(t, got, 2)
	require.JSONEq(t, `{"__name__":"fire_hotspots","region":"forest_17"}`, got[0].Series)
	require.Equal(t, "other", got[0].CRS)
	require.Equal(t, "OGC:CRS84", got[1].CRS)
	for i, rec := range got {
		var decoded writepb.Observation
		require.NoError(t, proto.Unmarshal(rec.Body, &decoded))
		require.True(t, proto.Equal(payload.Series[0].Observations[i], &decoded))
	}
	original := got

	obs.ProtoReflect().SetUnknown([]byte{0x30, 0x01})
	obs.GetMultipoint().Points[0].X = proto.Float64(math.Copysign(0, -1))
	schema := opts.Metrics["fire_hotspots"]
	schema.DefaultCRS = "new"
	opts.Metrics["fire_hotspots"] = schema
	require.NoError(t, h.ApplyOptions(opts))
	w = httptest.NewRecorder()
	h.ServeHTTP(w, receiverPost(t, payload))
	require.Equal(t, http.StatusNoContent, w.Code)
	require.Equal(t, original[0].Series, got[0].Series)
	require.Equal(t, original[0].Body, got[0].Body)
	require.Equal(t, original[1].Body, got[1].Body)
	require.Equal(t, "new", got[1].CRS)
}

func TestReceiverValidationBeforeWrite(t *testing.T) {
	for _, tt := range []struct {
		name string
		mod  func(*ReceiverOptions, *writepb.Request)
		want int
	}{
		{"zero series", func(_ *ReceiverOptions, p *writepb.Request) { p.Series = nil }, 400},
		{"zero observations", func(_ *ReceiverOptions, p *writepb.Request) { p.Series[0].Observations = nil }, 400},
		{"later series invalid", func(_ *ReceiverOptions, p *writepb.Request) { p.Series = append(p.Series, &writepb.Series{}) }, 400},
		{"missing timestamp", func(_ *ReceiverOptions, p *writepb.Request) { p.Series[0].Observations[1].TimestampMs = nil }, 400},
		{"absent geometry", func(_ *ReceiverOptions, p *writepb.Request) { p.Series[0].Observations[1].Geometry = nil }, 400},
		{"wrong geometry", func(_ *ReceiverOptions, p *writepb.Request) { p.Series[0].Labels["__name__"] = "vehicle_position" }, 400},
		{"undeclared metric", func(_ *ReceiverOptions, p *writepb.Request) { delete(p.Series[0].Labels, "__name__") }, 400},
		{"missing coordinate", func(_ *ReceiverOptions, p *writepb.Request) {
			p.Series[0].Observations[0].GetMultipoint().Points[0].Y = nil
		}, 400},
		{"nonfinite coordinate", func(_ *ReceiverOptions, p *writepb.Request) {
			p.Series[0].Observations[0].GetMultipoint().Points[0].X = proto.Float64(math.Inf(1))
		}, 400},
		{"absent attribute type", func(_ *ReceiverOptions, p *writepb.Request) {
			p.Series[0].Observations[0].Attrs["crs"] = &writepb.Attribute{}
		}, 400},
		{"wrong attribute type", func(_ *ReceiverOptions, p *writepb.Request) {
			p.Series[0].Observations[0].Attrs["crs"] = &writepb.Attribute{Value: &writepb.Attribute_Number{}}
		}, 400},
		{"undeclared field", func(_ *ReceiverOptions, p *writepb.Request) {
			p.Series[0].Observations[0].Attrs["quality"] = &writepb.Attribute{Value: &writepb.Attribute_Number{}}
		}, 400},
		{"compressed bytes", func(o *ReceiverOptions, _ *writepb.Request) { o.MaxCompressedBytes = 1 }, 413},
		{"decoded bytes", func(o *ReceiverOptions, _ *writepb.Request) { o.MaxDecodedBytes = 1 }, 413},
		{"observation bytes", func(o *ReceiverOptions, _ *writepb.Request) { o.MaxObservationBytes = 1 }, 413},
		{"observation count", func(o *ReceiverOptions, _ *writepb.Request) { o.MaxObservations = 1 }, 413},
		{"member count", func(o *ReceiverOptions, _ *writepb.Request) { o.MaxMembers = 1 }, 413},
		{"decoded budget", func(o *ReceiverOptions, _ *writepb.Request) { o.DecodeBudgetBytes = 1 }, 429},
	} {
		t.Run(tt.name, func(t *testing.T) {
			opts, payload := receiverFixture()
			tt.mod(&opts, payload)
			h := Receiver{store: receiverWriteFunc(func(context.Context, []Record) error { t.Fatal("unexpected store write"); return nil })}
			require.NoError(t, h.ApplyOptions(opts))
			w := httptest.NewRecorder()
			h.ServeHTTP(w, receiverPost(t, payload))
			require.Equal(t, tt.want, w.Code, w.Body.String())
			require.Empty(t, w.Header().Get(AcknowledgedHeader))
		})
	}
}

func TestReceiverHTTPFailures(t *testing.T) {
	opts, payload := receiverFixture()
	var writeErr error
	h := Receiver{store: receiverWriteFunc(func(context.Context, []Record) error { return writeErr })}
	require.NoError(t, h.ApplyOptions(opts))
	for _, tt := range []struct {
		name, contentType, encoding string
		body                        []byte
		storeErr                    error
		want                        int
	}{
		{"json", "application/json", "snappy", nil, nil, 415},
		{"standard write", "application/x-protobuf; proto=prometheus.WriteRequest", "snappy", nil, nil, 415},
		{"missing message name", "application/x-protobuf", "snappy", nil, nil, 415},
		{"unsupported encoding", "", "gzip", nil, nil, 415},
		{"framed snappy", "", "snappy", []byte("\xff\x06\x00\x00sNaPpY"), nil, 415},
		{"corrupt block", "", "snappy", []byte{0xff}, nil, 400},
		{"corrupt protobuf", "", "snappy", snappy.Encode(nil, []byte{0xff}), nil, 400},
		{"standard payload with Geo header", "", "snappy", snappy.Encode(nil, []byte{0x0a, 0x00}), nil, 400},
		{"conflict", "", "snappy", nil, ErrConflict, 400},
		{"queue full", "", "snappy", nil, ErrBusy, 429},
		{"store item too large", "", "snappy", nil, ErrTooLarge, 413},
		{"disk unavailable", "", "snappy", nil, errors.New("disk error"), 500},
	} {
		t.Run(tt.name, func(t *testing.T) {
			writeErr = tt.storeErr
			req := receiverPost(t, payload)
			if tt.body != nil {
				req = httptest.NewRequest(http.MethodPost, req.URL.Path, bytes.NewReader(tt.body))
				req.Header.Set("Content-Type", "application/x-protobuf; proto="+messageName)
			}
			if tt.contentType != "" {
				req.Header.Set("Content-Type", tt.contentType)
			}
			req.Header.Set("Content-Encoding", tt.encoding)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)
			require.Equal(t, tt.want, w.Code)
			require.Empty(t, w.Header().Get(AcknowledgedHeader))
		})
	}
}

func TestReceiverInflightReload(t *testing.T) {
	opts, payload := receiverFixture()
	opts.DecodeConcurrency = 1
	started, finish := make(chan struct{}), make(chan struct{})
	h := Receiver{store: receiverWriteFunc(func(context.Context, []Record) error {
		close(started)
		<-finish
		return nil
	})}
	require.NoError(t, h.ApplyOptions(opts))
	first := httptest.NewRecorder()
	done := make(chan struct{})
	go func(req *http.Request) {
		defer close(done)
		h.ServeHTTP(first, req)
	}(receiverPost(t, payload))
	<-started
	require.NoError(t, h.ApplyOptions(opts))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, receiverPost(t, payload))
	require.Equal(t, 429, w.Code)
	require.Empty(t, w.Header().Get(AcknowledgedHeader))
	close(finish)
	<-done
	require.Equal(t, 204, first.Code)
}

func TestReceiverInvalidReloadKeepsPreviousSchema(t *testing.T) {
	opts, payload := receiverFixture()
	h := Receiver{store: receiverWriteFunc(func(context.Context, []Record) error { return nil })}
	require.NoError(t, h.ApplyOptions(opts))
	schema := opts.Metrics["fire_hotspots"]
	schema.ObservationAttributes["crs"] = "float64"
	require.Error(t, h.ApplyOptions(opts))
	// The caller's mutations must not modify the installed options.
	payload.Series[0].Observations[0].Attrs["crs"] = &writepb.Attribute{Value: &writepb.Attribute_Text{Text: "example"}}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, receiverPost(t, payload))
	require.Equal(t, http.StatusNoContent, w.Code)
}

func TestReceiverChunkedCompressedLimit(t *testing.T) {
	opts, payload := receiverFixture()
	opts.MaxCompressedBytes = 2
	h := Receiver{store: receiverWriteFunc(func(context.Context, []Record) error {
		t.Fatal("unexpected store write")
		return nil
	})}
	require.NoError(t, h.ApplyOptions(opts))
	req := receiverPost(t, payload)
	req.ContentLength = -1
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	require.Equal(t, http.StatusRequestEntityTooLarge, w.Code)
	require.Empty(t, w.Header().Get(AcknowledgedHeader))
}

func TestReceiverConflictWithinPacket(t *testing.T) {
	opts, payload := receiverFixture()
	h := Receiver{store: receiverWriteFunc(func(context.Context, []Record) error { return nil })}
	require.NoError(t, h.ApplyOptions(opts))
	retry := proto.CloneOf(payload.Series[0])
	payload.Series = append(payload.Series, retry)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, receiverPost(t, payload))
	require.Equal(t, 204, w.Code)
	require.Equal(t, "4", w.Header().Get(AcknowledgedHeader))

	retry.Observations[0].GetMultipoint().Points[0].X = proto.Float64(12.5)
	h.store = receiverWriteFunc(func(context.Context, []Record) error {
		t.Fatal("a conflict within a request must be caught before storage")
		return nil
	})
	w = httptest.NewRecorder()
	h.ServeHTTP(w, receiverPost(t, payload))
	require.Equal(t, http.StatusBadRequest, w.Code)
	require.Contains(t, w.Body.String(), ErrConflict.Error())
	require.Empty(t, w.Header().Get(AcknowledgedHeader))
}
