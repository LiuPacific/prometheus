// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package v2_test

import (
	"bytes"
	"fmt"
	"net/http"
	"testing"

	"github.com/golang/snappy"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	v2 "github.com/prometheus/prometheus/geo/writepb/v2"
)

func ExampleRequest() {
	data := &v2.Request{Batches: []*v2.Batch{{
		Metric: "weather_scan", Geometry: v2.Geometry_MULTIPOINT,
		Count: 2, SeriesCount: 2, Labels: []*v2.Column{v2.Strings("id", []string{"A", "B"})},
		Series: []uint32{0, 1}, TimestampMs: proto.Int64(1700000000000),
		Offsets: []uint32{0, 3, 5}, X: []float64{1, 2, 3, 4, 5}, Y: []float64{3, 2, 1, 4, 5},
		// The second member has no temperature, the third reports zero.
		// Neither member of the second scan has a temperature.
		PointAttrs: []*v2.Column{v2.Numbers("temperature", []float64{25.3, 0}).At(5, []uint32{0, 2})},
	}}}
	raw, err := proto.Marshal(data)
	if err != nil {
		panic(err)
	}
	req, err := http.NewRequest(http.MethodPost, "http://localhost:9090/api/geo/v1/write", bytes.NewReader(snappy.Encode(nil, raw)))
	if err != nil {
		panic(err)
	}
	req.Header.Set("Content-Type", v2.ContentType)
	req.Header.Set("Content-Encoding", "snappy")
	fmt.Println(req.Header.Get("Content-Type"))
	// Output: application/x-protobuf;proto=geoprometheus.write.v2.Request
}

func TestColumnEncoding(t *testing.T) {
	require.Equal(t, v2.MessageName, string((&v2.Request{}).ProtoReflect().Descriptor().FullName()))
	for _, tc := range []struct {
		name      string
		length    int
		positions []uint32
		encoding  v2.Encoding
		bitmap    []byte
	}{
		{"all missing", 100, nil, v2.Encoding_DENSE, nil},
		{"all present", 3, []uint32{0, 1, 2}, v2.Encoding_DENSE, nil},
		{"bitmap", 9, []uint32{0, 2, 8}, v2.Encoding_BITMAP, []byte{5, 1}},
		{"equal bytes", 32, []uint32{31}, v2.Encoding_BITMAP, []byte{0, 0, 0, 128}},
		{"indices", 33, []uint32{32}, v2.Encoding_POSITIONS, nil},
		{"preserve invalid positions", 2, []uint32{1, 1}, v2.Encoding_POSITIONS, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := v2.Numbers("value", make([]float64, len(tc.positions))).At(tc.length, tc.positions)
			require.Equal(t, tc.encoding, c.Encoding)
			require.Equal(t, tc.bitmap, c.Bitmap)
			if c.Encoding == v2.Encoding_POSITIONS {
				require.Equal(t, tc.positions, c.Positions)
			} else {
				require.Nil(t, c.Positions)
			}
			require.Len(t, c.Numbers, len(tc.positions))
		})
	}
	c := v2.Strings("status", []string{"", "雪", ""})
	require.Equal(t, []uint32{0, 0, 3, 3}, c.ByteOffsets)
	require.Equal(t, []byte("雪"), c.Text)
}
