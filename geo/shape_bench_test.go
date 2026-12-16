// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo/geotest"
	v2 "github.com/prometheus/prometheus/geo/writepb/v2"
)

// Exercise the multi-page reader independently of the optional covering
// index. Seed once, close the online buffers, then read a fresh snapshot
// and serialize every vertex on each iteration.
func BenchmarkShapeHistory(b *testing.B) {
	for _, n := range []int{257, 4096, 100000} {
		for _, kind := range []byte{lineBody, polygonBody} {
			name := geometryConfigs[kind]
			b.Run(fmt.Sprintf("%s/%d", name, n), func(b *testing.B) {
				opts := parallelOptions("wal")
				opts.SeriesPages = false
				opts.MemoryBytes = 256 << 20
				store, err := Open(b.TempDir(), opts)
				require.NoError(b, err)
				b.Cleanup(func() { require.NoError(b, store.Close()) })
				cfg, _ := shapeFixture()
				h, err := NewReceiver(store, cfg)
				require.NoError(b, err)
				path := horizontalPath(n)
				if kind == polygonBody {
					path = longRing(n)
				}
				input := pathBatch(kind, path)
				wire, err := proto.Marshal(&v2.Request{Batches: []*v2.Batch{input}})
				require.NoError(b, err)
				req, err := geotest.HTTPRequest(wire)
				require.NoError(b, err)
				response := httptest.NewRecorder()
				h.ServeHTTP(response, req)
				require.Equal(b, http.StatusNoContent, response.Code, response.Body.String())
				ctx := b.Context()
				require.NoError(b, store.Drain(ctx))
				sel, at, age := metricMatchers(name), input.GetTimestampMs(), proto.Int64(0)
				limits := DefaultQueryLimits()
				var buf LookupBuffer
				b.ReportAllocs()
				b.SetBytes(int64(n) * 16)
				for b.Loop() {
					q := h.NewQuery(store.Snapshot(), limits)
					r, err := q.LookupJSON(ctx, sel, at, age, &buf)
					if err != nil {
						b.Fatal(err)
					}
					written, err := r.WriteTo(io.Discard)
					r.Release()
					if err != nil || written < int64(5*n) {
						b.Fatalf("incomplete geometry: %d bytes, %v", written, err)
					}
				}
			})
		}
	}
}
