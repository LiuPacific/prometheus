// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo/geotest"
	v2 "github.com/prometheus/prometheus/geo/writepb/v2"
)

// The same cold volume and query surface are used on both sides. Count
// all matching scan members and materialize all selected vehicle fields.
func BenchmarkSpatialSelection(b *testing.B) {
	for _, kind := range []string{"point", "multipoint"} {
		b.Run(kind, func(b *testing.B) {
			opts := parallelOptions("wal")
			opts.MemoryBytes = 512 << 20
			opts.SeriesPages = false
			s, err := Open(b.TempDir(), opts)
			require.NoError(b, err)
			b.Cleanup(func() { require.NoError(b, s.Close()) })
			cfg := spatialCarConfig("")
			in := spatialFleet(4096, 0)
			if kind == "multipoint" {
				const n = 100000
				schema := cfg.Metrics["car"]
				schema.Geometry = kind
				cfg.Metrics["car"] = schema
				row := spatialCar("sat", 0, 0)
				row.Geometry = v2.Geometry_MULTIPOINT
				row.Offsets = []uint32{0, n}
				row.X, row.Y = make([]float64, n), make([]float64, n)
				row.PointAttrs = nil
				for i := range n {
					row.X[i], row.Y[i] = float64(i%500), float64(i/500)
				}
				in.Batches[0] = row
			}
			h, err := NewReceiver(s, cfg)
			require.NoError(b, err)
			raw, err := proto.Marshal(in)
			require.NoError(b, err)
			req, err := geotest.HTTPRequest(raw)
			require.NoError(b, err)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)
			require.Equal(b, http.StatusNoContent, w.Code, w.Body.String())
			require.NoError(b, s.Drain(b.Context()))
			ms := metricMatchers("car")
			ps := spatialArea(10, 19)
			for _, scope := range []string{"off", "latest"} {
				b.Run(scope, func(b *testing.B) {
					if scope == "latest" {
						schema := cfg.Metrics["car"]
						schema.Indexes = spatialConfig(scope)
						cfg.Metrics["car"] = schema
						require.NoError(b, h.ApplyOptions(cfg))
						awaitSpatial(b, s, "car", uint64(in.Batches[0].Count))
					}
					b.ReportAllocs()
					for b.Loop() {
						q := h.NewQuery(s.Snapshot(), DefaultQueryLimits())
						if kind == "point" {
							g, err := q.ReadFiltered(b.Context(), ms, 0, nil, ps)
							if err != nil {
								b.Fatal(err)
							}
							if len(g.Observations) != 100 {
								b.Fatalf("selected %d cars", len(g.Observations))
							}
							g.Release()
						} else {
							v, err := q.ReadProjected(b.Context(), ms, 0, nil, ps, nil, 1)
							if err != nil || len(v) != 1 || v[0].Value != 100 {
								b.Fatalf("count %v, %v", v, err)
							}
							q.ReleaseSamples(v)
						}
					}
				})
			}
		})
	}
}
