// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geoapi

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/model"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo"
	"github.com/prometheus/prometheus/geo/expr"
	"github.com/prometheus/prometheus/geo/geotest"
	"github.com/prometheus/prometheus/geo/queryservice"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
)

func BenchmarkFireFilterCount(b *testing.B) {
	const query = `geo_count(geo_attr_ge(geo_tsdb(fire_hotspots), "confidence", 0.9))`
	at := time.Unix(1000, 0).UTC()
	for _, tier := range []string{"hot", "disk"} {
		for _, n := range []int{16, 128, 1024} {
			b.Run(fmt.Sprintf("%s/members=%d", tier, n), func(b *testing.B) {
				reg := prometheus.NewRegistry()
				storeOpts := geo.DefaultStoreOptions()
				storeOpts.Durability = "memory"
				storeOpts.ActiveMaxAge = time.Hour
				storeOpts.FlushInterval = time.Hour
				storeOpts.Registerer = reg
				dir := b.TempDir()
				store, err := geo.Open(dir, storeOpts)
				require.NoError(b, err)
				b.Cleanup(func() { require.NoError(b, store.Close()) })

				age := model.Duration(5 * time.Minute)
				opts := geo.DefaultReceiverOptions()
				opts.Metrics = map[string]geo.MetricSchema{
					"fire_hotspots": {
						Geometry: "multipoint", MaxAge: &age, DefaultCRS: "OGC:CRS84",
						PointAttributes: map[string]string{"confidence": "float64"},
					},
				}
				receiver, err := geo.NewReceiver(store, opts)
				require.NoError(b, err)
				points := make([]*geotest.Point, n)
				for i := range points {
					confidence := 0.6
					if i%2 == 0 {
						confidence = 0.95
					}
					points[i] = &geotest.Point{
						X: proto.Float64(float64(i % 180)), Y: proto.Float64(10),
						Attrs: map[string]*geotest.Attribute{"confidence": {Value: &geotest.NumberValue{Number: confidence}}},
					}
				}
				scan := &geotest.Observation{
					TimestampMs: proto.Int64(at.UnixMilli()),
					Geometry:    &geotest.ScanGeometry{Multipoint: &geotest.MultiPoint{Points: points}},
				}
				wire, err := geotest.Marshal(&geotest.Request{Series: []*geotest.Series{{
					Labels:       map[string]string{"__name__": "fire_hotspots", "region": "forest"},
					Observations: []*geotest.Observation{scan},
				}}})
				require.NoError(b, err)
				request := httptest.NewRequestWithContext(b.Context(), http.MethodPost, "/api/geo/v1/write", bytes.NewReader(snappy.Encode(nil, wire)))
				request.Header.Set("Content-Type", "application/x-protobuf; proto=geoprometheus.write.v2.Request")
				request.Header.Set("Content-Encoding", "snappy")
				writeResponse := httptest.NewRecorder()
				receiver.ServeHTTP(writeResponse, request)
				require.Equal(b, http.StatusNoContent, writeResponse.Code, writeResponse.Body.String())

				// Closing in memory mode drains the record to a part. Reopening clears the resident cache.
				if tier == "disk" {
					require.NoError(b, store.Close())
					reopened, err := geo.Open(dir, storeOpts)
					require.NoError(b, err)
					store = reopened
				}
				verifyTier := func() {
					b.Helper()
					// Packed parts use store-prefixed directories and column files for both geometries.
					for _, pattern := range []string{"part.idx", "columns-*"} {
						files, err := filepath.Glob(filepath.Join(dir, "blocks", "*", pattern))
						require.NoError(b, err)
						if tier == "disk" {
							require.NotEmpty(b, files, "missing %s for the reopened scan", pattern)
						} else {
							require.Empty(b, files, "hot scan must still be in memory")
						}
					}
				}
				verifyTier()
				engine := promql.NewEngine(promql.EngineOpts{MaxSamples: 10000, Timeout: time.Minute})
				b.Cleanup(func() { require.NoError(b, engine.Close()) })
				service := queryservice.NewService(expr.NewParser(parser.Options{}), engine, nil, func() *geo.Query {
					return geo.NewQuery(store.Snapshot(), receiver.QuerySchemas(), geo.DefaultQueryLimits())
				}, func() queryservice.Limits { return queryservice.Limits{MaxSamples: 10000, Timeout: time.Minute} })
				handler := NewQueryHandler(service, 1)
				warm := mixedRequest(b.Context(), handler, query, at)
				require.Equal(b, http.StatusOK, warm.Code, warm.Body.String())
				want := fmt.Sprintf(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"region":"forest"},"value":[1000,"%d"]}]}}`, n/2)
				require.JSONEq(b, want, warm.Body.String())
				expectedBody := warm.Body.Bytes()
				b.ReportAllocs()
				for b.Loop() {
					resp := mixedRequest(b.Context(), handler, query, at)
					if resp.Code != http.StatusOK || !bytes.Equal(resp.Body.Bytes(), expectedBody) {
						b.Fatalf("unexpected response %d: %s", resp.Code, resp.Body.Bytes())
					}
				}
				verifyTier()
				// One raw member and one predicate check are charged for each point, including the warmup.
				families, err := reg.Gather()
				require.NoError(b, err)
				var charges float64
				for _, f := range families {
					if f.GetName() == "prometheus_geo_query_members_total" {
						for _, m := range f.GetMetric() {
							charges += m.GetCounter().GetValue()
						}
					}
				}
				charges /= float64(b.N + 1)
				require.Equal(b, float64(2*n), charges)
				b.ReportMetric(charges, "member-charges/op")
				b.ReportMetric(float64(n/2), "hits/op")
			})
		}
	}
}
