// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/prompb"
)

// Compare public query results for a remote-only series and a local series
// which switches type inside the window, generating native annotations.
func TestGeoNativeHTTPParity(t *testing.T) {
	at := geoFixtureTime()
	const metric = "geo_temperature_celsius"
	var reads atomic.Int64
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, err := io.ReadAll(r.Body)
		if err == nil {
			data, err = snappy.Decode(nil, data)
		}
		var request prompb.ReadRequest
		if err == nil {
			err = request.Unmarshal(data)
		}
		if err != nil || len(request.Queries) != 1 {
			http.Error(w, "expected one remote read query", http.StatusBadRequest)
			return
		}
		reads.Add(1)
		result := &prompb.QueryResult{}
		for _, m := range request.Queries[0].Matchers {
			if m.Name == "__name__" && m.Value == metric {
				result.Timeseries = []*prompb.TimeSeries{{
					Labels:  []prompb.Label{{Name: "__name__", Value: metric}, {Name: "job", Value: "remote"}},
					Samples: []prompb.Sample{{Timestamp: at.Add(-time.Second).UnixMilli(), Value: 7}},
				}}
			}
		}
		raw, err := (&prompb.ReadResponse{Results: []*prompb.QueryResult{result}}).Marshal()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.Header().Set("Content-Encoding", "snappy")
		_, _ = w.Write(snappy.Encode(nil, raw))
	}))
	defer remote.Close()
	dir := t.TempDir()
	cfg := filepath.Join(dir, "prometheus.yml")
	require.NoError(t, os.WriteFile(cfg, fmt.Appendf(nil, "remote_read:\n  - url: %s\n    read_recent: true\n", remote.URL), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "geo.yml"), []byte("metrics: {vehicle_position: {geometry: point}}\n"), 0o600))
	api := openGeoTestAPI(t, cfg, dir)

	const local = "local_mixed"
	ls := []prompb.Label{{Name: "__name__", Value: local}}
	for _, series := range []prompb.TimeSeries{
		{Labels: ls, Samples: []prompb.Sample{{Timestamp: at.Add(-time.Second).UnixMilli(), Value: 7}}},
		{Labels: ls, Histograms: []prompb.Histogram{prompb.FromIntHistogram(at.UnixMilli(), &histogram.Histogram{Count: 2, ZeroCount: 2})}},
	} {
		data, err := (&prompb.WriteRequest{Timeseries: []prompb.TimeSeries{series}}).Marshal()
		require.NoError(t, err)
		api.writeProto(t, "/api/v1/write", "prometheus.WriteRequest", data)
	}

	for _, tc := range []struct {
		expr, field string
		ranged      bool
		code        int
	}{
		{metric, "remote", false, 200},
		{metric, "remote", true, 200},
		{local, "histogram", false, 200},
		{local, "histograms", true, 200},
		{"1 / 0", "+Inf", false, 200},
		{"0 / 0", "NaN", false, 200},
		{`"geo_count"`, "string", false, 200},
		{"absent_metric", "result", false, 200},
		{metric + "[5m]", "matrix", false, 200},
		{"sum by (job) (up)", "vector", false, 200},
		{"avg_over_time(" + local + "[5m])", "warnings", false, 200},
		{"min_over_time(" + local + "[5m])", "infos", false, 200},
		{"sum(", "bad_data", false, 400},
	} {
		t.Run(fmt.Sprintf("%s/range=%t", tc.expr, tc.ranged), func(t *testing.T) {
			values := url.Values{"query": {tc.expr}}
			body := map[string]string{"query": tc.expr}
			endpoint := "/api/v1/query"
			if tc.ranged {
				endpoint += "_range"
				body["start"] = at.Add(-time.Second).Format(time.RFC3339)
				body["end"] = at.Format(time.RFC3339)
				body["step"] = "1s"
			} else {
				body["time"] = at.Format(time.RFC3339)
			}
			for k, v := range body {
				values.Set(k, v)
			}
			native := api.request(t, http.MethodGet, endpoint+"?"+values.Encode(), nil, nil, tc.code)
			raw, err := json.Marshal(body)
			require.NoError(t, err)
			got := api.request(t, http.MethodPost, "/api/geo/v1/query", http.Header{"Content-Type": {"application/json"}}, raw, tc.code)
			if tc.code == http.StatusOK {
				require.JSONEq(t, string(native), string(got))
			}
			require.Contains(t, string(got), tc.field)
		})
	}
	n := reads.Load()
	require.Positive(t, n)
	api.mapAt(t, "geo_latest(vehicle_position,1m)", at, http.StatusOK)
	require.Equal(t, n, reads.Load(), "pure geometry opened the ordinary remote reader")
}
