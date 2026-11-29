// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo/writepb"
	"github.com/prometheus/prometheus/util/testutil"
)

type geoTestAPI struct {
	base          string
	client        *http.Client
	recordQueries bool
}

// Geo fixtures use a fixed UTC hour on the preceding day so remote-write
// timestamps are reproducible and never rejected by the future-sample limit.
func geoFixtureTime() time.Time {
	day := time.Now().UTC().AddDate(0, 0, -1)
	return time.Date(day.Year(), day.Month(), day.Day(), 10, 0, 0, 0, time.UTC)
}

func openGeoTestAPI(t *testing.T, config, dir string) geoTestAPI {
	t.Helper()
	addr := fmt.Sprintf("127.0.0.1:%d", testutil.RandomUnprivilegedPort(t))
	api := geoTestAPI{base: "http://" + addr + "/spatial", client: &http.Client{Timeout: 8 * time.Second}}
	args := []string{"--config.file=" + config, "--geo.config.file=" + filepath.Join(dir, "geo.yml"), "--query.max-concurrency=1", "--web.listen-address=" + addr, "--web.route-prefix=/spatial", "--web.enable-lifecycle", "--web.enable-remote-write-receiver", "--web.enable-geo-receiver", "--storage.geo.path=" + filepath.Join(dir, "geo"), "--storage.tsdb.path=" + filepath.Join(dir, "tsdb")}
	stop := startGeoTestServer(t, os.Getenv("GEOPROMETHEUS_TEST_BINARY"), args, api.base, api.client)
	t.Cleanup(stop)
	return api
}

func (a geoTestAPI) request(t *testing.T, method, path string, hdr http.Header, body []byte, status int) []byte {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, a.base+path, bytes.NewReader(body))
	require.NoError(t, err)
	req.Header = hdr
	res, err := a.client.Do(req)
	require.NoError(t, err)
	defer res.Body.Close()
	raw, err := io.ReadAll(res.Body)
	require.NoError(t, err)
	if a.recordQueries && path == "/api/geo/v1/query" {
		t.Logf("GeoQuery request=%s status=%d response=%s", body, res.StatusCode, raw)
	}
	require.Equal(t, status, res.StatusCode, "%s: %s", path, raw)
	return raw
}

func (a geoTestAPI) writeProto(t *testing.T, path, message string, raw []byte) {
	t.Helper()
	hdr := http.Header{"Content-Type": {"application/x-protobuf;proto=" + message}, "Content-Encoding": {"snappy"}}
	a.request(t, http.MethodPost, path, hdr, snappy.Encode(nil, raw), http.StatusNoContent)
}

func (a geoTestAPI) writeGeo(t *testing.T, series ...*writepb.Series) {
	t.Helper()
	raw, err := proto.Marshal(&writepb.Request{Series: series})
	require.NoError(t, err)
	a.writeProto(t, "/api/geo/v1/write", "geoprometheus.write.v1.Request", raw)
}

func (a geoTestAPI) mapAt(t *testing.T, expr string, at time.Time, status int) []byte {
	t.Helper()
	body, err := json.Marshal(map[string]string{"query": expr, "time": at.UTC().Format(time.RFC3339Nano)})
	require.NoError(t, err)
	return a.request(t, http.MethodPost, "/api/geo/v1/query", http.Header{"Content-Type": {"application/json"}}, body, status)
}

type geoTestSample struct {
	Metric map[string]string
	Value  []any
}

func (a geoTestAPI) instant(t *testing.T, expr string, at time.Time) []geoTestSample {
	t.Helper()
	params := url.Values{"query": {expr}, "time": {at.UTC().Format(time.RFC3339Nano)}}
	raw := a.request(t, http.MethodGet, "/api/v1/query?"+params.Encode(), nil, nil, 200)
	return geoSamples(t, raw)
}

func (a geoTestAPI) projectInstant(t *testing.T, expr string, at time.Time) []geoTestSample {
	t.Helper()
	return geoSamples(t, a.mapAt(t, expr, at, http.StatusOK))
}

func geoSamples(t *testing.T, raw []byte) []geoTestSample {
	t.Helper()
	var reply struct {
		Data struct{ Result []geoTestSample }
	}
	require.NoError(t, json.Unmarshal(raw, &reply))
	return reply.Data.Result
}
