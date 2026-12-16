// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bytes"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo/geotest"
	"github.com/prometheus/prometheus/geo/writepb"
)

func TestReceiverSlowWALBackpressure(t *testing.T) {
	receiverOpts, fixture := receiverFixture()
	obs := fixture.Series[0].Observations
	third := geotest.Clone(obs[0])
	third.TimestampMs = proto.Int64(2)
	input := []*geotest.Observation{obs[0], obs[1], third} // Two members, empty scan, two members.
	var requests [][]byte
	var rows []Record
	for _, o := range input {
		msg := &geotest.Request{Series: []*geotest.Series{{Labels: fixture.Series[0].Labels, Observations: []*geotest.Observation{o}}}}
		raw, err := geotest.Marshal(msg)
		require.NoError(t, err)
		var fixture Receiver
		require.NoError(t, fixture.ApplyOptions(receiverOpts))
		batch, err := decodeV2Records(t.Context(), raw, fixture.opts, nil, nil)
		require.NoError(t, err)
		rows = append(rows, batch...)
		requests = append(requests, snappy.Encode(nil, raw))
	}
	// Stall a full one-group I and leave Q just enough capacity for either request.
	admitted := rows[1].size()
	reg := prometheus.NewPedanticRegistry()
	o := testOptions("wal")
	temp := Store{opts: o}
	require.NoError(t, temp.prepareInput(rows, nil))
	capQ := rows[0].page.bytes + inputBlockBytes(&rows[0], 1) + queuePlanBytes
	opts := StoreOptions{WALInflightGroups: 1, WriteQueueBytes: capQ, Registerer: reg}
	dir := t.TempDir()
	store, err := Open(dir, opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })

	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	store.pipeline.beforeSync = func(lsn uint64) error {
		if lsn == 1 {
			close(entered)
			<-release
		}
		return nil
	}
	handler, err := NewReceiver(store, receiverOpts)
	require.NoError(t, err)
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	t.Cleanup(unblock)
	type result struct {
		resp *http.Response
		err  error
	}
	send := func(i int) <-chan result {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL+"/api/geo/v1/write", bytes.NewReader(requests[i]))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/x-protobuf; proto="+"geoprometheus.write.v2.Request")
		req.Header.Set("Content-Encoding", "snappy")
		done := make(chan result, 1)
		go func() {
			resp, err := server.Client().Do(req)
			if err == nil {
				_, err = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
			}
			done <- result{resp, err}
		}()
		return done
	}
	response := func(done <-chan result) *http.Response {
		t.Helper()
		select {
		case got := <-done:
			require.NoError(t, got.err)
			return got.resp
		case <-time.After(5 * time.Second):
			t.Fatal("Geo HTTP write did not return")
			return nil
		}
	}
	first := send(0)
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("first request did not reach the WAL")
	}
	second := send(1)
	queueBytes := func() float64 {
		return geoMetric(t, reg, "write_queue_bytes", "geometry", "multipoint").GetGauge().GetValue()
	}
	require.Eventually(t, func() bool { return queueBytes() == float64(admitted) }, 5*time.Second, time.Millisecond)
	r := response(send(2))
	require.Equal(t, http.StatusTooManyRequests, r.StatusCode)
	require.NotEmpty(t, r.Header.Get("Retry-After"))
	require.Empty(t, r.Header.Get(AcknowledgedHeader))
	require.Equal(t, 1., geoMetric(t, reg, "write_rejected_requests_total", "reason", "store_busy").GetCounter().GetValue())
	require.Equal(t, float64(admitted), queueBytes())
	require.Empty(t, namesIn(t, store.Snapshot()))
	for _, done := range []<-chan result{first, second} {
		select {
		case <-done:
			t.Fatal("admitted HTTP write returned before WAL synchronization")
		default:
		}
	}
	unblock()
	for _, done := range []<-chan result{first, second} {
		require.NoError(t, writepb.CheckAcknowledgement(response(done), 1))
	}
	require.NoError(t, writepb.CheckAcknowledgement(response(send(2)), 1)) // Retry the rejected scan.
	require.NoError(t, writepb.CheckAcknowledgement(response(send(0)), 1)) // Retry an acknowledged scan.
	require.Zero(t, queueBytes())
	require.Equal(t, 3., geoMetric(t, reg, "write_observations_total", "geometry", "multipoint", "result", "new").GetCounter().GetValue())
	require.Equal(t, 1., geoMetric(t, reg, "write_observations_total", "geometry", "multipoint", "result", "duplicate").GetCounter().GetValue())
	require.NoError(t, store.Close())
	recovered, err := Open(dir, opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, recovered.Close()) })
	ledger, err := recovered.Snapshot().Range(t.Context(), rows[0].Series, math.MinInt64, math.MaxInt64)
	require.NoError(t, err)
	require.Len(t, ledger, len(input))
	for i, o := range input {
		require.Equal(t, o.GetTimestampMs(), ledger[i].Time)
		checkObservation(t, ledger[i], o)
	}
	t.Logf("SLOW_WAL pending=2 admitted_bytes=%d budget=%d rejected=429 without ACK; drained pending=0; rejected retry and acknowledged retry both confirmed; reopened 3 unique scans, member counts 2/0/2", admitted, opts.WriteQueueBytes)
}
