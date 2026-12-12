// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo/writepb"
)

func TestWALPipelineHTTPMixedGeometry(t *testing.T) {
	const (
		crashPath = "GEO_WAL_PIPELINE_HTTP_CRASH_DIR"
		crashExit = 57
	)
	dir, child := os.LookupEnv(crashPath)
	if !child {
		dir = t.TempDir()
	}
	opts := DefaultStoreOptions()
	opts.WALWriters = 4
	opts.GroupBytes = 4 << 10
	opts.FlushInterval = time.Hour
	reg := prometheus.NewPedanticRegistry()
	opts.Registerer = reg

	cfg, _ := receiverFixture()
	cfg.DecodeConcurrency = 8
	input := make([]*writepb.Request, cfg.DecodeConcurrency)
	for id := range input {
		_, req := receiverFixture()
		scan := req.Series[0]
		scan.Labels["region"] = strconv.Itoa(id)
		// Retain the fixture's duplicate members, zero and empty attributes, and empty scan.
		typical := scan.Observations[0].GetMultipoint()
		large := &writepb.MultiPoint{}
		for j := range 4096 {
			p := &writepb.Point{X: proto.Float64(float64(id)), Y: proto.Float64(float64(j))}
			large.Points = append(large.Points, p)
			if len(typical.Points) < 128 {
				typical.Points = append(typical.Points, p)
			}
		}
		require.Greater(t, proto.Size(large), opts.GroupBytes)
		scan.Observations = append(scan.Observations, &writepb.Observation{
			TimestampMs: proto.Int64(2),
			Geometry:    &writepb.Observation_Multipoint{Multipoint: large},
		})
		point := vehicleSeries(1, float64(id))
		point.Labels["vehicle"] = strconv.Itoa(id)
		req.Series = append(req.Series, point)
		input[id] = req
	}

	check := func(view View) {
		t.Helper()
		require.Len(t, namesIn(t, view), 2*len(input))
		for _, req := range input {
			for _, series := range req.Series {
				key, err := json.Marshal(series.Labels)
				require.NoError(t, err)
				rows, err := view.Range(t.Context(), string(key), 0, 2)
				require.NoError(t, err)
				require.Len(t, rows, len(series.Observations))
				for i, want := range series.Observations {
					require.Equal(t, rows[0].SeriesID, rows[i].SeriesID)
					require.Equal(t, cfg.Metrics[series.Labels["__name__"]].DefaultCRS, rows[i].CRS)
					var got writepb.Observation
					require.NoError(t, proto.Unmarshal(rows[i].Body, &got))
					require.True(t, proto.Equal(want, &got), "changed observation %s at %d", key, want.GetTimestampMs())
				}
			}
		}
	}

	s, err := Open(dir, opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	h, err := NewReceiver(s, cfg)
	require.NoError(t, err)
	before := s.Snapshot()
	start := make(chan struct{})
	done := make(chan *httptest.ResponseRecorder, len(input))
	for _, req := range input {
		post := receiverPost(t, req)
		go func() {
			w := httptest.NewRecorder()
			<-start
			h.ServeHTTP(w, post)
			done <- w
		}()
	}
	close(start)
	for range input {
		w := <-done
		require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())
		require.Equal(t, "4", w.Header().Get(AcknowledgedHeader))
	}
	if child {
		// Exit immediately after the final HTTP acknowledgment, without draining the Head.
		os.Exit(crashExit)
	}
	require.Empty(t, namesIn(t, before))
	check(s.Snapshot())
	var syncs float64
	for id := range opts.WALWriters {
		n := geoMetric(t, reg, "wal_writer_syncs_total", "writer", strconv.Itoa(id)).GetCounter().GetValue()
		require.Positive(t, n)
		syncs += n
	}
	require.EqualValues(t, syncs, geoMetric(t, reg, "wal_sync_duration_seconds").GetHistogram().GetSampleCount())
	require.EqualValues(t, 4*len(input), geoMetric(t, reg, "wal_group_observations").GetHistogram().GetSampleSum())

	// An exact retry must not append frames. Conflicting final coordinates must not replace the original.
	w := httptest.NewRecorder()
	h.ServeHTTP(w, receiverPost(t, input[0]))
	require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())
	require.Equal(t, "4", w.Header().Get(AcknowledgedHeader))
	for _, series := range input[0].Series {
		changed := proto.CloneOf(series)
		last := changed.Observations[len(changed.Observations)-1]
		if scan := last.GetMultipoint(); scan != nil {
			scan.Points[len(scan.Points)-1].X = proto.Float64(-1)
		} else {
			last.GetPoint().X = proto.Float64(-1)
		}
		postStoreObservations(t, h, changed, http.StatusBadRequest)
	}
	require.EqualValues(t, syncs, geoMetric(t, reg, "wal_sync_duration_seconds").GetHistogram().GetSampleCount())
	require.NoError(t, s.Close())

	for _, mode := range []string{"memory", "wal"} {
		opts.Durability = mode
		reopened, err := Open(dir, opts)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, reopened.Close()) })
		check(reopened.Snapshot())
		require.NoError(t, reopened.Close())
	}

	crashDir := t.TempDir()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestWALPipelineHTTPMixedGeometry$")
	cmd.Env = append(os.Environ(), crashPath+"="+crashDir)
	output, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit, "%s", output)
	require.Equal(t, crashExit, exit.ExitCode(), "%s", output)
	blocks, err := os.ReadDir(filepath.Join(crashDir, "blocks"))
	require.NoError(t, err)
	require.Empty(t, blocks, "all acknowledged rows must be recovered from WAL alone")
	recovered, err := Open(crashDir, opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, recovered.Close()) })
	check(recovered.Snapshot())
}
