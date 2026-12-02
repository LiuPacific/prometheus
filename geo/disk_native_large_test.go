// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"net/http"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo/writepb"
)

func TestCheckpointOversizedNativeProperties(t *testing.T) {
	opts := DefaultStoreOptions()
	opts.Durability = "memory"
	opts.FlushInterval = time.Hour
	opts.Registerer = prometheus.NewRegistry()
	dir := t.TempDir()
	s, err := Open(dir, opts)
	require.NoError(t, err)
	cfg, req := receiverFixture()
	schema := cfg.Metrics["vehicle_position"]
	schema.PointAttributes = map[string]string{"note": "string"}
	cfg.Metrics["vehicle_position"] = schema
	h, err := NewReceiver(s, cfg)
	require.NoError(t, err)
	text := strings.Repeat("01234567", (6<<20)/8)
	large := &writepb.Attribute{Value: &writepb.Attribute_Text{Text: text}}
	scan := req.Series[0]
	scan.Observations = scan.Observations[:1]
	members := scan.Observations[0].GetMultipoint()
	members.Points = members.Points[:1]
	members.Points[0].Attrs["cluster_id"] = large
	point := vehicleSeries(42, 3)
	point.Observations[0].GetPoint().Attrs = map[string]*writepb.Attribute{"note": large}
	postStoreObservations(t, h, scan, http.StatusNoContent)
	postStoreObservations(t, h, point, http.StatusNoContent)
	opaque := Record{Series: "opaque", Time: 7, Body: bytes.Repeat([]byte{0xff}, 6<<20), CRS: text}
	require.NoError(t, s.Write(t.Context(), []Record{opaque}))
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	require.NoError(t, s.Close())
	runtime.ReadMemStats(&after)
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(4<<20))
	require.Zero(t, testutil.ToFloat64(s.metrics.checkpointSpill))
	raw := 16 + diskAttrsSize([]nativeAttr{{name: "cluster_id", isText: true, text: text}, {name: "confidence"}})
	require.EqualValues(t, raw+snappy.MaxEncodedLen(raw), testutil.ToFloat64(s.metrics.spilledPages))
	require.GreaterOrEqual(t, testutil.ToFloat64(s.metrics.streamedRows), float64(18<<20))
	opts.Durability = "wal"
	s, err = Open(dir, opts)
	require.NoError(t, err)
	defer func() { require.NoError(t, s.Close()) }()
	for name, series := range map[string]*writepb.Series{vehicleLabels: point, `{"__name__":"fire_hotspots","region":"forest_17"}`: scan} {
		obs := series.Observations[0]
		ts := obs.GetTimestampMs()
		rows, err := s.Snapshot().Range(t.Context(), name, ts, ts)
		require.NoError(t, err)
		require.Len(t, rows, 1)
		want, err := proto.MarshalOptions{Deterministic: true}.Marshal(obs)
		require.NoError(t, err)
		require.True(t, bytes.Equal(want, rows[0].Body))
	}
	rows, err := s.Snapshot().Range(t.Context(), opaque.Series, 7, 7)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.True(t, bytes.Equal(opaque.Body, rows[0].Body))
	require.Equal(t, opaque.CRS, rows[0].CRS)
}

func TestOversizedPageReleasesScratchOnWriteError(t *testing.T) {
	w := nativePartWriter{dir: t.TempDir(), bufferLimit: 256, metrics: newStoreMetrics()}
	page := []nativePoint{{x: 1, y: 2, attrs: []nativeAttr{{name: "large", text: strings.Repeat("x", 6<<20), isText: true}}}}
	raw := 16 + diskAttrsSize(page[0].attrs)
	size := raw + snappy.MaxEncodedLen(raw)
	failure := errors.New("write failed")
	err := w.oversizedScanPage(page, raw, func([]byte) error {
		require.EqualValues(t, size, testutil.ToFloat64(w.metrics.checkpointSpill))
		return failure
	})
	require.ErrorIs(t, err, failure)
	require.Zero(t, testutil.ToFloat64(w.metrics.checkpointSpill))
	require.Zero(t, cap(w.scratch)+cap(w.compressed)+cap(w.row))
	files, err := os.ReadDir(w.dir)
	require.NoError(t, err)
	require.Empty(t, files)
}

func TestLargeNativeWALStreamFrame(t *testing.T) {
	big := strings.Repeat("large!", 1<<20)
	attrs := []nativeAttr{{name: "first", bits: 0x7ff8000000001234}, {name: "large", isText: true, text: big}}
	p := nativePoint{x: 1.125, y: -3, attrs: attrs}
	for _, o := range []*nativeObservation{{point: p}, {scan: true, attrs: []nativeAttr{{name: "source", isText: true}}, members: []nativePoint{p, {x: 1.125, y: -3}}}} {
		o.finishSizes()
		row := Record{SeriesID: 1, Series: "labels", Time: -127, CRS: "EPSG:4326", native: o}
		for _, test := range []struct {
			version string
			lsn     uint64
		}{{"GWL2", 1}, {"GWL3", 1}, {"GWL3", 2}} {
			encoded := func(r Record) []byte {
				var out bytes.Buffer
				w := bufio.NewWriterSize(&out, 256)
				n, err := writeWALFrame(w, test.lsn, r, test.version, 256)
				require.NoError(t, err)
				require.NoError(t, w.Flush())
				require.Equal(t, out.Len(), n)
				return out.Bytes()
			}
			old := row
			old.Body, _ = recordBody(row)
			old.native = nil
			require.True(t, bytes.Equal(encoded(old), encoded(row)))
		}
		w := bufio.NewWriterSize(io.Discard, 256)
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		_, err := writeWALFrame(w, 1, row, "GWL3", 256)
		require.NoError(t, err)
		require.NoError(t, w.Flush())
		runtime.ReadMemStats(&after)
		require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(2<<20))
	}
}

func TestLargeWALObservationCrashRecovery(t *testing.T) {
	cfg, req := receiverFixture()
	scan := req.Series[0]
	scan.Observations = scan.Observations[:1]
	members := scan.Observations[0].GetMultipoint()
	members.Points = members.Points[:1]
	members.Points[0].Attrs["cluster_id"] = &writepb.Attribute{Value: &writepb.Attribute_Text{Text: strings.Repeat("large!", 1<<20)}}
	opts := DefaultStoreOptions()
	opts.FlushInterval = time.Hour
	opts.HeadBytes = 128 << 20
	if dir := os.Getenv("GEO_LARGE_WAL_CRASH_DIR"); dir != "" {
		s, err := Open(dir, opts)
		require.NoError(t, err)
		h, err := NewReceiver(s, cfg)
		require.NoError(t, err)
		postStoreObservations(t, h, scan, http.StatusNoContent)
		require.Zero(t, s.log.sealedLSN())
		os.Exit(73)
	}
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestLargeWALObservationCrashRecovery$")
	cmd.Env = append(os.Environ(), "GEO_LARGE_WAL_CRASH_DIR="+dir)
	output, err := cmd.CombinedOutput()
	var stopped *exec.ExitError
	require.ErrorAs(t, err, &stopped, string(output))
	require.Equal(t, 73, stopped.ExitCode(), string(output))
	opts.Durability = "memory"
	s, err := Open(dir, opts)
	require.NoError(t, err)
	defer func() { require.NoError(t, s.Close()) }()
	rows, err := s.Snapshot().Range(t.Context(), `{"__name__":"fire_hotspots","region":"forest_17"}`, 0, 0)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	want, err := proto.MarshalOptions{Deterministic: true}.Marshal(scan.Observations[0])
	require.NoError(t, err)
	require.True(t, bytes.Equal(want, rows[0].Body))
	h, err := NewReceiver(s, cfg)
	require.NoError(t, err)
	postStoreObservations(t, h, scan, http.StatusNoContent)
	require.EqualValues(t, 1, s.Snapshot().lsn)
}
