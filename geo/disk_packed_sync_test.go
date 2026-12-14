// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
)

type syncSample struct {
	Count uint64 `json:"count"`
	NS    int64  `json:"ns"`
}

func (s syncSample) sub(o syncSample) syncSample { return syncSample{s.Count - o.Count, s.NS - o.NS} }

type syncResult struct {
	Mode         string     `json:"mode"`
	K            int        `json:"k"`
	Series       int        `json:"series"`
	RowsPerBatch int        `json:"rows_per_batch"`
	ElapsedNS    int64      `json:"elapsed_ns"`
	FlushNS      int64      `json:"flush_ns"`
	Groups       int64      `json:"groups"`
	Batches      int64      `json:"batches"`
	Rows         int64      `json:"rows"`
	FlushFiles   syncSample `json:"flush_files"`
	FlushDirs    syncSample `json:"flush_dirs"`
	PublishFiles syncSample `json:"publish_files"`
	PublishDirs  syncSample `json:"publish_dirs"`
	WALData      syncSample `json:"wal_data"`
	WALReclaim   syncSample `json:"wal_reclaim"`
}

func syncHistogram(t *testing.T, h prometheus.Observer) syncSample {
	t.Helper()
	var m dto.Metric
	require.NoError(t, h.(prometheus.Metric).Write(&m))
	return syncSample{m.GetHistogram().GetSampleCount(), int64(math.Round(m.GetHistogram().GetSampleSum() * 1e9))}
}

// With the same Point input and batch boundaries, verify the actual file
// and directory sync counts for all supported publication group sizes.
func TestPackedPointSyncs(t *testing.T) {
	if testing.Short() {
		t.Skip("large Point sync fixture")
	}
	for _, mode := range []string{"wal", "memory"} {
		for _, k := range []int{1, 2, 4} {
			t.Run(fmt.Sprintf("%s/K%d", mode, k), func(t *testing.T) {
				checkPointSyncs(t, mode, k)
			})
		}
	}
}

func checkPointSyncs(t *testing.T, mode string, k int) {
	t.Helper()
	d, err := openTestDisk(t.TempDir(), mode, func(uint64, Record) error { return nil })
	require.NoError(t, err)
	closed := false
	defer func() {
		if !closed {
			d.close()
		}
	}()
	d.metrics = newStoreMetrics()
	dirs := map[string]syncSample{}
	d.afterDirectorySync = func(op string, elapsed time.Duration) {
		m := dirs[op]
		m.Count++
		m.NS += elapsed.Nanoseconds()
		dirs[op] = m
	}
	const batchRows, series = 30000, 25000
	labels := make([]string, series)
	for i := range labels {
		labels[i] = fmt.Sprintf("bench_point,l01=vehicle-%05d,l02=zone-%02d,l03=fleet-%03d", i, i%32, i%100)
	}
	rows := make([]residentRow, batchRows)
	native := make([]nativeObservation, batchRows)
	attrs := make([]nativeAttr, batchRows)
	records := make([]Record, batchRows)
	result := syncResult{Mode: mode, K: k, Series: series, RowsPerBatch: batchRows}
	flush := d.metrics.storageStage.WithLabelValues("flush", "fsync")
	publish := d.metrics.storageStage.WithLabelValues("publish", "fsync")
	gen := d.catalog.Generation
	start := time.Now()
	for result.Batches < 4 {
		inputs := make([]*memoryPart, max(1, k))
		for batch := range inputs {
			first := uint64(result.Rows+int64(batch*batchRows)) + 1
			for i := range rows {
				n := first + uint64(i)
				id := (n - 1) % series
				attrs[i] = nativeAttr{name: "value", bits: math.Float64bits(float64(n%1000003) / 1000)}
				native[i] = nativeObservation{point: nativePoint{x: float64(id%3600)/10 - 180, y: float64(id%1800)/10 - 90, attrs: attrs[i : i+1 : i+1]}}
				native[i].finishSizes()
				records[i] = Record{SeriesID: id + 1, Series: labels[id], Time: int64((n - 1) / series), CRS: "EPSG:4326", native: &native[i]}
				rows[i] = residentRow{n, records[i]}
			}
			if mode == "wal" {
				require.NoError(t, appendTestWAL(d, first, records))
			}
			// buildMemoryPart copies Point fields into immutable pages.
			inputs[batch] = buildMemoryPart(rows, start)
		}
		started := time.Now()
		{
			group := make([]*flushBatch, k)
			for i, p := range inputs {
				out, err := d.buildFlush([]*memoryPart{p}, 0)
				require.NoError(t, err)
				require.Len(t, out, 1)
				require.EqualValues(t, batchRows, out[0].part.Count)
				group[i] = &flushBatch{chunks: out, rows: batchRows}
			}
			require.NoError(t, d.syncFlushGroup(group))
			require.NoError(t, d.publishFlushGroup(group))
		}
		runtime.KeepAlive(inputs)
		end := time.Now()
		result.ElapsedNS = end.Sub(start).Nanoseconds()
		result.FlushNS += end.Sub(started).Nanoseconds()
		result.Groups++
		result.Batches += int64(len(inputs))
		result.Rows = result.Batches * batchRows
		require.EqualValues(t, result.Groups, d.catalog.Generation-gen)
		require.Equal(t, result.Batches, d.catalog.Count)
		result.FlushDirs = dirs["flush"]
		result.FlushFiles = syncHistogram(t, flush).sub(result.FlushDirs)
		result.PublishDirs = dirs["publish"]
		result.PublishFiles = syncHistogram(t, publish).sub(result.PublishDirs)
		result.WALData = syncHistogram(t, d.metrics.walSync)
		result.WALReclaim = dirs["wal_reclaim"]
	}
	require.EqualValues(t, 4, result.Batches)
	var committed int64
	for p, err := range d.catalog.parts(byLSN, nil) {
		require.NoError(t, err)
		require.EqualValues(t, committed+1, p.Min)
		require.EqualValues(t, batchRows, p.Count)
		committed += int64(p.Count)
		require.EqualValues(t, committed, p.Max)
		require.FileExists(t, filepath.Join(d.partDir(p), packedName))
		require.Zero(t, p.Window)
	}
	require.Equal(t, result.Rows, committed)
	rootWrites := 2 * result.Groups
	if mode == "wal" {
		rootWrites += result.Batches
	}
	require.EqualValues(t, rootWrites, result.PublishDirs.Count)
	require.EqualValues(t, rootWrites, result.PublishFiles.Count)
	{
		require.EqualValues(t, result.Groups+result.Batches, result.FlushDirs.Count)
		require.EqualValues(t, 2*result.Batches, result.FlushFiles.Count)
	}
	require.NoError(t, d.close())
	closed = true
	raw, err := json.Marshal(result)
	require.NoError(t, err)
	t.Logf("SYNC_SUMMARY %s", raw)
}

// Measure the wall time of two dirty file syncs plus the part directory.
// Keep file creation, writing and cleanup outside the measured interval.
func BenchmarkPackedPartSync(b *testing.B) {
	d, err := openTestDisk(b.TempDir(), "wal", func(uint64, Record) error { return nil })
	require.NoError(b, err)
	defer d.close()
	part := chunkPart{Name: "sync-bench"}
	dir := d.partDir(part)
	require.NoError(b, os.MkdirAll(dir, 0o700))
	data := make([]byte, 3<<20)
	for i := 0; i < len(data); i += 4096 {
		data[i] = byte(i >> 12)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		b.StopTimer()
		out := &stagedChunk{part: part}
		for i, size := range []int{len(data), len(data) / 2} {
			f, err := os.Create(filepath.Join(dir, fmt.Sprintf("file-%d", i)))
			require.NoError(b, err)
			out.files[i] = f
			_, err = f.Write(data[:size])
			require.NoError(b, err)
		}
		b.StartTimer()
		if err := out.sync(d); err != nil {
			b.Fatal(err)
		}
	}
}
