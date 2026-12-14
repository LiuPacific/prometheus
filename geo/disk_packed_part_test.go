// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bytes"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func buildPackedTestChunks(t *testing.T, d *chunkDisk, inputs []*memoryPart, current int64) []*stagedChunk {
	t.Helper()
	chunks, err := d.buildFlush(inputs, current)
	require.NoError(t, err)
	for _, b := range chunks {
		t.Cleanup(b.close)
	}
	return chunks
}

func packedTestGroup(chunks []*stagedChunk) *flushBatch {
	b := &flushBatch{chunks: chunks}
	for _, ch := range chunks {
		b.rows += int(ch.part.Count)
	}
	return b
}

func publishPackedTestChunks(t *testing.T, d *chunkDisk, chunks []*stagedChunk) {
	t.Helper()
	group := []*flushBatch{packedTestGroup(chunks)}
	require.NoError(t, d.syncFlushGroup(group))
	for _, b := range chunks {
		require.Nil(t, b.files[0])
		require.Nil(t, b.files[1])
	}
	require.NoError(t, d.publishFlushGroup(group))
}

func TestPackedFlushSyncCount(t *testing.T) {
	for _, mode := range []string{"memory", "wal"} {
		for _, group := range []int{0, 1, 2, 4} {
			t.Run(fmt.Sprintf("%s/group-%d", mode, group), func(t *testing.T) {
				dir := t.TempDir()
				noop := func(uint64, Record) error { return nil }
				d, err := openTestDisk(dir, mode, noop)
				require.NoError(t, err)
				const batches = 4
				var rows []residentRow
				var records []Record
				var parts []*memoryPart
				for i := range batches {
					batch := columnPartRows()
					for j := range batch {
						r := &batch[j]
						r.lsn += uint64(len(rows))
						r.record.Time += int64(i * 10)
						r.record.native.finishSizes()
						records = append(records, r.record)
					}
					rows = append(rows, batch...)
					parts = append(parts, buildMemoryPart(batch, time.Now()))
				}
				if mode == "wal" {
					require.NoError(t, appendTestWAL(d, 1, records))
					require.NoError(t, sealTestWAL(d))
				}
				d.metrics = newStoreMetrics()
				generation := d.catalog.Generation
				var wantFlush, wantPublish int
				if group == 0 {
					for _, p := range parts {
						require.NoError(t, flushTestParts(d, []*memoryPart{p}, 0))
					}
					wantFlush, wantPublish = 4*batches, 4*batches
				} else {
					var waiting []*flushBatch
					for _, p := range parts {
						batch := buildPackedTestChunks(t, d, []*memoryPart{p}, 0)
						require.Len(t, batch, 1)
						names, err := os.ReadDir(d.partDir(batch[0].part))
						require.NoError(t, err)
						require.Len(t, names, 2)
						require.FileExists(t, filepath.Join(d.partDir(batch[0].part), packedName))
						waiting = append(waiting, packedTestGroup(batch))
						if len(waiting) == group {
							require.NoError(t, d.syncFlushGroup(waiting))
							require.NoError(t, d.publishFlushGroup(waiting))
							waiting = nil
						}
					}
					wantFlush, wantPublish = 3*batches+batches/group, 4*batches/group
				}
				require.EqualValues(t, wantPublish/4, d.catalog.Generation-generation)
				for op, want := range map[string]int{"flush": wantFlush, "publish": wantPublish} {
					h := geoMetric(t, d.metrics.registry, "storage_stage_duration_seconds", "operation", op, "stage", "fsync").GetHistogram()
					require.EqualValues(t, want, h.GetSampleCount(), op)
					t.Logf("%s syncs=%d elapsed=%s batches=%d rows=%d generations=%d", op, h.GetSampleCount(), time.Duration(h.GetSampleSum()*1e9), batches, len(rows), d.catalog.Generation-generation)
				}
				checkParallelRows(t, d, rows)
				require.NoError(t, d.close())
				d, err = openTestDisk(dir, mode, noop)
				require.NoError(t, err)
				checkParallelRows(t, d, rows)
				require.NoError(t, d.close())
			})
		}
	}
}

func TestPackedFlushWindowsCoverageAndRecovery(t *testing.T) {
	dir := t.TempDir()
	noop := func(uint64, Record) error { return nil }
	d, err := openTestDisk(dir, "wal", noop)
	require.NoError(t, err)
	rows := columnPartRows()
	var records []Record
	for i := range rows {
		rows[i].record.Time += int64(i%3-1) * geoWindowWidth
		rows[i].record.native.finishSizes()
		records = append(records, rows[i].record)
	}
	require.NoError(t, appendTestWAL(d, 1, records))
	require.NoError(t, sealTestWAL(d))
	chunks := buildPackedTestChunks(t, d, []*memoryPart{buildMemoryPart(rows[3:], time.Now()), nil, buildMemoryPart(rows[:3], time.Now())}, 1)
	require.Len(t, chunks, 3)
	for i, b := range chunks {
		var lsns []uint64
		require.NoError(t, b.eachLSN(d, func(n uint64) error { lsns = append(lsns, n); return nil }))
		require.Equal(t, []uint64{uint64(i + 1), uint64(i + 4)}, lsns)
		require.EqualValues(t, i-1, b.part.Window)
	}
	require.Zero(t, d.sealedLSN())
	publishPackedTestChunks(t, d, chunks)
	require.EqualValues(t, len(records), d.sealedLSN())
	require.EqualValues(t, 2, d.catalog.Tail)
	ids, err := d.sealedRange(t.Context(), "point", -geoWindowWidth, 2*geoWindowWidth, 6)
	require.NoError(t, err)
	require.ElementsMatch(t, []uint64{1, 3, 5}, ids)
	checkParallelRows(t, d, rows)
	require.NoError(t, d.close())
	d, err = openTestDisk(dir, "memory", noop)
	require.NoError(t, err)
	checkParallelRows(t, d, rows)
	require.NoError(t, d.close())
}

func TestPackedIndexRejectsCorruption(t *testing.T) {
	dir := t.TempDir()
	noop := func(uint64, Record) error { return nil }
	d, err := openTestDisk(dir, "memory", noop)
	require.NoError(t, err)
	chunks := buildPackedTestChunks(t, d, []*memoryPart{buildMemoryPart(columnPartRows(), time.Now())}, 0)
	publishPackedTestChunks(t, d, chunks)
	part := chunks[0].part
	path := filepath.Join(d.partDir(part), packedName)
	original, err := os.ReadFile(path)
	require.NoError(t, err)
	require.NoError(t, d.close())
	checkReject := func(t *testing.T, raw []byte) {
		t.Helper()
		require.NoError(t, os.WriteFile(path, raw, 0o600))
		_, err := openTestDisk(dir, "memory", noop)
		require.ErrorIs(t, err, errPackedIndex)
		require.NoError(t, os.WriteFile(path, original, 0o600))
	}
	for i := range packedCount {
		t.Run(fmt.Sprintf("crc-%d", i), func(t *testing.T) {
			b := bytes.Clone(original)
			at := little.Uint64(b[24+i*packedEntryBytes:])
			b[at] ^= 1
			checkReject(t, b)
		})
	}
	for _, tc := range []struct {
		name   string
		offset int
		value  uint64
	}{
		{"magic", 0, 0},
		{"version", 4, 2},
		{"count", 8, math.MaxUint64},
		{"offset-overflow", 16, math.MaxUint64},
		{"key-length", 24, 1},
		{"overlap", 16 + packedEntryBytes, packedHeaderBytes},
		{"lsn-length", 24 + packedEntryBytes, 1},
		{"gap", 16 + 2*packedEntryBytes, math.MaxUint64 - 4},
		{"extent-overflow", 24 + 3*packedEntryBytes, math.MaxUint64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := bytes.Clone(original)
			if tc.offset >= 16 {
				tc.offset += 8
			}
			if tc.offset < 8 {
				little.PutUint32(b[tc.offset:], uint32(tc.value))
			} else {
				little.PutUint64(b[tc.offset:], tc.value)
			}
			little.PutUint32(b[packedHeaderBytes-4:], crc32.Checksum(b[:packedHeaderBytes-4], checksums))
			checkReject(t, b)
		})
	}
	t.Run("header-crc", func(t *testing.T) { b := bytes.Clone(original); b[packedHeaderBytes-1] ^= 1; checkReject(t, b) })
	t.Run("truncated-header", func(t *testing.T) { checkReject(t, original[:packedHeaderBytes-1]) })
	t.Run("truncated-file", func(t *testing.T) { checkReject(t, original[:len(original)-1]) })
	t.Run("trailing-bytes", func(t *testing.T) { checkReject(t, append(bytes.Clone(original), 0)) })
	t.Run("old-root", func(t *testing.T) {
		root := filepath.Join(dir, "manifest")
		b, err := os.ReadFile(root)
		require.NoError(t, err)
		copy(b, "GMF6")
		little.PutUint32(b[len(b)-4:], crc32.Checksum(b[:len(b)-4], checksums))
		require.NoError(t, os.WriteFile(root, b, 0o600))
		_, err = openTestDisk(dir, "memory", noop)
		require.ErrorContains(t, err, "corrupt Geo catalog header")
	})
}

func FuzzPackedIndex(f *testing.F) {
	const n = 1
	size := packedHeaderBytes
	b := make([]byte, packedHeaderBytes+keyRowSize+16+2)
	copy(b, packedMagic)
	little.PutUint32(b[4:], packedVersion)
	little.PutUint64(b[8:], n)
	little.PutUint64(b[16:], 123)
	for i, width := range [...]int{keyRowSize, 16, 1, 1} {
		at := 24 + i*packedEntryBytes
		little.PutUint64(b[at:], uint64(size))
		little.PutUint64(b[at+8:], uint64(width))
		little.PutUint32(b[at+16:], crc32.Checksum(b[size:size+width], checksums))
		size += width
	}
	little.PutUint32(b[packedHeaderBytes-4:], crc32.Checksum(b[:packedHeaderBytes-4], checksums))
	f.Add(b, uint64(n))
	f.Add([]byte(packedMagic), uint64(math.MaxUint64))
	f.Fuzz(func(t *testing.T, raw []byte, count uint64) {
		if len(raw) >= packedHeaderBytes {
			// Exercise directory bounds independently of the checksum gate.
			raw = bytes.Clone(raw)
			little.PutUint32(raw[packedHeaderBytes-4:], crc32.Checksum(raw[:packedHeaderBytes-4], checksums))
		}
		sections, err := parsePackedIndex(raw, count, 123)
		if err != nil {
			return
		}
		require.Len(t, sections[packedKeys], int(count)*keyRowSize)
		require.Len(t, sections[packedLSN], int(count)*16)
		size := packedHeaderBytes
		for _, b := range sections {
			size += len(b)
		}
		require.Equal(t, len(raw), size)
	})
}

func TestPackedCrashBoundaries(t *testing.T) {
	rows := columnPartRows()
	records := make([]Record, len(rows))
	for i, r := range rows {
		r.record.native.finishSizes()
		records[i] = r.record
	}
	noop := func(uint64, Record) error { return nil }
	if dir := os.Getenv("GEO_PACKED_CRASH_DIR"); dir != "" {
		mode, step := os.Getenv("GEO_PACKED_CRASH_MODE"), os.Getenv("GEO_PACKED_CRASH_STEP")
		d, err := openTestDisk(dir, mode, noop)
		require.NoError(t, err)
		if mode == "wal" {
			require.NoError(t, appendTestWAL(d, 1, records))
			require.NoError(t, sealTestWAL(d))
		}
		d.afterSealStep = func(at string) {
			if step == at {
				os.Exit(74)
			}
		}
		var group []*flushBatch
		for _, batch := range [][]residentRow{rows[:3], rows[3:]} {
			chunks := buildPackedTestChunks(t, d, []*memoryPart{buildMemoryPart(batch, time.Now())}, 0)
			group = append(group, packedTestGroup(chunks))
		}
		handoff := func() {
			d.afterSealStep("before-handoff")
			for _, b := range group {
				require.True(t, d.stageReadable([]chunkPart{b.chunks[0].part}))
			}
			d.afterSealStep("after-handoff")
		}
		if mode == "wal" {
			handoff()
		}
		require.NoError(t, d.syncFlushGroup(group))
		if mode == "memory" {
			handoff()
		}
		require.NoError(t, d.publishFlushGroup(group))
		t.Fatal("did not reach crash boundary")
	}
	for _, mode := range []string{"wal", "memory"} {
		for _, step := range []string{"before-handoff", "after-handoff", "part-index-synced", "part-columns-synced", "block-synced", "block-renamed", "flush-before-publish", "catalog-synced", "catalog-renamed", "catalog-dir-synced", "manifest-file-synced", "manifest-renamed", "manifest-synced", "wal-removed"} {
			if mode == "memory" && step == "wal-removed" {
				continue
			}
			t.Run(mode+"/"+step, func(t *testing.T) {
				dir := t.TempDir()
				cmd := exec.Command(os.Args[0], "-test.run=^TestPackedCrashBoundaries$")
				cmd.Env = append(os.Environ(), "GEO_PACKED_CRASH_DIR="+dir, "GEO_PACKED_CRASH_MODE="+mode, "GEO_PACKED_CRASH_STEP="+step)
				output, err := cmd.CombinedOutput()
				var exit *exec.ExitError
				require.ErrorAs(t, err, &exit, "%s", output)
				require.Equal(t, 74, exit.ExitCode(), "%s", output)
				// Process termination after rename leaves the new root visible.
				// A power failure before directory sync may also retain the old one.
				want := rows
				if mode == "memory" && step != "manifest-renamed" && step != "manifest-synced" {
					want = nil
				}
				for _, next := range []string{"memory", "wal"} {
					recovered := map[uint64]bool{}
					d, err := openTestDisk(dir, next, func(n uint64, _ Record) error {
						if recovered[n] {
							return fmt.Errorf("duplicate LSN %d", n)
						}
						recovered[n] = true
						return nil
					})
					require.NoError(t, err)
					require.Len(t, recovered, len(want))
					checkParallelRows(t, d, want)
					blocks, err := os.ReadDir(filepath.Join(dir, "blocks"))
					require.NoError(t, err)
					require.Len(t, blocks, int(d.catalog.Count))
					require.NoError(t, d.close())
				}
			})
		}
	}
}

type shortPackedWrite struct{}

func (shortPackedWrite) WriteAt(b []byte, _ int64) (int, error) { return len(b) - 1, nil }

func TestPackedIOFailures(t *testing.T) {
	t.Run("short-write", func(t *testing.T) {
		var streams packedWriter
		streams[packedKeys].file = shortPackedWrite{}
		_, err := streams[packedKeys].Write([]byte("abc"))
		require.ErrorIs(t, err, io.ErrShortWrite)
		require.ErrorIs(t, streams.finish(1, 1), io.ErrShortWrite)
		streams[packedKeys].start = math.MaxInt64
		_, err = streams[packedKeys].Write([]byte("abc"))
		require.ErrorIs(t, err, errPackedIndex)
	})
	t.Run("link-unavailable", func(t *testing.T) {
		dir := t.TempDir()
		src, dst := filepath.Join(dir, "original"), filepath.Join(dir, "copy")
		data := []byte("immutable page")
		require.NoError(t, os.WriteFile(src, data, 0o600))
		metrics := newStoreMetrics()
		noLinks := func(string, string) error { return errors.New("links unavailable") }
		require.NoError(t, linkOrCopyColumnSegment(src, dst, noLinks, metrics))
		got, err := os.ReadFile(dst)
		require.NoError(t, err)
		require.Equal(t, data, got)
		h := geoMetric(t, metrics.registry, "storage_stage_duration_seconds", "operation", "compact", "stage", "fsync").GetHistogram()
		require.EqualValues(t, 1, h.GetSampleCount())
		require.ErrorIs(t, linkOrCopyColumnSegment(src, dst, noLinks, metrics), os.ErrExist)
	})
	for _, fault := range []string{"sync-index", "sync-columns", "changed-lsn"} {
		t.Run(fault, func(t *testing.T) {
			dir := t.TempDir()
			noop := func(uint64, Record) error { return nil }
			d, err := openTestDisk(dir, "wal", noop)
			require.NoError(t, err)
			rows := columnPartRows()
			var records []Record
			for _, r := range rows {
				r.record.native.finishSizes()
				records = append(records, r.record)
			}
			require.NoError(t, appendTestWAL(d, 1, records))
			require.NoError(t, sealTestWAL(d))
			chunks := buildPackedTestChunks(t, d, []*memoryPart{buildMemoryPart(rows, time.Now())}, 0)
			b := chunks[0]
			group := []*flushBatch{packedTestGroup(chunks)}
			require.True(t, d.stageReadable([]chunkPart{b.part}))
			origin := d.catalog.Generation
			if fault == "changed-lsn" {
				require.NoError(t, d.syncFlushGroup(group))
				path := filepath.Join(d.partDir(b.part), packedName)
				raw, err := os.ReadFile(path)
				require.NoError(t, err)
				sections, err := parsePackedIndex(raw, b.part.Count, d.storeID)
				require.NoError(t, err)
				sections[packedLSN][16] ^= 1
				require.NoError(t, os.WriteFile(path, raw, 0o600))
				require.ErrorIs(t, d.publishFlushGroup(group), errPackedIndex)
			} else {
				which := 0
				if fault == "sync-columns" {
					which = 1
				}
				require.NoError(t, b.files[which].Close())
				require.ErrorIs(t, d.syncFlushGroup(group), os.ErrClosed)
				require.Nil(t, b.files[0])
				require.Nil(t, b.files[1])
				checkParallelRows(t, d, rows)
			}
			require.Equal(t, origin, d.catalog.Generation)
			require.Zero(t, d.sealedLSN())
			require.Greater(t, d.catalog.Tail, d.catalog.Retired)
			require.DirExists(t, d.partDir(b.part))
			require.NoError(t, d.close())
			d, err = openTestDisk(dir, "wal", noop)
			require.NoError(t, err)
			checkParallelRows(t, d, rows)
			require.NoDirExists(t, d.partDir(b.part))
			require.NoError(t, d.close())
		})
	}
}

func TestPackedFlushMergesLSNsAcrossBatches(t *testing.T) {
	for _, mode := range []string{"wal", "memory"} {
		t.Run(mode, func(t *testing.T) {
			// Keep the segment open. A closed-segment coverage check alone could
			// otherwise mask an error in this group's own membership checks.
			d, err := openTestDisk(t.TempDir(), mode, func(uint64, Record) error { return nil })
			require.NoError(t, err)
			defer func() { require.NoError(t, d.close()) }()
			rows := columnPartRows()
			var records []Record
			for i := range rows {
				rows[i].record.Time += int64(i%3-1) * geoWindowWidth
				rows[i].record.native.finishSizes()
				records = append(records, rows[i].record)
			}
			if mode == "wal" {
				require.NoError(t, appendTestWAL(d, 1, records))
				require.NoError(t, sealTestWAL(d))
			}
			makeBatch := func(ns ...int) *flushBatch {
				var part []residentRow
				for _, n := range ns {
					part = append(part, rows[n-1])
				}
				return packedTestGroup(buildPackedTestChunks(t, d, []*memoryPart{buildMemoryPart(part, time.Now())}, 1))
			}
			even, odd, extra := makeBatch(2, 4, 6), makeBatch(1, 3, 5), makeBatch(2)
			group := []*flushBatch{even, odd}
			var got []uint64
			require.NoError(t, d.eachFlushLSN(group, func(n uint64) error { got = append(got, n); return nil }))
			require.Equal(t, []uint64{1, 2, 3, 4, 5, 6}, got)
			even.rows++
			require.ErrorIs(t, d.eachFlushLSN(group, func(uint64) error { return nil }), errPackedIndex)
			even.rows--
			duplicate := append(group, extra)
			require.NoError(t, d.syncFlushGroup(duplicate))
			generation := d.catalog.Generation
			require.ErrorIs(t, d.publishFlushGroup(duplicate), errPackedIndex)
			require.Equal(t, generation, d.catalog.Generation)
			require.Zero(t, d.sealedLSN())
			require.NoError(t, d.publishFlushGroup(group))
			checkParallelRows(t, d, rows)
		})
	}
}

func TestPackedMemorySingleIndexAlreadyChecked(t *testing.T) {
	d, err := openTestDisk(t.TempDir(), "memory", func(uint64, Record) error { return nil })
	require.NoError(t, err)
	defer func() { require.NoError(t, d.close()) }()
	rows := columnPartRows()
	chunks := buildPackedTestChunks(t, d, []*memoryPart{buildMemoryPart(rows, time.Now())}, 0)
	require.Len(t, chunks, 1)
	require.NoError(t, d.syncFlushGroup([]*flushBatch{packedTestGroup(chunks)}))
	require.NoError(t, d.publishBuiltParts([]chunkPart{chunks[0].part}, func(func(uint64) error) error {
		return errors.New("redundant single-file LSN scan")
	}))
	checkParallelRows(t, d, rows)
}
