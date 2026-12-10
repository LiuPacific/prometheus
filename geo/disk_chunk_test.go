// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bytes"
	"fmt"
	"hash/crc32"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func chunkRecords(t *testing.T) []Record {
	t.Helper()
	records := storageRecords(t)
	// Interleave two windows while retaining an entire non-empty scan, an empty
	// scan, its canonical labels and the CRS of the original observations.
	for i, timestamp := range []int64{geoWindowWidth, 0, geoWindowWidth + 1, -1} {
		r := records[i%3]
		r.Time = timestamp
		r.SeriesID = 1
		r.Series = records[0].Series
		if i < len(records) {
			records[i] = r
		} else {
			records = append(records, r)
		}
	}
	return records
}

func TestChunkDiskCrashRecovery(t *testing.T) {
	records := chunkRecords(t)
	if dir := os.Getenv("GEO_SMALL_CRASH_DIR"); dir != "" {
		d, err := openChunkDisk(dir, 1<<20, func(uint64, Record) error { return nil })
		require.NoError(t, err)
		require.NoError(t, d.appendGroup(1, records))
		require.NoError(t, d.rotate(4))
		stage := os.Getenv("GEO_SMALL_CRASH_STAGE")
		if stage == "wal-synced" {
			os.Exit(77)
		}
		d.afterSealStep = func(step string) {
			if stage == "sparse-"+step {
				os.Exit(77)
			}
		}
		require.NoError(t, d.flushChunks([]diskChunk{{0, []uint64{2}}, {-1, []uint64{4}}}, 1))
		require.Equal(t, uint64(0), d.sealedLSN())
		d.afterSealStep = func(step string) {
			if stage == "full-"+step {
				os.Exit(77)
			}
		}
		require.NoError(t, d.flushChunks([]diskChunk{{1, []uint64{1, 3}}}, 1))
		require.Equal(t, uint64(4), d.sealedLSN())
		d.afterSealStep = func(step string) {
			if stage == "compact-"+step {
				os.Exit(77)
			}
		}
		_, err = d.compactWindow(1)
		require.NoError(t, err)
		t.Fatal("crash hook was not reached")
	}
	for _, stage := range []string{"wal-synced", "sparse-block-synced", "sparse-block-renamed", "sparse-manifest-synced", "full-manifest-synced", "full-wal-removed", "compact-block-synced", "compact-block-renamed", "compact-manifest-synced"} {
		t.Run(stage, func(t *testing.T) {
			dir := t.TempDir()
			cmd := exec.Command(os.Args[0], "-test.run=^TestChunkDiskCrashRecovery$")
			cmd.Env = append(os.Environ(), "GEO_SMALL_CRASH_DIR="+dir, "GEO_SMALL_CRASH_STAGE="+stage)
			out, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			require.ErrorAs(t, err, &exit, string(out))
			require.Equal(t, 77, exit.ExitCode(), string(out))
			for range 2 {
				seen := make(map[uint64]Record)
				d, err := openChunkDisk(dir, 1<<20, func(n uint64, r Record) error {
					if _, dup := seen[n]; dup {
						return fmt.Errorf("duplicate %d", n)
					}
					r.Body = bytes.Clone(r.Body)
					seen[n] = r
					return nil
				})
				require.NoError(t, err)
				require.Len(t, seen, len(records))
				for i, want := range records {
					n := uint64(i + 1)
					require.Equal(t, want, seen[n])
					got, err := d.readRecord(n)
					require.NoError(t, err)
					require.Equal(t, want, got)
					keys, err := d.sealedRange(t.Context(), want.Series, want.Time, want.Time, n)
					require.NoError(t, err)
					require.Equal(t, []uint64{n}, keys)
				}
				require.NoError(t, d.close())
			}
		})
	}
}

func TestChunkDiskUpgradeAndCorruption(t *testing.T) {
	rows := storageRecords(t)
	dir := t.TempDir()
	noop := func(uint64, Record) error { return nil }
	old, err := openDisk(dir, noop)
	require.NoError(t, err)
	require.NoError(t, old.appendGroup(1, rows[:2]))
	require.NoError(t, old.seal(2))
	require.NoError(t, old.appendGroup(3, rows[2:]))
	require.NoError(t, old.close())
	d, err := openChunkDisk(dir, 1<<20, noop)
	require.NoError(t, err)
	require.EqualValues(t, 1, d.catalog.LegacyCount)
	require.EqualValues(t, 2, d.catalog.LegacyEnd)
	did, err := d.compactWindow(1)
	require.NoError(t, err)
	require.True(t, did)
	require.Zero(t, d.catalog.LegacyCount)
	for {
		did, err = d.compactWindow(1)
		require.NoError(t, err)
		if !did {
			break
		}
	}
	// Different row-count tiers may retain separate bases after convergence.
	require.EqualValues(t, 2, d.catalog.Count)
	require.Zero(t, d.pendingWindows(1))
	var p chunkPart
	for first, err := range d.catalog.parts(byName, nil) {
		require.NoError(t, err)
		p = first
		break
	}
	require.Equal(t, "base", p.Kind)
	for i, want := range rows {
		got, err := d.readRecord(uint64(i + 1))
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	require.NoError(t, d.close())
	file, err := os.OpenFile(filepath.Join(d.partDir(p), "lsn"), os.O_WRONLY, 0)
	require.NoError(t, err)
	_, err = file.WriteAt(make([]byte, 8), 16)
	require.NoError(t, err)
	require.NoError(t, file.Close())
	_, err = openChunkDisk(dir, 1<<20, noop)
	require.Error(t, err)
}

func TestChunkDiskWALOverlapConflict(t *testing.T) {
	dir := t.TempDir()
	noop := func(uint64, Record) error { return nil }
	d, err := openChunkDisk(dir, 1<<20, noop)
	require.NoError(t, err)
	rows := chunkRecords(t)
	require.NoError(t, d.appendGroup(1, rows))
	require.NoError(t, d.flushChunks([]diskChunk{{0, []uint64{2}}}, 1))
	var p chunkPart
	for first, err := range d.catalog.parts(byName, nil) {
		require.NoError(t, err)
		p = first
		break
	}
	require.NoError(t, d.close())
	// Change a CRS byte and supply matching frame CRCs. Both files are internally
	// valid, but the two owners for the same LSN no longer describe the same row.
	path := filepath.Join(d.partDir(p), "data")
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	replacement := rows[1]
	replacement.CRS = "B"
	payload := packRecord(replacement)
	copy(raw[frameHeader:], payload)
	little.PutUint32(raw[20:], crc32.Checksum(payload, checksums))
	little.PutUint32(raw[24:], crc32.Checksum(raw[:24], checksums))
	require.NoError(t, os.WriteFile(path, raw, 0o640))
	_, err = openChunkDisk(dir, 1<<20, noop)
	require.ErrorContains(t, err, "WAL and chunk disagree")
}

func TestChunkDiskPrefixRequiresEveryLSN(t *testing.T) {
	d, err := openChunkDisk(t.TempDir(), 1<<20, func(uint64, Record) error { return nil })
	require.NoError(t, err)
	defer d.close()
	rows := storageRecords(t)
	require.NoError(t, d.appendGroup(1, rows))
	require.NoError(t, d.rotate(3))
	require.NoError(t, d.flushChunks([]diskChunk{{0, []uint64{1}}}, 0))
	// The total number of rows would match the size of the closed WAL segment,
	// even though LSN 2 is missing and LSN 1 is present in two files.
	err = d.flushChunks([]diskChunk{{0, []uint64{1, 3}}}, 0)
	require.ErrorContains(t, err, "overlapping")
	require.Equal(t, uint64(0), d.sealedLSN())
	for i, want := range rows {
		got, err := d.readRecord(uint64(i + 1))
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
}

func TestChunkDiskRecoverPartialActiveFrame(t *testing.T) {
	dir := t.TempDir()
	d, err := openChunkDisk(dir, 1<<20, func(uint64, Record) error { return nil })
	require.NoError(t, err)
	rows := storageRecords(t)
	require.NoError(t, d.appendGroup(1, rows[:2]))
	damaged := framePrefix(3)
	damaged = little.AppendUint64(damaged, 10000)
	_, err = d.active.Write(damaged)
	require.NoError(t, err)
	require.NoError(t, d.active.Sync())
	require.NoError(t, d.close())
	d, err = openChunkDisk(dir, 1<<20, func(uint64, Record) error { return nil })
	require.NoError(t, err)
	require.NoError(t, d.appendGroup(3, rows[2:]))
	got, err := d.readRecord(3)
	require.NoError(t, err)
	require.Equal(t, rows[2], got)
	require.NoError(t, d.close())
}
