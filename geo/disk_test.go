// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo/writepb"
)

func storageRecords(t *testing.T) []Record {
	t.Helper()
	x, y := 0.0, -1.5
	p := &writepb.Point{X: &x, Y: &y}
	attrs := map[string]*writepb.Attribute{
		"empty": {Value: &writepb.Attribute_Text{Text: ""}},
		"zero":  {Value: &writepb.Attribute_Number{Number: 0}},
	}
	points := make([]*writepb.Point, 24)
	for i := range points {
		points[i] = p
	}
	points[1] = &writepb.Point{X: &x, Y: &y, Attrs: attrs}
	times := []int64{100, 101, 90}
	obs := []*writepb.Observation{
		{TimestampMs: &times[0], Attrs: attrs, Geometry: &writepb.Observation_Point{Point: p}},
		{TimestampMs: &times[1], Attrs: attrs, Geometry: &writepb.Observation_Multipoint{Multipoint: &writepb.MultiPoint{Points: points}}},
		{TimestampMs: &times[2], Geometry: &writepb.Observation_Multipoint{Multipoint: &writepb.MultiPoint{}}},
	}
	var out []Record
	for i, o := range obs {
		raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(o)
		require.NoError(t, err)
		out = append(out, Record{SeriesID: uint64(i + 1), Series: fmt.Sprintf(`{"__name__":"p%d"}`, i), Time: times[i], Body: raw, CRS: "A"})
	}
	return out
}

func TestDiskCrashBoundaries(t *testing.T) {
	records := storageRecords(t)
	noop := func(uint64, Record) error { return nil }
	if dir := os.Getenv("GEO_DISK_CRASH_TEST_DIR"); dir != "" {
		step := os.Getenv("GEO_DISK_CRASH_STEP")
		d, err := openDisk(dir, noop)
		require.NoError(t, err)
		require.NoError(t, d.appendGroup(1, records[:2]))
		if step == "synced-before-confirm" {
			os.Exit(77)
		}
		if step == "partial-tail" {
			p := packRecord(records[2])
			h := framePrefix(3)
			h = little.AppendUint64(h, uint64(len(p)))
			h = little.AppendUint32(h, crc32.Checksum(p, checksums))
			h = little.AppendUint32(h, crc32.Checksum(h, checksums))
			_, err := d.active.Write(append(h, p[:len(p)/2]...))
			require.NoError(t, err)
			require.NoError(t, d.active.Sync())
			os.Exit(77)
		}
		require.NoError(t, d.rotate(2))
		require.NoError(t, d.appendGroup(3, records[2:]))
		d.afterSealStep = func(s string) {
			if s == step {
				os.Exit(77)
			}
		}
		require.NoError(t, d.seal(2))
		t.Fatal("crash boundary not reached")
	}
	for _, step := range []string{"partial-tail", "synced-before-confirm", "block-synced", "block-renamed", "manifest-synced", "wal-removed"} {
		t.Run(step, func(t *testing.T) {
			dir := t.TempDir()
			cmd := exec.Command(os.Args[0], "-test.run=^TestDiskCrashBoundaries$")
			cmd.Env = append(os.Environ(), "GEO_DISK_CRASH_TEST_DIR="+dir, "GEO_DISK_CRASH_STEP="+step)
			output, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			require.ErrorAs(t, err, &exit, string(output))
			require.Equal(t, 77, exit.ExitCode(), string(output))
			var received []Record
			d, err := openDisk(dir, func(lsn uint64, r Record) error {
				require.Equal(t, uint64(len(received)+1), lsn)
				received = append(received, r)
				return nil
			})
			require.NoError(t, err)
			if step == "synced-before-confirm" || step == "partial-tail" {
				require.Equal(t, records[:2], received)
				require.NoError(t, d.appendGroup(3, records[2:]))
			} else {
				require.Equal(t, records, received)
			}
			require.NoError(t, d.seal(3))
			require.NoError(t, d.close())
			received = nil
			d, err = openDisk(dir, func(_ uint64, r Record) error { received = append(received, r); return nil })
			require.NoError(t, err)
			require.Equal(t, records, received)
			require.NoError(t, d.close())
		})
	}
}

func TestDiskCorruptionStopsRecovery(t *testing.T) {
	records := storageRecords(t)
	for _, part := range []string{"last-complete", "middle", "closed-tail", "manifest", "block-index", "block-metadata", "block-coordinate", "block-keys", "block-dictionary", "missing-segment"} {
		t.Run(part, func(t *testing.T) {
			dir := t.TempDir()
			noop := func(uint64, Record) error { return nil }
			d, err := openDisk(dir, noop)
			require.NoError(t, err)
			require.NoError(t, d.appendGroup(1, records[:2]))
			require.NoError(t, d.rotate(2))
			require.NoError(t, d.appendGroup(3, records[2:]))
			first := filepath.Join(dir, "wal", walName(1))
			var path string
			var at int64
			switch part {
			case "last-complete":
				path = filepath.Join(dir, "wal", walName(3))
				at = frameHeader + 1
			case "middle":
				path = first
				at = 4
			case "closed-tail":
				info, err := os.Stat(first)
				require.NoError(t, err)
				require.NoError(t, os.Truncate(first, info.Size()-1))
			case "manifest", "block-index", "block-metadata", "block-coordinate", "block-keys", "block-dictionary":
				require.NoError(t, d.seal(2))
				switch part {
				case "manifest":
					path = filepath.Join(dir, "manifest")
				case "block-index":
					path = filepath.Join(d.blockPath(1, 2), "index.v1")
				case "block-metadata":
					path = filepath.Join(d.blockPath(1, 2), "observations")
				case "block-coordinate":
					path = filepath.Join(d.blockPath(1, 2), "x")
				case "block-keys":
					path = filepath.Join(d.blockPath(1, 2), "keys.v1")
				case "block-dictionary":
					path = filepath.Join(d.blockPath(1, 2), "series")
				}
			case "missing-segment":
				require.NoError(t, os.Remove(first))
			}
			require.NoError(t, d.close())
			if path != "" {
				f, err := os.OpenFile(path, os.O_RDWR, 0)
				require.NoError(t, err)
				var b [1]byte
				_, err = f.ReadAt(b[:], at)
				require.NoError(t, err)
				b[0] ^= 0x80
				_, err = f.WriteAt(b[:], at)
				require.NoError(t, err)
				require.NoError(t, f.Close())
			}
			d, err = openDisk(dir, noop)
			require.Error(t, err)
			require.Nil(t, d)
			if part == "last-complete" || part == "closed-tail" || part == "middle" {
				require.ErrorContains(t, err, "offset")
			}
		})
	}
}

func TestDiskReadsAcrossCheckpoint(t *testing.T) {
	dir := t.TempDir()
	records := storageRecords(t)
	noop := func(uint64, Record) error { return nil }
	d, err := openDisk(dir, noop)
	require.NoError(t, err)
	_, err = openDisk(dir, noop)
	require.Error(t, err)
	require.NoError(t, d.appendGroup(1, records[:2]))
	require.NoError(t, d.rotate(2))
	build := make(chan struct{})
	proceed := make(chan struct{})
	d.afterSealStep = func(s string) {
		if s == "block-synced" {
			close(build)
			<-proceed
		}
	}
	completed := make(chan error, 1)
	go func() { completed <- d.seal(2) }()
	<-build
	require.NoError(t, d.appendGroup(3, records[2:]))
	for i, r := range records {
		got, err := d.readRecord(uint64(i + 1))
		require.NoError(t, err)
		require.Equal(t, r, got)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 4)
	for range 4 {
		wg.Go(func() {
			for range 20 {
				for i, r := range records {
					got, err := d.readRecord(uint64(i + 1))
					if err != nil {
						errs <- err
						return
					}
					if got.Series != r.Series || !bytes.Equal(got.Body, r.Body) {
						errs <- errors.New("read changed during checkpoint")
						return
					}
				}
			}
		})
	}
	close(proceed)
	require.NoError(t, <-completed)
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	require.Equal(t, uint64(2), d.sealedLSN())
	require.NoFileExists(t, filepath.Join(dir, "wal", walName(1)))
	require.NoError(t, d.close())
}

func TestDiskWriteFailureIsSticky(t *testing.T) {
	noRecord := func(uint64, Record) error { return nil }
	dir := t.TempDir()
	d, err := openDisk(dir, noRecord)
	require.NoError(t, err)
	records := storageRecords(t)
	require.NoError(t, d.appendGroup(1, records[:1]))
	// Replace the writer with a read-only descriptor to force a real OS error.
	path := d.active.Name()
	require.NoError(t, d.active.Close())
	d.active, err = os.Open(path)
	require.NoError(t, err)
	require.Error(t, d.appendGroup(2, records[1:]))
	require.Error(t, d.appendGroup(2, records[1:]))
	require.Equal(t, uint64(1), d.last)
	require.NoError(t, d.close())
	var got []Record
	d, err = openDisk(dir, func(_ uint64, r Record) error { got = append(got, r); return nil })
	require.NoError(t, err)
	require.Equal(t, records[:1], got)
	require.NoError(t, d.close())
}

func TestDiskSealedKeyLookup(t *testing.T) {
	dir := t.TempDir()
	d, err := openDisk(dir, func(uint64, Record) error { return nil })
	require.NoError(t, err)
	fixtures := storageRecords(t)
	first := []Record{fixtures[0], fixtures[1], fixtures[2]}
	first[1].Series = first[0].Series
	first[2].Series = first[0].Series
	first[1].SeriesID = 1
	first[2].SeriesID = 1
	require.NoError(t, d.appendGroup(1, first))
	require.NoError(t, d.seal(3))
	second := []Record{fixtures[2], fixtures[1]}
	second[0].SeriesID = 4
	second[1].SeriesID = 5
	require.NoError(t, d.appendGroup(4, second))
	require.NoError(t, d.seal(5))
	lookup := func(d *disk, series string, mint, maxt int64, through uint64, want ...uint64) {
		t.Helper()
		got, err := d.sealedRange(t.Context(), series, mint, maxt, through)
		require.NoError(t, err)
		require.ElementsMatch(t, want, got)
	}
	lookup(d, first[0].Series, 89, 101, 2, 1, 2)
	lookup(d, first[0].Series, 89, 101, 3, 1, 2, 3)
	lookup(d, first[0].Series, 90, 99, 4, 3)
	lookup(d, first[0].Series, 101, 101, 4, 2)
	lookup(d, first[0].Series, 100, 99, 4)
	lookup(d, second[0].Series, 90, 90, 3)
	lookup(d, "missing", 89, 101, 4)
	require.NoError(t, d.close())
	d, err = openDisk(dir, func(uint64, Record) error { return nil })
	require.NoError(t, err)
	lookup(d, second[0].Series, 90, 90, 4, 4)
	for _, tc := range []struct {
		series     string
		cutoff, id uint64
	}{{first[0].Series, 1, 1}, {first[0].Series, 5, 1}, {second[0].Series, 3, 0}, {second[1].Series, 4, 0}, {second[0].Series, 5, 4}, {second[1].Series, 5, 5}, {"missing", 5, 0}} {
		got, err := d.sealedSeriesID(tc.series, tc.cutoff)
		require.NoError(t, err)
		require.Equal(t, tc.id, got)
	}
	for cutoff, want := range map[uint64][]string{0: nil, 1: {first[0].Series}, 2: {first[0].Series}, 4: {first[0].Series, second[0].Series}, 5: {first[0].Series, second[1].Series, second[0].Series}} {
		got, err := d.sealedSeries(t.Context(), cutoff)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = d.sealedRange(ctx, first[0].Series, 0, 200, 4)
	require.ErrorIs(t, err, context.Canceled)
	_, err = d.sealedSeries(ctx, 4)
	require.ErrorIs(t, err, context.Canceled)
	// Cancel after the first candidate, while the same block still has rows.
	index, err := openKeyIndex(d.blockPath(1, 3), 3, false)
	require.NoError(t, err)
	ctx, cancel = context.WithCancel(t.Context())
	seen := 0
	err = index.scan(ctx, 0, func(blockKey) bool { seen++; cancel(); return true })
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, seen)
	require.NoError(t, index.close())
	require.NoError(t, d.close())
}

func TestDiskUnsupportedFormatPreserved(t *testing.T) {
	dir := t.TempDir()
	noRecord := func(uint64, Record) error { return nil }
	d, err := openDisk(dir, noRecord)
	require.NoError(t, err)
	require.NoError(t, d.appendGroup(1, storageRecords(t)[:1]))
	require.NoError(t, d.close())
	manifestPath := filepath.Join(dir, "manifest")
	walPath := filepath.Join(dir, "wal", walName(1))
	previous := []byte("GMF1")
	previous = little.AppendUint32(previous, crc32.Checksum(previous, checksums))
	require.NoError(t, os.WriteFile(manifestPath, previous, 0o600))
	wal, err := os.ReadFile(walPath)
	require.NoError(t, err)
	_, err = openDisk(dir, noRecord)
	require.ErrorContains(t, err, "unsupported GeoStore manifest")
	got, err := os.ReadFile(manifestPath)
	require.NoError(t, err)
	require.Equal(t, previous, got)
	got, err = os.ReadFile(walPath)
	require.NoError(t, err)
	require.Equal(t, wal, got)
}
