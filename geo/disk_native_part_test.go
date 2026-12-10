// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNativeScanSegmentsAcrossCompaction(t *testing.T) {
	dir := t.TempDir()
	d, err := openStoreDisk(dir, 1<<20, "memory", func(uint64, Record) error { return nil })
	require.NoError(t, err)
	point := nativePoint{x: 1, y: 2, attrs: []nativeAttr{{name: "a", bits: 0x7ff8000000000001}}}
	scan := Record{SeriesID: 1, Series: "scan", Time: 1, CRS: "WGS84", native: &nativeObservation{scan: true, members: []nativePoint{point, point}, attrs: []nativeAttr{{name: "kind", isText: true, text: ""}}}}
	for i := range scanPageMembers * 2 {
		p := point
		p.x = float64(i)
		scan.native.members = append(scan.native.members, p)
	}
	latest := scan
	latest.Time = 2
	latest.native = &nativeObservation{scan: true}
	location := Record{SeriesID: 3, Series: "location", Time: 3, native: &nativeObservation{point: point}}
	rows := []residentRow{{1, scan}, {2, latest}, {3, location}}
	for i := range pointRun + 1 {
		r := location
		r.Time += int64(i + 1)
		r.native = &nativeObservation{point: nativePoint{x: float64(i), y: -float64(i)}}
		rows = append(rows, residentRow{uint64(i + 4), r})
	}
	require.NoError(t, d.flushResident(rows, 1))
	original, pin := d.pin()
	var small chunkPart
	for p, e := range original.parts(byLSN, nil) {
		require.NoError(t, e)
		small = p
	}
	file := filepath.Join(d.partDir(small), scanFile(1))
	previous, err := os.Stat(file)
	require.NoError(t, err)
	did, err := d.compactWindow(1)
	require.NoError(t, err)
	require.True(t, did)
	var base chunkPart
	for p, e := range d.catalog.parts(byLSN, nil) {
		require.NoError(t, e)
		base = p
	}
	require.Equal(t, "base", base.Kind)
	next, err := os.Stat(filepath.Join(d.partDir(base), scanFile(1)))
	require.NoError(t, err)
	require.True(t, os.SameFile(previous, next), "index compaction rewrote the scan segment")
	require.FileExists(t, file)
	pin()
	require.NoDirExists(t, d.partDir(small))
	require.NoError(t, d.close())
	observed := map[uint64]Record{}
	d, err = openStoreDisk(dir, 1<<20, "wal", func(n uint64, r Record) error { observed[n] = r; return nil })
	require.NoError(t, err)
	for _, row := range rows {
		n, r := row.lsn, row.record
		body, err := recordBody(r)
		require.NoError(t, err)
		require.Equal(t, body, observed[n].Body)
		q := NewQuery(View{}, nil, DefaultQueryLimits())
		got, _, err := d.readQueryRecord(t.Context(), n, q)
		require.NoError(t, err)
		require.NotNil(t, got.native)
		require.True(t, recordsEqual(r, got))
	}
	require.NoError(t, d.close())
	require.NoError(t, os.Remove(filepath.Join(d.partDir(base), scanFile(1))))
	_, err = openStoreDisk(dir, 1<<20, "memory", func(uint64, Record) error { return nil })
	require.Error(t, err)
}

func TestNativeCompactionConvertsLegacyCanonicalGeometry(t *testing.T) {
	noop := func(uint64, Record) error { return nil }
	dir := t.TempDir()
	legacy, err := openChunkDisk(dir, 1<<20, noop)
	require.NoError(t, err)
	rows := storageRecords(t)
	extra := func(i int, name string) Record {
		r := rows[i]
		r.SeriesID, r.Series = uint64(len(rows)+1), name
		return r
	}
	// A parseable geometry containing an unrecognised wire field must keep
	// its original bytes for exact retransmission comparison.
	unknown := extra(1, "unknown-wire-field")
	unknown.Body = append(bytes.Clone(unknown.Body), 0x78, 0x01)
	rows = append(rows, unknown)
	require.NoError(t, legacy.appendGroup(1, rows))
	require.NoError(t, legacy.rotate(4))
	require.NoError(t, legacy.flushChunks([]diskChunk{{0, []uint64{1, 2, 3, 4}}}, 1))
	require.NoError(t, legacy.close())

	d, err := openStoreDisk(dir, 1<<20, "memory", noop)
	require.NoError(t, err)
	opaque := extra(1, "opaque-canonical-scan")
	rows = append(rows, opaque)
	alreadyNative := extra(1, "already-native-scan")
	rows = append(rows, alreadyNative)
	alreadyNative.native, err = nativeFromBody(alreadyNative.Body)
	require.NoError(t, err)
	alreadyNative.Body = nil
	require.NoError(t, d.flushResident([]residentRow{{5, opaque}, {6, alreadyNative}}, 1))
	did, err := d.compactWindow(1)
	require.NoError(t, err)
	require.True(t, did)
	for d.pendingWindows(1) != 0 {
		did, err = d.compactWindow(1)
		require.NoError(t, err)
		require.True(t, did)
	}
	for i, kind := range []byte{pointBody, scanBody, scanBody, opaqueBody, scanBody, scanBody} {
		part, index := diskPartForLSN(t, d, uint64(i+1))
		v, err := mapChunk(d.partDir(part), part)
		require.NoError(t, err)
		r, err := v.nativeRow(index, true)
		require.NoError(t, err)
		require.Equal(t, kind, r.kind)
		v.close()
	}
	migratedPart, _ := diskPartForLSN(t, d, 2)
	nativePart, _ := diskPartForLSN(t, d, 6)
	migrated, err := os.Stat(filepath.Join(d.partDir(migratedPart), scanFile(2)))
	require.NoError(t, err)
	original, err := os.Stat(filepath.Join(d.partDir(nativePart), scanFile(6)))
	require.NoError(t, err)

	delta := extra(0, "new-point")
	rows = append(rows, delta)
	require.NoError(t, d.flushResident([]residentRow{{7, delta}}, 1))
	did, err = d.compactWindow(1)
	require.NoError(t, err)
	require.True(t, did)
	for id, old := range map[uint64]os.FileInfo{2: migrated, 6: original} {
		part, _ := diskPartForLSN(t, d, id)
		now, err := os.Stat(filepath.Join(d.partDir(part), scanFile(id)))
		require.NoError(t, err)
		require.True(t, os.SameFile(old, now))
	}
	require.NoError(t, d.close())
	d, err = openStoreDisk(dir, 1<<20, "wal", noop)
	require.NoError(t, err)
	defer func() { require.NoError(t, d.close()) }()
	for i, expected := range rows {
		r, err := d.readRecord(uint64(i + 1))
		require.NoError(t, err)
		require.Equal(t, expected, r)
	}
}

// Measure native scan output over two generations of backfill and compaction.
// Old references remain pinned while the catalog and its retirement list are
// counted, so the filesystem exposes every completed output of each step.
func TestNativeScanCompactionOutputBytes(t *testing.T) {
	dir := t.TempDir()
	d, err := openStoreDisk(dir, 1<<20, "memory", func(uint64, Record) error { return nil })
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, d.close()) })
	members := make([]nativePoint, 128)
	for i := range members {
		members[i] = nativePoint{x: float64(i), y: -float64(i)}
	}
	o := &nativeObservation{scan: true, members: members}
	o.finishSizes()
	size := func(path string) int64 {
		info, err := os.Stat(path)
		require.NoError(t, err)
		return info.Size()
	}
	parts := map[string]bool{}
	segments := map[string]os.FileInfo{}
	var canonical, total, n int64
	measure := func(op string, run func() error) {
		old, release := d.pin()
		defer release()
		require.NoError(t, run())
		var geometry, indexes, linked int64
		for part, err := range d.catalog.parts(byName, nil) {
			require.NoError(t, err)
			if parts[part.Name] {
				continue
			}
			parts[part.Name] = true
			files, err := os.ReadDir(d.partDir(part))
			require.NoError(t, err)
			for _, f := range files {
				info, err := f.Info()
				require.NoError(t, err)
				if !strings.HasPrefix(f.Name(), "scans-") {
					indexes += info.Size()
					continue
				}
				if prev := segments[f.Name()]; prev != nil {
					require.True(t, os.SameFile(prev, info))
					require.True(t, prev.ModTime().Equal(info.ModTime()))
					linked += info.Size()
				} else {
					geometry += info.Size()
					segments[f.Name()] = info
				}
			}
		}
		catalog := size(d.catalog.table()) + size(filepath.Join(dir, "manifest")) + size(old.table()+".gc")
		if op == "compact" {
			require.Zero(t, geometry)
			require.Positive(t, linked)
		}
		t.Logf("%s scan_bytes=%d index_bytes=%d catalog_bytes=%d linked_bytes=%d", op, geometry, indexes, catalog, linked)
		total += geometry + indexes + catalog
	}
	for range 2 {
		rows := make([]residentRow, 32)
		for i := range rows {
			n++
			r := Record{Series: "scan", SeriesID: 1, Time: n, CRS: "WGS84", native: o}
			rows[i] = residentRow{lsn: uint64(n), record: r}
			canonical += int64(r.wireBodySize())
		}
		measure("flush", func() error { return d.flushResident(rows, 1) })
		measure("compact", func() error {
			done, err := d.compactWindow(1)
			require.True(t, done)
			return err
		})
	}
	t.Logf("observations=%d canonical_bytes=%d total_output_bytes=%d output_ratio=%.4f", n, canonical, total, float64(total)/float64(canonical))
}
