// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNativeScanSegmentsAcrossCompaction(t *testing.T) {
	dir := t.TempDir()
	d, err := openTestDisk(dir, "memory", func(uint64, Record) error { return nil })
	require.NoError(t, err)
	point := nativePoint{x: 1, y: 2, attrs: []nativeAttr{{name: "a", bits: 0x7ff8000000000001}}}
	scan := Record{SeriesID: 1, Series: "scan", Time: 1, CRS: "WGS84", native: &nativeObservation{scan: true, columns: new(memberColumns), attrs: []nativeAttr{{name: "kind", isText: true, text: ""}}}}
	for range 2 {
		require.NoError(t, scan.native.columns.add(point, nil))
	}
	for i := range scanPageMembers * 2 {
		p := point
		p.x = float64(i)
		require.NoError(t, scan.native.columns.add(p, nil))
	}
	scan.native.columns.finish()
	latest := scan
	latest.Time = 2
	latest.native = &nativeObservation{scan: true, columns: new(memberColumns)}
	location := Record{SeriesID: 3, Series: "location", Time: 3, native: &nativeObservation{point: point}}
	rows := []residentRow{{1, scan}, {2, latest}, {3, location}}
	for i := range memoryPointPageRows + 1 {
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
	file := filepath.Join(d.partDir(small), columnFile(1))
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
	next, err := os.Stat(filepath.Join(d.partDir(base), columnFile(1)))
	require.NoError(t, err)
	require.True(t, os.SameFile(previous, next), "index compaction rewrote the scan segment")
	require.FileExists(t, file)
	pin()
	require.NoDirExists(t, d.partDir(small))
	require.NoError(t, d.close())
	observed := map[uint64]Record{}
	d, err = openTestDisk(dir, "wal", func(n uint64, r Record) error { observed[n] = r; return nil })
	require.NoError(t, err)
	for _, row := range rows {
		n, r := row.lsn, row.record
		require.Equal(t, r.Series, observed[n].Series)
		require.Equal(t, r.Time, observed[n].Time)
		q := NewQuery(View{}, nil, DefaultQueryLimits())
		got, _, err := d.readQueryRecord(t.Context(), n, q, nil)
		require.NoError(t, err)
		require.NotNil(t, got.native)
		require.True(t, recordsEqual(r, got))
	}
	require.NoError(t, d.close())
	require.NoError(t, os.Remove(filepath.Join(d.partDir(base), columnFile(1))))
	_, err = openTestDisk(dir, "memory", func(uint64, Record) error { return nil })
	require.Error(t, err)
}

// Measure native scan output over two generations of backfill and compaction.
// Old references remain pinned while the catalog and its retirement list are
// counted, so the filesystem exposes every completed output of each step.
func TestNativeScanCompactionOutputBytes(t *testing.T) {
	dir := t.TempDir()
	d, err := openTestDisk(dir, "memory", func(uint64, Record) error { return nil })
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, d.close()) })
	members := make([]nativePoint, 128)
	for i := range members {
		members[i] = nativePoint{x: float64(i), y: -float64(i)}
	}
	o := &nativeObservation{scan: true, columns: testColumns(members...)}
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
				if !strings.HasPrefix(f.Name(), "columns-") {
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
