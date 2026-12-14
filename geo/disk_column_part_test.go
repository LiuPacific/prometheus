// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bufio"
	"bytes"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func columnPartRows() []residentRow {
	temperature := func(v float64) []nativeAttr {
		return []nativeAttr{{name: "temperature", bits: math.Float64bits(v)}}
	}
	note := []nativeAttr{{name: "source", isText: true}}
	here := nativePoint{x: 1, y: 2}
	zero := nativePoint{x: 1, y: 2, attrs: temperature(0)}
	hot := nativePoint{x: 1, y: 2, attrs: temperature(25.3)}
	return []residentRow{
		{1, Record{SeriesID: 1, Series: "point", Time: 1, CRS: "A", native: &nativeObservation{point: hot}}},
		{2, Record{SeriesID: 2, Series: "scan", Time: 1, CRS: "B", native: &nativeObservation{scan: true, columns: testColumns(hot, here, zero), attrs: note}}},
		{3, Record{SeriesID: 1, Series: "point", Time: 2, CRS: "A", native: &nativeObservation{point: here}}},
		{4, Record{SeriesID: 2, Series: "scan", Time: 2, CRS: "B", native: &nativeObservation{scan: true, columns: new(memberColumns)}}},
		{5, Record{SeriesID: 1, Series: "point", Time: 3, CRS: "A", native: &nativeObservation{point: zero}}},
		{6, Record{SeriesID: 2, Series: "scan", Time: 3, CRS: "B", native: &nativeObservation{scan: true, columns: testColumns(here, here)}}},
	}
}

func TestColumnPartSparsePageAndLifetime(t *testing.T) {
	dir := t.TempDir()
	d, err := openTestDisk(dir, "memory", func(uint64, Record) error { return nil })
	require.NoError(t, err)
	defer func() { require.NoError(t, d.close()) }()
	rows := columnPartRows()
	p := buildMemoryPart(rows, time.Now())
	require.NoError(t, flushTestParts(d, []*memoryPart{p}, 1))
	part, _ := diskPartForLSN(t, d, 1)
	require.Equal(t, "delta", part.Kind)
	v, err := mapChunk(d.partDir(part), part)
	require.NoError(t, err)
	var ref diskPageRef
	for i := range rows {
		row, err := v.nativeRow(i, true)
		require.NoError(t, err)
		if i == 0 {
			ref = row.column.diskPageRef
			require.EqualValues(t, len(rows), ref.count)
		}
		require.Equal(t, ref, row.column.diskPageRef)
		require.EqualValues(t, i, row.column.index)
	}
	v.close()

	// The projected record is independent of both the mapping and the catalog.
	reads := make([]Record, len(rows))
	for i, row := range rows {
		q := NewQuery(View{}, nil, DefaultQueryLimits())
		var count int
		reads[i], count, err = d.readQueryRecord(t.Context(), row.lsn, q, nil)
		require.NoError(t, err)
		require.Equal(t, row.record.native.memberCount(), count)
		require.Equal(t, row.record.CRS, reads[i].CRS)
		require.Equal(t, row.record.Series, reads[i].Series)
	}
	did, err := d.compactWindow(1)
	require.NoError(t, err)
	require.True(t, did)
	require.NoDirExists(t, d.partDir(part))
	for i, row := range rows {
		require.True(t, recordsEqual(row.record, reads[i]))
		ok, err := d.equalColdRecord(row.lsn, row.record, new(historyScratch))
		require.NoError(t, err)
		require.True(t, ok)
	}
	different := rows[1].record
	points := different.native.points()
	points[1] = points[2]
	different.native = &nativeObservation{scan: true, attrs: different.native.attrs, columns: testColumns(points...)}
	ok, err := d.equalColdRecord(2, different, new(historyScratch))
	require.NoError(t, err)
	require.False(t, ok)
	q := NewQuery(View{}, nil, DefaultQueryLimits())
	q.left.MaxMembers = 2
	_, _, err = d.readQueryRecord(t.Context(), 2, q, nil)
	require.ErrorIs(t, err, ErrQueryLimit)
}

func TestColumnPartRejectsInvalidReferencesAndPages(t *testing.T) {
	for _, tc := range []string{"page", "row", "missing", "unknown-format"} {
		t.Run(tc, func(t *testing.T) {
			dir := t.TempDir()
			d, err := openTestDisk(dir, "memory", func(uint64, Record) error { return nil })
			require.NoError(t, err)
			require.NoError(t, d.flushResident(columnPartRows(), 1))
			part, _ := diskPartForLSN(t, d, 1)
			base := d.partDir(part)
			require.NoError(t, d.close())
			path := filepath.Join(base, columnFile(1))
			switch tc {
			case "page":
				data, err := os.ReadFile(path)
				require.NoError(t, err)
				data[len(data)-1] ^= 1
				require.NoError(t, os.WriteFile(path, data, 0o600))
			case "row":
				// Keep the outer locator CRC valid while redirecting LSN 1 to a
				// different Point with the same SeriesID and a different time.
				path = filepath.Join(base, packedName)
				data, err := os.ReadFile(path)
				require.NoError(t, err)
				sections, err := parsePackedIndex(data, part.Count, d.storeID)
				require.NoError(t, err)
				first := sections[packedData][:little.Uint64(sections[packedLSN][24:])]
				little.PutUint16(first[len(first)-10:], 2)
				little.PutUint32(first[len(first)-4:], rowChecksum(1, first[:len(first)-4]))
				little.PutUint32(data[24+packedData*packedEntryBytes+16:], crc32.Checksum(sections[packedData], checksums))
				little.PutUint32(data[packedHeaderBytes-4:], crc32.Checksum(data[:packedHeaderBytes-4], checksums))
				require.NoError(t, os.WriteFile(path, data, 0o600))
			case "missing":
				require.NoError(t, os.Remove(path))
			case "unknown-format":
				path = d.catalog.table()
				data, err := os.ReadFile(path)
				require.NoError(t, err)
				data[25] = 3
				little.PutUint32(data[92:], crc32.Checksum(data[:92], checksums))
				require.NoError(t, os.WriteFile(path, data, 0o600))
			}
			_, err = Open(dir, DefaultStoreOptions())
			require.Error(t, err)
		})
	}
}

func TestColumnPartSparsePositionsStayCompact(t *testing.T) {
	// The same field occurs once in a large scan, then densely in another
	// one. Its bytes on disk must track the number of actual values.
	var sizes []int64
	for _, count := range []int{0, 1, 2048} {
		o := &nativeObservation{scan: true, columns: new(memberColumns)}
		for i := range 2048 {
			var p nativePoint
			if i < count {
				p.attrs = []nativeAttr{{name: "unique-note", isText: true, text: strings.Repeat("v", 40)}}
			}
			require.NoError(t, o.columns.add(p, nil))
		}
		o.columns.finish()
		d, err := openTestDisk(t.TempDir(), "memory", func(uint64, Record) error { return nil })
		require.NoError(t, err)
		r := Record{Series: "s", SeriesID: 1, Time: 1, native: o}
		require.NoError(t, d.flushResident([]residentRow{{1, r}}, 1))
		p, _ := diskPartForLSN(t, d, 1)
		data, err := os.ReadFile(filepath.Join(d.partDir(p), columnFile(1)))
		require.NoError(t, err)
		require.Equal(t, count != 0, bytes.Contains(data, []byte("unique-note")))
		sizes = append(sizes, int64(len(data)))
		got, err := d.readRecord(1)
		require.NoError(t, err)
		require.True(t, recordsEqual(r, got))
		require.NoError(t, d.close())
	}
	require.Less(t, sizes[1]-sizes[0], int64(128))
	require.Greater(t, sizes[2]-sizes[0], int64(2048*4))
	t.Logf("GC28 segment bytes for 2048 members with 0/1/2048 strings: %v", sizes)
}

func TestColumnPartLargeScanProjectionAcrossPages(t *testing.T) {
	const count = 2*scanPageMembers + 1
	columns := new(memberColumns)
	for i := range count {
		p := nativePoint{x: float64(i), y: -float64(i)}
		switch i {
		case 0:
			p.attrs = []nativeAttr{{name: "note", text: strings.Repeat("z", 256<<10), isText: true}}
		case scanPageMembers - 1, scanPageMembers, count - 1:
			p.attrs = []nativeAttr{{name: "temperature", bits: math.Float64bits(float64(i))}}
		}
		require.NoError(t, columns.add(p, nil))
	}
	columns.finish()
	o := &nativeObservation{scan: true, columns: columns, attrs: []nativeAttr{{name: "source", isText: true}}}
	o.finishSizes()
	row := Record{Series: "s", SeriesID: 1, Time: -17, CRS: "A", native: o}
	dir := t.TempDir()
	d, err := openTestDisk(dir, "memory", func(uint64, Record) error { return nil })
	require.NoError(t, err)
	require.NoError(t, d.flushResident([]residentRow{{1, row}}, 0))
	part, _ := diskPartForLSN(t, d, 1)
	require.EqualValues(t, 1, part.Count)
	b, err := os.ReadFile(filepath.Join(d.partDir(part), columnFile(1)))
	require.NoError(t, err)
	require.True(t, pagedColumnScan(b[24:]))
	require.NoError(t, d.close())
	d, err = openTestDisk(dir, "memory", func(n uint64, r Record) error {
		require.EqualValues(t, 1, n)
		require.Equal(t, row.Time, r.Time)

		require.Nil(t, r.native)
		return nil
	})
	require.NoError(t, err)
	defer func() { require.NoError(t, d.close()) }()
	q := NewQuery(View{}, nil, DefaultQueryLimits())
	q.left.MaxBytes = row.wireBodySize() + len(row.Series)
	q.left.MaxMembers = count
	q.projection = &columnProjection{fields: map[string]bool{"temperature": true}, schema: MetricSchema{
		Geometry:              "multipoint",
		PointAttributes:       map[string]string{"note": "string", "temperature": "float64"},
		ObservationAttributes: map[string]string{"source": "string"},
	}}
	projected, got, err := d.readQueryRecord(t.Context(), 1, q, nil)
	require.NoError(t, err)
	require.Equal(t, count, got)
	require.Zero(t, q.left.MaxBytes)
	require.Zero(t, q.left.MaxMembers)
	require.Empty(t, projected.native.columns.x)
	require.Less(t, q.columnStats.bytes, 128)
	require.Len(t, projected.native.columns.attrs, 1)
	attr := projected.native.columns.attrs[0]
	for i := range count {
		a, ok := attr.at(uint32(i))
		require.Equal(t, i == scanPageMembers-1 || i == scanPageMembers || i == count-1, ok)
		if ok {
			require.Equal(t, math.Float64bits(float64(i)), a.bits)
		}
	}
	full, err := d.readRecord(1)
	require.NoError(t, err)
	require.True(t, recordsEqual(row, full))
	t.Logf("members=%d logical_bytes=%d projected_value_bytes=%d skipped_columns=%d", count, row.wireBodySize(), q.columnStats.bytes, q.columnStats.skipped)
}

func TestColumnPartHistoryAndTypedWALOverlap(t *testing.T) {
	const size = 3*scanPageMembers + 1
	makeRow := func(change string) Record {
		o := &nativeObservation{scan: true, attrs: []nativeAttr{{name: "source", isText: true}}, columns: new(memberColumns)}
		for i := range size {
			p := nativePoint{x: float64(i), y: -float64(i)}
			if i == scanPageMembers-1 || i == scanPageMembers || i == size-1 {
				p.attrs = []nativeAttr{{name: "temperature", bits: math.Float64bits(float64(i))}}
			}
			if i == size-1 && change == "last" {
				p.attrs = nil
			}
			require.NoError(t, o.columns.add(p, nil))
		}
		if change == "header" {
			o.attrs = nil
		}
		o.columns.finish()
		o.finishSizes()
		r := Record{Series: "scan", SeriesID: 1, Time: -5, CRS: "WGS84", native: o}
		if change == "crs" {
			r.CRS = "other"
		}
		return r
	}
	row := makeRow("")
	noop := func(uint64, Record) error { return nil }
	for _, tc := range []string{"matching", "crs", "header", "last"} {
		t.Run(tc, func(t *testing.T) {
			dir := t.TempDir()
			d, err := openTestDisk(dir, "wal", noop)
			require.NoError(t, err)
			logged := makeRow(tc)
			require.NoError(t, appendTestWAL(d, 1, []Record{logged}))
			require.NoError(t, d.flushResident([]residentRow{{1, row}}, 0))
			// Retransmission ignores a changed CRS. Recovery must reject it.
			match, err := d.equalColdRecord(1, logged, new(historyScratch))
			require.NoError(t, err)
			require.Equal(t, tc == "matching" || tc == "crs", match)
			require.NoError(t, d.close())
			d, err = openTestDisk(dir, "memory", noop)
			if tc != "matching" {
				require.ErrorContains(t, err, "WAL and part disagree")
				return
			}
			require.NoError(t, err)
			require.NoError(t, d.close())
		})
	}
}

func TestColumnPartSharedPointSlotsAcrossWindows(t *testing.T) {
	points := make([]*nativeObservation, memoryPointPageRows)
	for i := range points {
		o := &nativeObservation{point: nativePoint{x: float64(i), y: -float64(i)}}
		switch i % 7 {
		case 0, 1:
			o.attrs = []nativeAttr{{name: "source", isText: true}}
			o.point.attrs = []nativeAttr{{name: "reading", bits: math.Float64bits(float64(i))}}
		case 3:
			o.point.attrs = []nativeAttr{{name: "reading", isText: true, text: "ok"}}
		}
		o.finishSizes()
		points[i] = o
	}
	shared := buildMemoryPointPage(points)
	inputs := make([]residentRow, len(points))
	for i := range inputs {
		slot := len(points) - 1 - i
		// Include rows without a precomputed length to exercise the view-only
		// conversion used by older in-memory fixtures.
		o := &nativeObservation{pointPage: shared, pointSlot: uint32(slot)}
		if i%3 == 0 {
			o.wireFieldsBytes = points[slot].wireFieldsBytes
		}
		ts := int64(i) + int64(i%2)*geoWindowWidth
		inputs[i] = residentRow{uint64(i + 1), Record{SeriesID: 1, Series: "s", Time: ts, native: o}}
	}
	part := buildMemoryPart(inputs, time.Now())
	require.Len(t, part.pages, 1)
	require.Same(t, shared, part.pages[0])
	d, err := openTestDisk(t.TempDir(), "memory", func(uint64, Record) error { return nil })
	require.NoError(t, err)
	defer func() { require.NoError(t, d.close()) }()
	require.NoError(t, flushTestParts(d, []*memoryPart{part}, 2))
	for i := range inputs {
		inputs[i].record.native = points[len(points)-1-i]
	}
	checkParallelRows(t, d, inputs)
}

func TestColumnPartScanBitmapAndSparsePositions(t *testing.T) {
	const count = 6*scanPageMembers + 5
	columns := new(memberColumns)
	for i := range count {
		point := nativePoint{x: float64(i), y: float64(-i)}
		point.attrs = append(point.attrs, nativeAttr{name: "all", bits: uint64(i)})
		if i/scanPageMembers == 1 || i/scanPageMembers > 2 && i%3 == 0 {
			point.attrs = append(point.attrs, nativeAttr{name: "bitmap", bits: uint64(i)})
		}
		if i == 0 || i == count-1 {
			point.attrs = append(point.attrs, nativeAttr{name: "rare", isText: true, text: "x"})
		}
		require.NoError(t, columns.add(point, nil))
	}
	columns.finish()
	require.NotEmpty(t, columns.attrs[1].rank)
	require.Len(t, columns.attrs[2].positions, 2)
	source := Record{Time: 7, SeriesID: 1, native: &nativeObservation{scan: true, columns: columns}}
	var buf bytes.Buffer
	output := &diskPageOutput{out: bufio.NewWriter(&buf)}
	require.NoError(t, writeColumnScan(output, source))
	require.NoError(t, output.out.Flush())
	row := nativePartRow{id: source.SeriesID, time: source.Time, kind: scanBody}
	row.column.count = 1
	first := 0
	require.NoError(t, walkColumnScan(buf.Bytes(), row, nil, true, func(lo, total int, piece Record) error {
		require.Equal(t, count, total)
		require.Equal(t, first, lo)
		require.LessOrEqual(t, piece.native.memberCount(), scanPageMembers)
		for idx := range piece.native.memberCount() {
			require.Equal(t, source.native.memberAt(lo+idx, nil), piece.native.memberAt(idx, nil))
		}
		first += piece.native.memberCount()
		return nil
	}))
	require.Equal(t, count, first)
	got, err := readColumnScan(buf.Bytes(), row, nil)
	require.NoError(t, err)
	require.True(t, recordsEqual(source, got))
	// Even a checksum-correct directory cannot truncate its last page.
	raw := buf.Bytes()
	dir := raw[len(raw)-4-8*((count+scanPageMembers-1)/scanPageMembers):]
	last := dir[len(dir)-12:]
	little.PutUint64(last, little.Uint64(last)-1)
	little.PutUint32(dir[len(dir)-4:], crc32.Update(crc32.Checksum(raw[:12], checksums), checksums, dir[:len(dir)-4]))
	require.Error(t, walkColumnScan(raw, row, nil, true, nil))
}
