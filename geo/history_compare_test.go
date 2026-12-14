// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestHistoryComparisonUsesBoundedColumns(t *testing.T) {
	require.Less(t, historyBufferBytes, historyScratchBytes)
	d, err := openTestDisk(t.TempDir(), "memory", func(uint64, Record) error { return nil })
	require.NoError(t, err)
	defer d.close()
	points := make([]nativePoint, 2*scanPageMembers+17)
	for i := range points {
		p := &points[i]
		p.x = float64(i) / 100
		p.y = float64(-i)
		for j := range 48 {
			if i%7 != j%7 {
				p.attrs = append(p.attrs, nativeAttr{name: fmt.Sprintf("v%02d", j), bits: math.Float64bits(float64(j+i) / 10)})
			}
		}
	}
	points[0].attrs = append(points[0].attrs, nativeAttr{name: "wide", isText: true, text: strings.Repeat("xyz", 24000)})
	points[scanPageMembers].attrs = append(points[scanPageMembers].attrs, nativeAttr{name: "wide", isText: true, text: strings.Repeat("t", maxPackedText)})
	row := func(n int) Record {
		o := &nativeObservation{scan: true, columns: testColumns(points[:n]...), attrs: []nativeAttr{{name: "note", isText: true, text: ""}}}
		o.finishSizes()
		return Record{SeriesID: 1, Series: "scan", Time: 13, CRS: "WGS84", native: o}
	}
	n := len(points)
	want := row(n)
	require.NoError(t, d.flushResident([]residentRow{{lsn: 1, record: want}}, 0))
	scratch := new(historyScratch)
	check := func(input Record, same bool) {
		t.Helper()
		got, err := d.equalColdRecord(1, input, scratch)
		require.NoError(t, err)
		require.Equal(t, same, got)
	}
	check(want, true)
	check(row(0), false)
	check(row(n-1), false)
	changed := row(n)
	changed.native.attrs = nil
	check(changed, false)
	changed = row(n)
	changed.native.attrs = append(changed.native.attrs, nativeAttr{name: "optional", bits: 0})
	check(changed, false)
	points[n-1].attrs[1].bits++
	check(row(n), false)
	points[n-1].attrs[1].bits--
	points[scanPageMembers].attrs[len(points[scanPageMembers].attrs)-1].text = "changed"
	check(row(n), false)
	check(want, true)
}

func TestHistoryComparisonUsesPointSlots(t *testing.T) {
	d, err := openTestDisk(t.TempDir(), "memory", func(uint64, Record) error { return nil })
	require.NoError(t, err)
	defer d.close()
	makeRows := func(change int) []Record {
		rows := make([]Record, 193)
		for i := range rows {
			r := testPoint("p", int64(i), float64(i))
			r.SeriesID = 1
			if i%3 != 0 {
				r.native.attrs = []nativeAttr{{name: "quality", bits: uint64(i)}}
			}
			if i == 1 || i == 192 {
				r.native.point.attrs = []nativeAttr{{name: "e", isText: true, text: ""}}
			}
			if i == change {
				r.native.point.attrs = []nativeAttr{{name: "e", bits: 0}}
			}
			r.native.finishSizes()
			rows[i] = r
		}
		require.NoError(t, packPointRows(rows, testOptions("memory"), nil))
		return rows
	}
	rows := makeRows(-1)
	toDisk := make([]residentRow, len(rows))
	for i, r := range rows {
		require.NotNil(t, r.pointStorage())
		toDisk[i] = residentRow{lsn: uint64(i + 1), record: r}
	}
	require.NoError(t, d.flushResident(toDisk, 0))
	buf := new(historyScratch)
	for _, change := range []int{-1, 1, 3, 192} {
		for i, r := range makeRows(change) {
			equal, err := d.equalColdRecord(uint64(i+1), r, buf)
			require.NoError(t, err)
			require.Equal(t, i != change, equal, "item %d", i)
		}
	}
}
