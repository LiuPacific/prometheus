// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func memoryPartTestPoint(n int) Record {
	o := &nativeObservation{point: nativePoint{x: float64(n % 179), y: -float64(n % 89)}}
	if n%3 != 0 {
		o.attrs = append(o.attrs, nativeAttr{name: "optional", bits: 0})
	}
	if n%2 == 0 {
		o.attrs = append(o.attrs, nativeAttr{name: "typed", isText: true, text: ""})
	} else {
		o.attrs = append(o.attrs, nativeAttr{name: "typed", bits: 0x7ff8000000001234})
	}
	o.point.attrs = []nativeAttr{{name: "number", bits: uint64(n)}}
	if n%5 == 0 {
		o.point.attrs = append(o.point.attrs, nativeAttr{name: "text", isText: true, text: fmt.Sprintf("value-%d", n)})
	}
	if n == 0 {
		o.point.x = math.Copysign(0, -1)
	}
	o.finishSizes()
	return Record{SeriesID: uint64(n%3 + 1), Series: fmt.Sprintf("series-%d", n%3),
		Time: int64(n%7-3)*geoWindowWidth + int64(n), CRS: "OGC:CRS84", native: o}
}

func checkMemoryPartRecords(t *testing.T, p *memoryPart, want map[uint64]Record) {
	t.Helper()
	require.Equal(t, len(want), p.count())
	var previous uint64
	for i, at := range p.byLSN {
		sequence := p.lsn(at)
		if i != 0 {
			require.Greater(t, sequence, previous)
		}
		previous = sequence
		found, ok := p.findLSN(sequence)
		require.True(t, ok)
		require.Equal(t, at, found)
		original, ok := want[sequence]
		require.True(t, ok)
		got := p.record(at)
		require.Equal(t, original.Series, got.Series)
		require.Equal(t, original.SeriesID, got.SeriesID)
		require.Equal(t, original.Time, got.Time)
		require.Equal(t, original.CRS, got.CRS)
		body, err := recordBody(got)
		require.NoError(t, err)
		expected, err := recordBody(original)
		require.NoError(t, err)
		require.Equal(t, expected, body, "LSN %d", sequence)
	}
	_, ok := p.findLSN(0)
	require.False(t, ok)
	_, ok = p.findLSN(math.MaxUint64)
	require.False(t, ok)
	bytes, borrowed := p.indexBytes, 0
	seen := make(map[*memoryPage]struct{})
	for _, page := range p.pages {
		_, duplicate := seen[page]
		require.False(t, duplicate)
		seen[page] = struct{}{}
		bytes += page.bytes
		borrowed += page.sourceBytes
	}
	require.Equal(t, bytes, p.bytes)
	require.Equal(t, borrowed, p.sourceBytes)
}

func TestMemoryPartPointColumnsRoundTrip(t *testing.T) {
	rows := make([]residentRow, memoryPointPageRows+3)
	want := make(map[uint64]Record, len(rows))
	for i := range rows {
		sequence := uint64(1000 + len(rows) - i)
		rows[i] = residentRow{sequence, memoryPartTestPoint(i)}
		want[sequence] = rows[i].record
	}
	originalOrder := slices.Clone(rows)
	oldest := time.Unix(100, 0)
	p := buildMemoryPart(rows, oldest)
	require.Equal(t, originalOrder, rows)
	require.Equal(t, oldest, p.oldest)
	require.Len(t, p.pages, 2)
	require.Zero(t, p.sourceBytes)
	for _, page := range p.pages {
		require.Nil(t, page.scan)
		require.Nil(t, page.body)
		require.LessOrEqual(t, len(page.x), memoryPointPageRows)
		require.Equal(t, len(page.x), len(page.y))
		for _, column := range append(slices.Clone(page.observation), page.point...) {
			require.Equal(t, len(column.positions), len(column.numbers)+len(column.texts))
			require.LessOrEqual(t, len(column.present), (memoryPointPageRows+63)/64)
		}
	}
	checkMemoryPartRecords(t, p, want)
	// Independently retained query records survive reuse of a disk writer's scratch.
	retained := p.record(0)
	retainedBody, err := recordBody(retained)
	require.NoError(t, err)
	var scratch memoryRecordScratch
	for i := range p.count() {
		got := p.recordInto(i, &scratch)
		body, err := recordBody(got)
		require.NoError(t, err)
		expected, err := recordBody(want[p.lsn(i)])
		require.NoError(t, err)
		require.Equal(t, expected, body)
		metadata := p.metadata(i)
		require.Nil(t, metadata.native)
		require.Nil(t, metadata.Body)
		require.Equal(t, got.Time, metadata.Time)
	}
	body, err := recordBody(retained)
	require.NoError(t, err)
	require.Equal(t, retainedBody, body)
}

func TestMemoryPartScansAndOpaqueRemainShared(t *testing.T) {
	full := &nativeObservation{scan: true, members: []nativePoint{
		{x: 3, y: 4, attrs: []nativeAttr{{name: "nan", bits: 0x7ff8000000004321}}},
		{x: 1, y: 2}, {x: 3, y: 4, attrs: []nativeAttr{{name: "nan", bits: 0x7ff8000000004321}}},
	}}
	full.finishSizes()
	empty := &nativeObservation{scan: true}
	empty.finishSizes()
	opaque := []byte{8, 1, 26, 0, 0xf8, 0x07, 1} // Preserve even unknown historical fields verbatim.
	rows := []residentRow{
		{1, Record{Series: "scan", Time: 1, native: full}},
		{2, Record{Series: "scan", Time: 2, native: empty}},
		{3, Record{Series: "legacy", Time: 3, Body: opaque}},
		{4, Record{Series: "scan", Time: 4, native: full}},
		{5, Record{Series: "legacy", Time: 5, Body: []byte{}}},
	}
	p := buildMemoryPart(rows, time.Unix(7, 0))
	want := make(map[uint64]Record)
	for _, row := range rows {
		want[row.lsn] = row.record
		at, ok := p.findLSN(row.lsn)
		require.True(t, ok)
		got := p.record(at)
		if row.record.native != nil {
			require.Same(t, row.record.native, got.native)
		} else {
			require.Equal(t, row.record.Body, got.Body)
			if len(got.Body) > 0 {
				require.Same(t, &row.record.Body[0], &got.Body[0])
			}
		}
	}
	checkMemoryPartRecords(t, p, want)
	require.Len(t, p.pages, 4, "the repeated immutable scan shares one page")
	require.Equal(t, full.retainedBytes+empty.retainedBytes+cap(opaque), p.sourceBytes)
	// The merge retains page identity as well as the complete scan's identity.
	merged := mergeMemoryParts([]*memoryPart{nil, p, buildMemoryPart(nil, time.Time{})})
	require.Equal(t, p.oldest, merged.oldest)
	require.Equal(t, p.pages, merged.pages)
	for i := range p.rows {
		require.Same(t, p.rows[i].page, merged.rows[i].page)
	}
	checkMemoryPartRecords(t, merged, want)
	checkMemoryPartRecords(t, p, want)
}

func TestMemoryPartMergeSortedIndexes(t *testing.T) {
	const count, groups = 1031, 17
	inputs := make([][]residentRow, groups)
	want := make(map[uint64]Record, count)
	for i := range count {
		r := memoryPartTestPoint(i)
		// Include equal series/time keys with distinct publication sequences;
		// snapshots still filter them by their own sequence boundary.
		if i%11 == 0 {
			r.Series, r.Time = "same-key", -1
		}
		sequence := uint64(count - i)
		inputs[i%groups] = append(inputs[i%groups], residentRow{sequence, r})
		want[sequence] = r
	}
	parts := make([]*memoryPart, groups)
	originalIndexes := make([][]memoryPartRow, groups)
	for i := range parts {
		parts[i] = buildMemoryPart(inputs[i], time.Unix(int64(100+i), 0))
		originalIndexes[i] = slices.Clone(parts[i].rows)
	}
	// Two levels ensure that merging already merged parts preserves old pages.
	left := mergeMemoryParts(parts[:8])
	right := mergeMemoryParts(parts[8:])
	merged := mergeMemoryParts([]*memoryPart{right, nil, left})
	require.Equal(t, time.Unix(100, 0), merged.oldest)
	checkMemoryPartRecords(t, merged, want)
	for i, part := range parts {
		require.Equal(t, originalIndexes[i], part.rows)
		for _, page := range part.pages {
			require.Contains(t, merged.pages, page)
		}
	}
	ordered := make([]residentRow, 0, count)
	for sequence, record := range want {
		ordered = append(ordered, residentRow{sequence, record})
	}
	slices.SortFunc(ordered, func(a, b residentRow) int {
		return compareMemoryKeys(geoWindow(a.record.Time), a.record.Series, a.record.Time, a.lsn,
			geoWindow(b.record.Time), b.record.Series, b.record.Time, b.lsn)
	})
	for i, row := range ordered {
		require.Equal(t, row.lsn, merged.lsn(i))
		old, ok := parts[(count-int(row.lsn))%groups].findLSN(row.lsn)
		require.True(t, ok)
		require.Same(t, parts[(count-int(row.lsn))%groups].rows[old].page, merged.rows[i].page)
	}
}

func TestMemoryPartVisitSeriesAcrossWindows(t *testing.T) {
	times := []int64{-geoWindowWidth - 1, -geoWindowWidth, -1, 0, 1, geoWindowWidth - 1, geoWindowWidth, geoWindowWidth + 1}
	var rows []residentRow
	for i, at := range times {
		for _, series := range []string{"a", "b"} {
			r := memoryPartTestPoint(i)
			r.Series, r.Time = series, at
			rows = append(rows, residentRow{uint64(100 - len(rows)), r})
		}
	}
	p := buildMemoryPart(rows, time.Time{})
	for _, series := range []string{"a", "b", "absent"} {
		for _, interval := range [][2]int64{{math.MinInt64, math.MaxInt64}, {-1, 0}, {0, geoWindowWidth}, {geoWindowWidth, 1}} {
			for _, through := range []uint64{0, 90, math.MaxUint64} {
				var expected, got []headKey
				for _, row := range rows {
					if row.record.Series == series && row.record.Time >= interval[0] && row.record.Time <= interval[1] && row.lsn <= through {
						expected = append(expected, headKey{row.record.Time, row.lsn})
					}
				}
				err := p.visitSeries(series, interval[0], interval[1], through, func(at int64, sequence uint64) error {
					got = append(got, headKey{at, sequence})
					return nil
				})
				require.NoError(t, err)
				require.Equal(t, expected, got)
			}
		}
	}
	wantError := errors.New("stop visiting")
	visited := 0
	err := p.visitSeries("a", math.MinInt64, math.MaxInt64, math.MaxUint64, func(int64, uint64) error {
		visited++
		return wantError
	})
	require.ErrorIs(t, err, wantError)
	require.Equal(t, 1, visited)
}

func TestMemoryPartSparseColumnsAndConstructionEstimate(t *testing.T) {
	rows := make([]residentRow, 2*memoryPointPageRows+1)
	for i := range rows {
		o := &nativeObservation{point: nativePoint{attrs: []nativeAttr{{name: fmt.Sprintf("field-%d", i), bits: uint64(i)}}}}
		o.finishSizes()
		rows[i] = residentRow{uint64(i + 1), Record{Series: "sparse", Time: int64(i), native: o}}
	}
	p := buildMemoryPart(rows, time.Time{})
	values := 0
	for _, page := range p.pages {
		for _, column := range page.point {
			require.Len(t, column.positions, 1)
			values += len(column.numbers)
		}
	}
	require.Equal(t, len(rows), values)
	require.Less(t, p.bytes, estimateMemoryPartBytes(rows))

	large := &nativeObservation{scan: true, members: make([]nativePoint, 10000)}
	large.finishSizes()
	empty := &nativeObservation{scan: true}
	empty.finishSizes()
	largeRows := []residentRow{{1, Record{native: large}}}
	emptyRows := []residentRow{{1, Record{native: empty}}}
	require.Equal(t, estimateMemoryPartBytes(emptyRows), estimateMemoryPartBytes(largeRows), "scan size does not consume construction scratch")
	part := buildMemoryPart(largeRows, time.Time{})
	require.Equal(t, large.retainedBytes, part.sourceBytes)
	require.Less(t, part.bytes-part.sourceBytes, estimateMemoryPartBytes(largeRows))

	for _, emptyPart := range []*memoryPart{nil, buildMemoryPart(nil, time.Time{}), mergeMemoryParts(nil)} {
		require.Zero(t, emptyPart.count())
		_, ok := emptyPart.findLSN(1)
		require.False(t, ok)
		require.NoError(t, emptyPart.visitSeries("any", 0, 1, 1, func(int64, uint64) error {
			t.Fatal("empty part visited a row")
			return nil
		}))
	}
}
