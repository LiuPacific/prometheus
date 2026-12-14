// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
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
	return Record{
		SeriesID: uint64(n%3 + 1), Series: fmt.Sprintf("series-%d", n%3),
		Time: int64(n%7-3)*geoWindowWidth + int64(n), CRS: "OGC:CRS84", native: o,
	}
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
		require.True(t, recordsEqual(original, got), "LSN %d", sequence)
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

		require.LessOrEqual(t, len(page.x), memoryPointPageRows)
		require.Len(t, page.y, len(page.x))
		for _, column := range append(slices.Clone(page.observation), page.point...) {
			count := 0
			for j := range page.x {
				if _, ok := column.lookup(uint32(j)); ok {
					count++
				}
			}
			require.Equal(t, count, len(column.numbers)+len(column.texts))
			require.False(t, len(column.positions) > 0 && len(column.present) > 0)
			if count == len(page.x) {
				require.Empty(t, column.present)
				require.Empty(t, column.positions)
			}
			require.LessOrEqual(t, len(column.present), (memoryPointPageRows+63)/64)
		}
	}
	checkMemoryPartRecords(t, p, want)
	// Independently retained query records survive reuse of a disk writer's scratch.
	retained := p.record(0)
	var scratch memoryRecordScratch
	for i := range p.count() {
		got := p.recordInto(i, &scratch)
		require.True(t, recordsEqual(want[p.lsn(i)], got))
		metadata := p.metadata(i)
		require.Nil(t, metadata.native)

		require.Equal(t, got.Time, metadata.Time)
	}
	require.True(t, recordsEqual(want[p.lsn(0)], retained))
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
				type headKey struct {
					at  int64
					lsn uint64
				}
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
			if len(page.x) == 1 {
				require.Empty(t, column.positions)
			} else {
				require.Len(t, column.positions, 1)
			}
			values += len(column.numbers)
		}
	}
	require.Equal(t, len(rows), values)
	require.Less(t, p.bytes, estimateMemoryPartBytes(rows))

	large := &nativeObservation{scan: true, columns: testColumns(make([]nativePoint, 10000)...)}
	large.finishSizes()
	empty := &nativeObservation{scan: true, columns: new(memberColumns)}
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

func newIndexPages(rows, cardinality int, series func(int) string, index func(int) int) []*headPage {
	keys := make([]seriesIndex, cardinality)
	for i := range keys {
		keys[i] = seriesIndex{name: series(i), id: uint64(i + 1)}
		keys[i].order = seriesOrder(keys[0].name, keys[i].name)
	}
	var pages []*headPage
	for base := 0; base < rows; base += locationRows {
		p := &headPage{first: uint64(1 + base), rows: make([]headRow, min(rows-base, locationRows))}
		for i := range p.rows {
			id := index(base+i) % cardinality
			p.rows[i].value = memoryPartRow{
				index: &keys[id], time: int64(base + i), sequence: p.first + uint64(i), payload: 24,
			}
		}
		pages = append(pages, p)
	}
	return pages
}

func BenchmarkPagePartIndex(b *testing.B) {
	const n = 25000
	label := func(i int) string {
		return fmt.Sprintf("{\"group\":\"vehicle\",\"source\":\"unit-%06d\",\"type\":\"sample\"}", i)
	}
	plain := func(i int) string { return fmt.Sprintf("%08x", uint32(i)*2654435761) }
	grouped := func(i int) int { return (i/50*153)%500*50 + i%50 }
	jumbled := func(i int) int { return i * 10301 % n }
	for _, tc := range []struct {
		name   string
		series int
		key    func(int) string
		at     func(int) int
	}{
		{"runs", n, label, grouped},
		{"shuffled", n, label, jumbled},
		{"short", n, plain, jumbled},
		{"mixed", 500, label, jumbled},
		{"hot", 1, label, grouped},
		{"sorted", n, label, func(i int) int { return i }},
	} {
		b.Run(tc.name, func(b *testing.B) {
			pages := newIndexPages(n, tc.series, tc.key, tc.at)
			b.ReportAllocs()
			for b.Loop() {
				p := buildPagePart(pages, n, time.Time{}, nil, nil, 1)
				if len(p.byLSN) != n {
					b.Fatal("missing input")
				}
			}
		})
	}
}

func TestPagePartOrder(t *testing.T) {
	const n = 1907
	for _, name := range []string{"dense", "gaps", "reversed", "windows"} {
		t.Run(name, func(t *testing.T) {
			keys := []string{"a", "aa", "\x00", "\xff", "", "a\x00", "a\x00\x00", "a\x00a", "abc", "abcdefghi", "abcdefghj", "汉字", "汉字1", "汉語", "1", "2", "12"}
			pages := newIndexPages(n, len(keys), func(i int) string { return "prefix of many bytes:" + keys[i] }, func(i int) int { return i * 5 })
			wins := 1
			want := make([]memoryPartRow, 0, n)
			for j, p := range pages {
				if name == "gaps" {
					p.first += uint64(8 * j)
				}
				if name == "windows" {
					p.window = int64(j%5) - 2
					wins = len(pages)
				}
				for i := range p.rows {
					v := &p.rows[i].value
					v.sequence = p.first + uint64(i)
					v.time = p.window*geoWindowWidth + int64((len(p.rows)-i)%23)
					want = append(want, *v)
				}
			}
			if name == "reversed" {
				slices.Reverse(pages)
			}
			part := buildPagePart(pages, n, time.Time{}, nil, nil, wins)
			for i, j := range part.byLSN {
				require.Equal(t, want[i], part.rows[j])
			}
			slices.SortFunc(want, func(a, b memoryPartRow) int {
				return compareMemoryKeys(geoWindow(a.time), a.index.name, a.time, a.sequence, geoWindow(b.time), b.index.name, b.time, b.sequence)
			})
			require.Equal(t, want, part.rows)
			require.Equal(t, n*24, part.logicalBytes)
		})
	}
}

func FuzzPagePartOrder(f *testing.F) {
	f.Add([]byte("c\aab\x00\xff"), uint16(1024), uint8(0))
	f.Add([]byte("zyx"), uint16(128), uint8(128))
	f.Add([]byte("x"), uint16(2179), uint8(1))
	f.Add([]byte("aa12345678\x00zz"), uint16(8193), uint8(4))
	f.Fuzz(func(t *testing.T, raw []byte, count uint16, shared uint8) {
		if len(raw) == 0 || len(raw) > 512 {
			return
		}
		prefix := strings.Repeat("z", int(shared))
		n := int(count) % 9000
		// Include bytewise ties (short strings, zero padding, long prefixes),
		// repeated timestamps, arbitrary bytes and nonzero LSN origins.
		pages := newIndexPages(n, len(raw), func(i int) string {
			return prefix + string(raw[i:i+min(int(raw[i])%17, len(raw)-i)])
		}, func(i int) int { return i * 173 })
		for _, p := range pages {
			p.first += math.MaxUint64 - uint64(n)
			for i := range p.rows {
				v := &p.rows[i].value
				v.sequence = p.first + uint64(i)
				v.time = int64(raw[i%len(raw)])
			}
		}
		part := buildPagePart(pages, n, time.Time{}, nil, nil, 1)
		for i, j := range part.byLSN {
			if part.rows[j] != pages[i/locationRows].rows[i%locationRows].value {
				t.Fatalf("incorrect LSN mapping at %d", i)
			}
			if i == 0 {
				continue
			}
			a, b := part.rows[i-1], part.rows[i]
			if compareMemoryKeys(0, a.index.name, a.time, a.sequence, 0, b.index.name, b.time, b.sequence) >= 0 {
				t.Fatalf("incorrect key order at %d", i)
			}
		}
	})
}

// The common prefix can end on either side of the pivot or at the
// abbreviation cap. Truncating a sort key may create ties, not inversions.
func TestSeriesOrder(t *testing.T) {
	keys := []string{"", "\x00", "\x00\x00", "a", "a\x00", "a\x00a", "a\xff", "\xff", "北京", "北海"}
	for _, n := range []int{1, 6, 7, 8, 125, 126, 127, 128, 129, 255} {
		s := strings.Repeat("p", n)
		keys = append(keys, s, s+"\x00", s+"m", s+"x", s+"\xff", s+"m0000000a", s+"m0000000b")
	}
	slices.Sort(keys)
	for _, pivot := range keys {
		var last uint64
		for _, name := range keys {
			current := seriesOrder(pivot, name)
			if current < last {
				t.Fatalf("inverted sort order at %q with pivot %q", name, pivot)
			}
			last = current
		}
	}
}

func FuzzSeriesOrder(f *testing.F) {
	f.Add("a", "ab", "aa", uint8(0))
	f.Add("\x00\xff", "\xff", "\x00", uint8(126))
	f.Add("abcdef", "abc", "", uint8(127))
	f.Fuzz(func(t *testing.T, pivot, a, b string, n uint8) {
		if len(pivot)+len(a)+len(b) > 4096 {
			return
		}
		prefix := strings.Repeat("p", int(n))
		x, y := seriesOrder(prefix+pivot, prefix+a), seriesOrder(prefix+pivot, prefix+b)
		if x < y && a >= b || x > y && a <= b {
			t.Fatal("abbreviated keys invert lexical order")
		}
	})
}
