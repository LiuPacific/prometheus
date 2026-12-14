// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bytes"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// Rows use both types for the same field name in different schemas. Include
// columnar scans, intact and split Point pages, and sparse attributes.
func generatedColumnInputs(t testing.TB, seed uint64) []Record {
	t.Helper()
	rng := rand.New(rand.NewPCG(1123, seed))
	attrs := func(text bool, width int) []nativeAttr {
		var out []nativeAttr
		for i := range width {
			if rng.IntN(4) != 0 {
				continue
			}
			a := nativeAttr{name: fmt.Sprintf("field%03d", i), isText: text != (i%2 == 0)}
			if a.isText {
				a.text = strings.Repeat("中", rng.IntN(8))
			} else {
				a.bits = rng.Uint64()
			}
			out = append(out, a)
		}
		return out
	}
	width := int(seed%4)*5 + 1
	point := func(text bool) nativePoint {
		return nativePoint{x: rng.Float64(), y: rng.Float64(), attrs: attrs(text, width)}
	}
	rows := []Record{{SeriesID: 1, Time: math.MinInt64, native: &nativeObservation{}}, {SeriesID: 2, Time: math.MaxInt64, native: &nativeObservation{}}}
	add := func(o *nativeObservation) {
		r := Record{SeriesID: uint64(len(rows) + 1), Time: int64(rng.Uint64()), native: o}
		if rng.IntN(3) == 0 {
			r.CRS = "EPSG:4326"
		}
		rows = append(rows, r)
	}
	points := make([]*nativeObservation, 72)
	for i := range points {
		o := &nativeObservation{point: point(i%2 == 0), attrs: attrs(i%2 == 1, width)}
		o.finishSizes()
		points[i] = o
	}
	pg := buildMemoryPointPage(points)
	for j, o := range points {
		add(&nativeObservation{pointPage: pg, pointSlot: uint32(j), wireFieldsBytes: o.wireFieldsBytes})
	}
	for j := range 16 {
		i := rng.IntN(len(points))
		add(&nativeObservation{pointPage: pg, pointSlot: uint32(i), wireFieldsBytes: points[i].wireFieldsBytes})
		o := &nativeObservation{scan: true, attrs: attrs(j%2 == 1, width)}
		o.columns = new(memberColumns)
		for range rng.IntN(65) {
			require.NoError(t, o.columns.add(point(j%2 == 0), nil))
		}
		o.columns.finish()
		o.finishSizes()
		add(o)
	}
	add(&nativeObservation{scan: true, columns: new(memberColumns)})
	return rows
}

func checkColumnEncoding(t *testing.T, rows []Record) {
	t.Helper()
	size, err := columnRowsSize(rows)
	require.NoError(t, err)
	wal, err := encodeColumnRows(nil, rows)
	require.NoError(t, err)
	require.Len(t, wal, size)
	disk, err := encodeDiskColumns(nil, rows)
	require.NoError(t, err)
	for _, page := range [][]byte{wal, disk} {
		decoded, err := decodeColumnRows(page)
		require.NoError(t, err)
		require.Len(t, decoded, len(rows))
		for i, r := range rows {
			require.Equal(t, r.SeriesID, decoded[i].SeriesID)
			require.Equal(t, r.Time, decoded[i].Time)
			require.Equal(t, r.CRS, decoded[i].CRS)
			require.True(t, recordsEqual(r, decoded[i]), "row %d", i)
		}
	}
}

func TestColumnEncodingMixedPages(t *testing.T) {
	for seed := range uint64(12) {
		rows := generatedColumnInputs(t, seed)
		checkColumnEncoding(t, rows)
		rows[5].native.wireFieldsBytes = 0
		checkColumnEncoding(t, rows[5:63])
	}
	rows := make([]Record, 2048)
	for i := range rows {
		a := nativeAttr{name: fmt.Sprintf("k%04d", i), bits: uint64(i)}
		rows[i] = Record{Time: int64(i), native: &nativeObservation{attrs: []nativeAttr{a}}}
	}
	checkColumnEncoding(t, rows)
}

type measuredColumnWriter struct{ total, maximum int }

func (w *measuredColumnWriter) Write(b []byte) (int, error) {
	w.total += len(b)
	w.maximum = max(w.maximum, len(b))
	return len(b), nil
}

func largeColumnInput(n int) []Record {
	values := make([]uint64, n)
	names := make([]string, n/2)
	names[0] = strings.Repeat("z", 2<<20)
	notes := memoryAttributeColumn{name: "note", isText: true, texts: names}
	for j := range names {
		notes.positions = append(notes.positions, uint32(j*2))
	}
	notes.compact(n)
	m := &memberColumns{x: make([]float64, n), y: make([]float64, n), attrs: []memoryAttributeColumn{
		notes,
		{name: "temperature", numbers: values},
		{name: "trace", numbers: []uint64{0, 0x7ff8000000000001}, positions: []uint32{0, uint32(n - 1)}},
	}}
	o := &nativeObservation{scan: true, columns: m}
	o.finishSizes()
	return []Record{{SeriesID: 1, Time: 1, native: o}}
}

func TestColumnEncodingBoundedScratch(t *testing.T) {
	rows := largeColumnInput(1 << 17)
	var a, b, c runtime.MemStats
	var output measuredColumnWriter
	runtime.ReadMemStats(&a)
	size, err := columnRowsSize(rows)
	runtime.ReadMemStats(&b)
	require.NoError(t, err)
	require.Greater(t, size, 5<<20)
	require.NoError(t, writeWALColumns(&output, rows))
	runtime.ReadMemStats(&c)
	require.Equal(t, size, output.total)
	require.LessOrEqual(t, output.maximum, 64<<10)
	require.Less(t, b.TotalAlloc-a.TotalAlloc, uint64(128<<10))
	require.Less(t, c.TotalAlloc-b.TotalAlloc, uint64(256<<10))
	t.Logf("payload=%d planning=%d encoding=%d largest_write=%d", size, b.TotalAlloc-a.TotalAlloc, c.TotalAlloc-b.TotalAlloc, output.maximum)
	// Re-read a large bitmap, a position list, and offsets crossing scratch boundaries.
	checkColumnEncoding(t, rows)
}

type shortColumnWrite struct{}

func (shortColumnWrite) Write(b []byte) (int, error) { return len(b) - 1, nil }

func TestColumnEncodingShortWrite(t *testing.T) {
	require.ErrorIs(t, writeWALColumns(shortColumnWrite{}, generatedColumnInputs(t, 0)), io.ErrShortWrite)
	_, err := columnRowsSize(nil)
	require.ErrorIs(t, err, errColumnPage)
	var out bytes.Buffer
	require.ErrorIs(t, writeDiskColumns(&out, []Record{{native: &nativeObservation{scan: true, columns: &memberColumns{count: 1}}}}), errColumnPage)
	require.Empty(t, out.Bytes())
}

func BenchmarkColumnEncoding(b *testing.B) {
	for _, tc := range []struct {
		name string
		rows []Record
	}{
		{"large", largeColumnInput(1 << 17)},
		{"mixed", generatedColumnInputs(b, 0)},
		{"wide", generatedColumnInputs(b, 3)},
	} {
		b.Run(tc.name+"/size", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := columnRowsSize(tc.rows); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(tc.name+"/write", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if err := writeWALColumns(io.Discard, tc.rows); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func queryPageFixture(t testing.TB, members int) []Record {
	t.Helper()
	rows := make([]Record, scanPageMembers/members)
	k := 0
	for i := range rows {
		o := &nativeObservation{scan: members > 1}
		if o.scan {
			o.columns = new(memberColumns)
		}
		for range members {
			point := nativePoint{x: float64(-12000+k) / 100, y: float64(5000+k%27) / 1000}
			if k%7 != 0 {
				point.attrs = []nativeAttr{{name: "reading", bits: math.Float64bits(float64(k%101) / 10)}}
			}
			if o.scan {
				require.NoError(t, o.columns.add(point, nil))
			} else {
				o.point = point
			}
			k++
		}
		if o.scan {
			o.columns.finish()
		}
		o.finishSizes()
		rows[i] = Record{SeriesID: uint64(i + 1), Time: 1700001000 + int64(i), CRS: "OGC:CRS84", native: o}
	}
	return rows
}

func BenchmarkReadSingleObservation(b *testing.B) {
	for _, m := range []int{1, 8, 128, 256} {
		rows := queryPageFixture(b, m)
		page, err := encodeDiskColumns(nil, rows)
		require.NoError(b, err)
		for _, subset := range []bool{false, true} {
			b.Run(fmt.Sprintf("members%d/subset%t", m, subset), func(b *testing.B) {
				q := NewQuery(View{}, nil, DefaultQueryLimits())
				if subset {
					q.projection = &columnProjection{fields: map[string]bool{"reading": true}, schema: MetricSchema{PointAttributes: map[string]string{"reading": "float64"}}}
				}
				var i int
				b.ReportAllocs()
				for b.Loop() {
					q.left = DefaultQueryLimits()
					q.memoryLeft = q.left.MaxBytes
					q.readBuffers = 0
					r, err := decodeColumnRow(page, i%len(rows), q)
					if err != nil || r.native.memberCount() != m {
						b.Fatalf("invalid row: %v", err)
					}
					i++
				}
				b.ReportMetric(float64(len(page)), "B/page")
			})
		}
	}
}

// Sparse text and numeric columns may switch between empty, full, and
// partial coverage within one compressed page. A query owns returned text.
func TestColumnRowBoundariesAndOwnedStrings(t *testing.T) {
	var rows []Record
	for j, n := range []int{0, 7, 8, 1, 31, 2, 9, 65, 0, 13, 120} {
		o := &nativeObservation{scan: true, columns: new(memberColumns)}
		for i := range n {
			p := nativePoint{x: float64(i) / 10, y: float64(j) / 10}
			if i == 0 && j%3 == 1 {
				p.attrs = append(p.attrs, nativeAttr{name: "rare", bits: math.Float64bits(math.Copysign(0, -1))})
			}
			if j%4 == 1 || i%3 == 0 {
				p.attrs = append(p.attrs, nativeAttr{name: "text", isText: true, text: strings.Repeat("轴", 3) + strconv.Itoa(j%3)})
			}
			if j%2 == 0 && i%5 != 0 {
				p.attrs = append(p.attrs, nativeAttr{name: "value", bits: math.Float64bits(float64(i+j) / 100)})
			}
			require.NoError(t, o.columns.add(p, nil))
		}
		o.columns.finish()
		o.finishSizes()
		rows = append(rows, Record{SeriesID: uint64(j + 1), Time: int64(-j), native: o, CRS: "EPSG:4326"})
	}
	page, err := encodeDiskColumns(nil, rows)
	require.NoError(t, err)
	borrowed, err := borrowDiskColumns(page)
	require.NoError(t, err)
	got := make([]Record, len(rows))
	for i, r := range rows {
		require.True(t, recordsEqual(r, borrowed[i]))
		q := NewQuery(View{}, nil, DefaultQueryLimits())
		got[i], err = decodeColumnRow(page, i, q)
		require.NoError(t, err)
		needed := q.readBuffers
		require.Equal(t, DefaultQueryLimits().MaxBytes-needed, q.memoryLeft)
		q = NewQuery(View{}, nil, DefaultQueryLimits())
		q.memoryLeft = needed - 1
		_, err = decodeColumnRow(page, i, q)
		require.ErrorIs(t, err, ErrQueryLimit)
		q = NewQuery(View{}, nil, DefaultQueryLimits())
		q.memoryLeft = needed
		_, err = decodeColumnRow(page, i, q)
		require.NoError(t, err)
		require.Zero(t, q.memoryLeft)
	}
	clear(page)
	for i, r := range rows {
		require.Equal(t, r.CRS, got[i].CRS)
		require.True(t, recordsEqual(r, got[i]), "row %d", i)
	}
}

// Every page is fully checked, including the logical wire charge and the
// member order. Only the identity tuple is needed by the recovery visitor.
func BenchmarkColumnValidation(b *testing.B) {
	for _, m := range []int{1, 8, 128, 256} {
		rows := queryPageFixture(b, m)
		for _, dense := range []bool{false, true} {
			if dense {
				j := 0
				for _, r := range rows {
					for k := range m {
						p := nativePoint{}
						if m == 1 {
							p = r.native.point
						}
						p.attrs = []nativeAttr{{name: "reading", bits: math.Float64bits(float64(j%997) / 100)}}
						if m == 1 {
							r.native.point = p
						} else {
							if k == 0 {
								r.native.columns.attrs = []memoryAttributeColumn{{name: "reading"}}
							}
							r.native.columns.attrs[0].numbers = append(r.native.columns.attrs[0].numbers, p.attrs[0].bits)
						}
						j++
					}
					r.native.finishSizes()
				}
			}
			page, err := encodeDiskColumns(nil, rows)
			require.NoError(b, err)
			b.Run(fmt.Sprintf("members%d/dense%t", m, dense), func(b *testing.B) {
				var check columnValidation
				b.ReportAllocs()
				for b.Loop() {
					if err := check.validate(page); err != nil || check.n != len(rows) {
						b.Fatalf("verification: %v", err)
					}
				}
				b.ReportMetric(float64(len(page)), "B/page")
			})
		}
	}
}
