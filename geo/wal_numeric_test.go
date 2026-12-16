// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"io"
	"math"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFixedColumnPrecision(t *testing.T) {
	for id, scale := range decimalScales {
		for width := 1; width <= 4; width++ {
			limit := int64(1) << (8*width - 1)
			var raw []byte
			for _, v := range []int64{1, -limit, limit - 1, -1, 0, limit / 2} {
				raw = little.AppendUint64(raw, math.Float64bits(float64(v)/scale))
			}
			before := slices.Clone(raw)
			packed, ok := packFixedColumn(raw)
			require.True(t, ok)
			require.Len(t, packed, 6*width+1)
			require.Equal(t, byte(id), packed[len(packed)-1])
			c := columnDescriptor{data: packed, width: width, scale: scale}
			for k := range 6 {
				require.Equal(t, little.Uint64(before[8*k:]), c.fixedValue(k))
			}
		}
	}
	for _, v := range []float64{math.Copysign(0, -1), math.NaN(), math.Inf(-1), math.Inf(1), math.SmallestNonzeroFloat64, math.MaxFloat64, math.Pi, 1 << 31} {
		for _, idx := range []int{0, 1, 23} {
			raw := make([]byte, 24*8)
			little.PutUint64(raw[idx*8:], math.Float64bits(v))
			before := slices.Clone(raw)
			data, ok := packFixedColumn(raw)
			require.False(t, ok)
			require.Equal(t, before, data)
			require.Equal(t, before, raw)
		}
	}
}

func FuzzFixedColumn(f *testing.F) {
	f.Add([]byte{})
	f.Add(make([]byte, 256))
	f.Add(bytes.Repeat(little.AppendUint64(nil, math.Float64bits(350.157)), 193))
	f.Add(bytes.Repeat(little.AppendUint64(nil, math.Float64bits(-1.23)), 16))
	f.Fuzz(func(t *testing.T, b []byte) {
		raw := slices.Clone(b)
		packed, ok := packFixedColumn(raw)
		if !ok {
			require.Equal(t, b, raw)
			return
		}
		n := len(b) / 8
		require.Len(t, b, n*8)
		require.Less(t, len(packed), len(b))
		c := columnDescriptor{count: n, data: packed}
		require.NoError(t, c.parseFixed())
		var cur stepCursor
		for k := range n {
			var v uint64
			if c.width < 0 {
				v = cur.valueAt(&c, k)
			} else {
				v = c.fixedValue(k)
			}
			if v != little.Uint64(b[8*k:]) {
				t.Fatalf("lost bits at %d", k)
			}
		}
	})
}

func TestInvalidFixedColumn(t *testing.T) {
	const count = 10
	makeColumn := func(n int, id, flags byte) []byte {
		b := make([]byte, 25+n)
		b[0] = columnFixed | columnX | flags
		little.PutUint32(b[5:], count)
		little.PutUint32(b[9:], count*8)
		little.PutUint32(b[13:], uint32(n))
		if n > 0 {
			b[len(b)-1] = id
		}
		little.PutUint32(b[17:], crc32.Checksum(b[25:], checksums))
		little.PutUint32(b[21:], crc32.Checksum(b[:21], checksums))
		return b
	}
	for _, n := range []int{0, 1, 9, 10, 12, 20, 49, 51, 80} {
		_, _, err := readColumnDescriptor(makeColumn(n, 0, 0), 1, count)
		require.ErrorIs(t, err, errColumnPage, "stored bytes %d", n)
	}
	for _, flag := range []byte{columnText, columnPacked, columnDecimal, columnDelta} {
		_, _, err := readColumnDescriptor(makeColumn(31, 1, flag), 1, count)
		require.ErrorIs(t, err, errColumnPage)
	}
	_, _, err := readColumnDescriptor(makeColumn(31, byte(len(decimalScales)), 0), 1, count)
	require.ErrorIs(t, err, errColumnPage)
	c, tail, err := readColumnDescriptor(makeColumn(31, 2, 0), 1, count)
	require.NoError(t, err)
	require.Empty(t, tail)
	require.Equal(t, 3, c.width)
	require.Equal(t, 100.0, c.scale)
}

func numericWALRows(t testing.TB, n int) []Record {
	t.Helper()
	rows := make([]Record, 3)
	for i := range rows {
		m := &memberColumns{}
		if i != 1 {
			for j := range n {
				p := nativePoint{x: float64(j%171-85) / 100, y: float64(j%355-177) / 10000}
				if j%2 == 0 {
					p.attrs = append(p.attrs, nativeAttr{name: "even", bits: math.Float64bits(float64(j) / 10)})
				}
				if j%49 == 0 {
					p.attrs = append(p.attrs, nativeAttr{name: "rare", bits: math.Float64bits(float64(-j))})
				}
				if j%393 == 0 {
					p.attrs = append(p.attrs, nativeAttr{name: "text", text: "track", isText: true})
				}
				p.attrs = append(p.attrs, nativeAttr{name: "value", bits: math.Float64bits(math.Pi + float64(j))})
				if err := m.add(p, nil); err != nil {
					t.Fatal(err)
				}
			}
		}
		m.finish()
		o := &nativeObservation{scan: true, columns: m}
		o.finishSizes()
		rows[i] = Record{SeriesID: 1, Series: "track", Time: int64(1 + i), native: o}
	}
	return rows
}

func numericWALFrame(t testing.TB, h segmentHeader, rows []Record, fit bool) []byte {
	t.Helper()
	var plan walPlan
	require.NoError(t, plan.add(1, rows))
	size := plan.bytes
	if !fit {
		size--
	}
	b := newWALBuffer(size, 0, 0, nil)
	var dst bytes.Buffer
	require.NoError(t, b.encode(&dst, plan, 1, 0, h.store, h.number, h.writers, rows))
	require.NoError(t, b.flush())
	require.Equal(t, plan.bytes-b.saved, dst.Len())
	require.Equal(t, b.written, dst.Len())
	require.LessOrEqual(t, b.peak, size)
	if fit {
		require.Positive(t, b.saved)
		require.NoError(t, b.encode(&shortWAL{}, plan, 1, 0, h.store, h.number, h.writers, rows))
		require.ErrorIs(t, b.flush(), io.ErrShortWrite)
	} else {
		require.Zero(t, b.saved)
	}
	return dst.Bytes()
}

func TestFixedWALFrameAndStream(t *testing.T) {
	h := segmentHeader{first: 1, store: 123, number: 1, writers: 1, groups: 8}
	// More than 1024 values in both a bitmap and a sparse position list.
	rows := numericWALRows(t, 25100)
	for _, fit := range []bool{true, false} {
		raw := numericWALFrame(t, h, rows, fit)
		for _, cut := range []int{0, 51, 60, len(raw) / 2, len(raw) - 1} {
			_, err := columnFrame(raw[:cut], h, 0)
			require.ErrorIs(t, err, io.ErrUnexpectedEOF)
		}
		f, err := columnFrame(raw, h, 0)
		require.NoError(t, err)
		require.Equal(t, len(raw), f.size)
		c := chunkDisk{disk: &disk{seriesNames: make(map[uint64]string)}, workBytes: 8 << 20}
		var got []Record
		require.NoError(t, c.readFrame(f, 0, func(n uint64, r Record) error {
			require.Equal(t, uint64(len(got)+1), n)
			got = append(got, r)
			return nil
		}))
		checkRecords(t, rows, got)
		raw[len(raw)/2] ^= 1
		_, err = columnFrame(raw, h, 0)
		require.Error(t, err)
	}
}

func TestFixedWALDualRecovery(t *testing.T) {
	rows := numericWALRows(t, 4097)
	for _, mode := range []string{"wal", "memory"} {
		dir := t.TempDir()
		prepareLanes(t, dir, 4, func(h segmentHeader, lanes *[2][]byte) {
			lanes[0] = numericWALFrame(t, h, rows, true)
			r := testPoint("other", 5, 3)
			r.SeriesID = 4
			group := []Record{r}
			var p walPlan
			require.NoError(t, p.add(4, group))
			b := newWALBuffer(47, 1, 0, nil)
			var dst bytes.Buffer
			require.NoError(t, b.encode(&dst, p, 4, 1, h.store, h.number, h.writers, group))
			require.NoError(t, b.flush())
			lanes[1] = dst.Bytes()
		})
		cfg := testOptions(mode)
		cfg.FlushWorkBytes = 256 << 10
		for range 2 {
			s, err := Open(dir, cfg)
			require.NoError(t, err)
			require.Equal(t, uint64(4), s.Snapshot().lsn)
			got, err := s.Snapshot().Range(t.Context(), "track", 0, 9)
			require.NoError(t, err)
			checkRecords(t, rows, got)
			require.NoError(t, s.Close())
		}
	}
}

func TestIndexedIntegerSteps(t *testing.T) {
	for _, n := range []int{64, 65, 127, 128, 129, 16391} {
		raw := make([]byte, 0, 8*n)
		base := int64(700000)
		for i := range n {
			switch i % 31 {
			case 9:
				base = math.MinInt32
			case 10:
				base = math.MaxInt32
			case 11:
				base = 700000
			case 14:
				base -= 128
			case 15:
				base -= 127
			case 16:
				base += 127
			case 17:
				base += 128
			default:
				base += 3
			}
			raw = little.AppendUint64(raw, math.Float64bits(float64(base)/1000))
		}
		packed, ok := packFixedColumn(slices.Clone(raw))
		require.True(t, ok)
		require.Less(t, len(packed), 3*n)
		c := columnDescriptor{count: n, data: packed}
		require.NoError(t, c.parseFixed())
		require.Equal(t, stepWidth, c.width)
		var cur stepCursor
		check := func(k int) {
			require.Equal(t, little.Uint64(raw[8*k:]), cur.valueAt(&c, k), "item %d", k)
		}
		for i := range n {
			check(i)
		}
		for i := n - 1; i >= 0; i-- {
			check(i)
		}
		for i := range n {
			check(i * 37 % n)
		}
		for _, off := range []int{0, 4 * ((n - 1) / stepGroup), 4 * ((n + stepGroup - 1) / stepGroup), len(packed) - 1} {
			bad := slices.Clone(packed)
			bad[off] ^= 0x7f
			d := columnDescriptor{count: n, data: bad}
			require.ErrorIs(t, d.parseFixed(), errColumnPage)
		}
		for _, size := range []int{0, 1, n, len(packed) - 1, len(packed) + 1} {
			bad := make([]byte, size)
			copy(bad, packed)
			if size > 0 {
				bad[size-1] = packed[len(packed)-1]
			}
			d := columnDescriptor{count: n, data: bad}
			require.ErrorIs(t, d.parseFixed(), errColumnPage)
		}
	}
}

// Constant runs, changes of direction and full-range jumps can share a
// column. A reader may land anywhere in the middle of one of these runs.
func TestIndexedIntegerRuns(t *testing.T) {
	for _, n := range []int{64, 65, 95, 127, 128, 129, 32801} {
		raw := make([]byte, 0, 8*n)
		for i := range n {
			x := 731637 + 31*i
			switch {
			case i == 63:
				x = math.MinInt32
			case i == 64:
				x = math.MaxInt32
			case i >= 137 && i <= 193:
				x = 987615
			case i%173 > 86:
				x = 2310895 - 19*i
			}
			raw = little.AppendUint64(raw, math.Float64bits(float64(x)/1000))
		}
		packed, ok := packFixedColumn(slices.Clone(raw))
		require.True(t, ok)
		require.Less(t, len(packed), n)
		c := columnDescriptor{data: packed, count: n}
		require.NoError(t, c.parseFixed())
		require.Equal(t, runWidth, c.width)
		var cur stepCursor
		for _, step := range []int{1, -1, 37} {
			for j := range n {
				k := (j*step + n) % n
				got := cur.valueAt(&c, k)
				if got != little.Uint64(raw[8*k:]) {
					t.Fatalf("decoded wrong bits at %d of %d", k, n)
				}
			}
		}
	}
}

func TestIndexedIntegerRunWrap(t *testing.T) {
	for _, sign := range []int64{1, -1} {
		for split := 2; split <= 9; split++ {
			raw := make([]byte, 0, 8*stepGroup)
			for i := range stepGroup {
				x := int32(sign * (math.MaxInt32 + 1 + int64(i-split)))
				raw = little.AppendUint64(raw, math.Float64bits(float64(x)))
			}
			packed, ok := packFixedColumn(slices.Clone(raw))
			require.True(t, ok)
			c := columnDescriptor{data: packed, count: stepGroup}
			require.NoError(t, c.parseFixed())
			require.Equal(t, runWidth, c.width)
			var cur stepCursor
			for i := range stepGroup {
				require.Equal(t, little.Uint64(raw[i*8:]), cur.valueAt(&c, i))
			}
		}
	}
}

func TestInvalidIntegerRuns(t *testing.T) {
	raw := make([]byte, 0, 129*8)
	for k := range 129 {
		raw = little.AppendUint64(raw, math.Float64bits(float64(543210+1234*k)))
	}
	packed, ok := packFixedColumn(raw)
	require.True(t, ok)
	const dir = 12
	const group = 4 + 1 + 2 // absolute, 63 differences, two-byte step
	require.Len(t, packed, dir+2*group+4+1)
	for _, corrupt := range []func([]byte){
		func(b []byte) { b[len(b)-1] |= stepScale },
		func(b []byte) { b[len(b)-1] |= 0x30 },
		func(b []byte) { b[0]++ },
		func(b []byte) { b[4]-- },
		func(b []byte) { b[8]++ },
		func(b []byte) { b[dir+4] = 0 },
		func(b []byte) { b[dir+4] = 0x7f }, // uninitialized step
		func(b []byte) { b[dir+4] = 0xbf },
		func(b []byte) { b[dir+4]-- },
		func(b []byte) { b[dir+6] = 0 },
		func(b []byte) { b[dir+group+4] = 0xc0 },
		func(b []byte) { little.PutUint32(b[dir:], math.MaxInt32) },
		func(b []byte) { little.PutUint32(b[dir:], 1<<31); b[dir+5] |= 1 },
	} {
		b := slices.Clone(packed)
		corrupt(b)
		c := columnDescriptor{count: 129, data: b}
		require.ErrorIs(t, c.parseFixed(), errColumnPage)
	}
	for delta := -len(packed); delta < 2*maxRunBytes; delta++ {
		if delta == 0 {
			continue
		}
		b := make([]byte, len(packed)+delta)
		copy(b, packed)
		if len(b) > 0 {
			b[len(b)-1] = runScale
		}
		c := columnDescriptor{count: 129, data: b}
		require.ErrorIs(t, c.parseFixed(), errColumnPage)
	}
}

func TestRunStepsRepeatAndExtremeJumps(t *testing.T) {
	for _, p := range []struct{ period, width int }{
		{29, stepWidth}, // frequent jumps cost more than regular steps.
		{97, runWidth},
	} {
		var raw []byte
		for i := range 4097 {
			x := float64(201 + i*7)
			switch i % p.period {
			case 1:
				x = math.MaxInt32
			case 2:
				x = math.MinInt32
			case 3:
				x = math.MaxInt32
			case 8, 20:
				x -= 7
			}
			raw = little.AppendUint64(raw, math.Float64bits(x))
		}
		packed, ok := packFixedColumn(slices.Clone(raw))
		require.True(t, ok)
		c := columnDescriptor{data: packed, count: len(raw) / 8}
		require.NoError(t, c.parseFixed())
		require.Equal(t, p.width, c.width)
		var cur stepCursor
		for _, step := range []int{1, 19, -1} {
			for j := range c.count {
				k := (j*step + c.count) % c.count
				if little.Uint64(raw[8*k:]) != cur.valueAt(&c, k) {
					t.Fatalf("incorrect value at %d", k)
				}
			}
		}
	}
	var r runSteps
	for _, v := range []int64{math.MinInt64, -1 << 32, 0, 1 << 32, math.MaxInt64} {
		b := binary.AppendVarint([]byte{0xc1}, v)
		n, _, _ := r.read(b)
		require.Zero(t, n)
	}
}

func TestRunsSparseWALRoundTrip(t *testing.T) {
	var cols memberColumns
	for j := range 3456 {
		p := nativePoint{x: float64(1+j) / 100, y: float64(2034-j) / 10}
		if j%5 != 0 {
			p.attrs = []nativeAttr{{name: "level", bits: math.Float64bits(float64(74001+j) / 100)}}
		}
		require.NoError(t, cols.add(p, nil))
	}
	cols.finish()
	o := &nativeObservation{scan: true, columns: &cols}
	o.finishSizes()
	row := Record{Series: "run", SeriesID: 1, Time: 10, native: o}
	rows := []Record{row}
	h := segmentHeader{first: 1, store: 123, number: 1, writers: 1, groups: 8}
	raw := numericWALFrame(t, h, rows, true)
	f, err := columnFrame(raw, h, 0)
	require.NoError(t, err)
	c := chunkDisk{disk: &disk{seriesNames: make(map[uint64]string)}, workBytes: 1 << 20}
	var got []Record
	require.NoError(t, c.readFrame(f, 0, func(_ uint64, r Record) error { got = append(got, r); return nil }))
	checkRecords(t, rows, got)
}

func BenchmarkWALNumeric(b *testing.B) {
	for _, pattern := range []string{"constant", "linear", "turns", "plateaus", "jagged", "noisy", "random", "binary"} {
		b.Run(pattern, func(b *testing.B) {
			const n = 32768
			input := make([]byte, 0, n*8)
			for k := range n {
				var v float64
				switch pattern {
				case "constant":
					v = 83.612
				case "linear":
					v = float64(17747-5*k) / 100
				case "turns":
					v = float64(k%731*13-2345) / 1000
				case "plateaus":
					// Intermittent duplicate samples and changes in trend.
					x := k
					if k%13 == 3 {
						x--
					}
					v = float64(230005-(x%2901)*19) / 1000
				case "jagged":
					v = float64(127812+(k%167-31)*(k%161+5)) / 1000
				case "noisy":
					v = float64(12345+(k/100)*3+(k%17)*(k%13)) / 100
				case "random":
					v = float64((uint32(k)*0x9e3779b1)>>2) / 1000000
				case "binary":
					v = math.Sin(float64(k))
				}
				input = little.AppendUint64(input, math.Float64bits(v))
			}
			work := make([]byte, len(input))
			b.SetBytes(int64(len(input)))
			b.ReportAllocs()
			var size int
			for b.Loop() {
				copy(work, input)
				data, _ := packFixedColumn(work)
				size = len(data)
			}
			b.ReportMetric(float64(size)/n, "B/value")
		})
	}
}

func TestInvalidIntegerStepOverflow(t *testing.T) {
	const first = 4 + stepGroup
	for _, tc := range []struct {
		literal uint32
		delta   byte
	}{
		{math.MaxInt32, 1}, {1 << 31, 255},
	} {
		b := make([]byte, first+5)
		little.PutUint32(b, first)
		b[4], b[5], b[len(b)-1] = stepLiteral, tc.delta, stepScale
		little.PutUint32(b[first:], tc.literal)
		c := columnDescriptor{data: b, count: stepGroup}
		require.ErrorIs(t, c.parseFixed(), errColumnPage)
		b[5] = 0
		require.NoError(t, c.parseFixed())
	}
}

func TestNumericFallbackRestoresSuffix(t *testing.T) {
	const n = 2051
	input := make([]byte, 0, n*8)
	for i := range n {
		input = little.AppendUint64(input, math.Float64bits(float64(-132099+i)/10000))
	}
	for _, k := range []int{0, 5, 15, 16, 17, 31, 64, 315, 1024, n - 2, n - 1} {
		for _, v := range []uint64{0x8000000000000000, 0x7ff8000000000123, math.Float64bits(1e15), math.Float64bits(math.Pi)} {
			src := slices.Clone(input)
			little.PutUint64(src[8*k:], v)
			before := slices.Clone(src)
			got, ok := packFixedColumn(src)
			require.False(t, ok)
			require.True(t, bytes.Equal(before, got) && bytes.Equal(before, src), "changed suffix when value %d failed", k)
		}
	}
}

// Exercise descriptor validation directly, without requiring mutations to
// recompute all enclosing frame checksums. Every accepted directory must
// agree on sequential access and independent seeks across group boundaries.
func FuzzFixedDescriptor(f *testing.F) {
	for _, m := range []int{5, 17, 127} {
		const n = 137
		var raw []byte
		for j := range n {
			x := 910013 + (j%m)*19
			raw = little.AppendUint64(raw, math.Float64bits(float64(x)/100))
		}
		data, ok := packFixedColumn(raw)
		require.True(f, ok)
		f.Add(uint16(n), data)
	}
	f.Add(uint16(64), []byte{4, 0, 0, 0, 0, 0, 0, 0, 63, runScale})
	f.Fuzz(func(t *testing.T, count uint16, data []byte) {
		if len(data) > 64<<10 {
			return
		}
		c := columnDescriptor{count: int(count), data: data}
		if c.parseFixed() != nil {
			return
		}
		var seq stepCursor
		for k := 0; k < c.count; k++ {
			if c.width >= 0 {
				_ = c.fixedValue(k)
				continue
			}
			got := seq.valueAt(&c, k)
			if k%31 == 0 || k == c.count-1 {
				var seek stepCursor
				if got != seek.valueAt(&c, k) {
					t.Fatalf("inconsistent seek at %d/%d", k, count)
				}
			}
		}
	})
}

// The fast candidate is only an optimization of integer selection. Check
// both sides of ties and the int32 boundaries independently of the codec.
func TestWALIntegerCandidate(t *testing.T) {
	for _, scale := range decimalScales {
		for _, x := range []int64{math.MinInt32, math.MinInt32 + 1, -1000000, -257, -128, -1, 0, 1, 127, 256, 1 << 24, math.MaxInt32 - 1, math.MaxInt32} {
			for _, delta := range []float64{-.5, 0, .5} {
				y := (float64(x) + delta) / scale
				for _, v := range []float64{math.Nextafter(y, math.Inf(-1)), y, math.Nextafter(y, math.Inf(1))} {
					rounded := math.RoundToEven(v * scale)
					if rounded >= math.MinInt32 && rounded <= math.MaxInt32 {
						require.Equal(t, int32(rounded), walInteger(math.Float64bits(v), scale))
					}
				}
			}
		}
	}
}
