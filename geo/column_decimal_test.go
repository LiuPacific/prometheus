// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"encoding/binary"
	"hash/crc32"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDecimalDeltasWideFallback(t *testing.T) {
	for _, scale := range decimalScales {
		for _, at := range []int{0, 1, 15, 16, 2047} {
			for _, n := range []int64{math.MinInt32 - 1, math.MinInt32, math.MaxInt32, math.MaxInt32 + 1, -maxDecimal, maxDecimal} {
				raw := make([]byte, 2048*8)
				for i := range 2048 {
					v := int64(i%5 - 3)
					if i == at {
						v = n
					}
					little.PutUint64(raw[i*8:], math.Float64bits(float64(v)/scale))
				}
				want, valid := wideDecimalDeltas(make([]byte, 0, len(raw)+1), raw, 0)
				got, ok := decimalDeltas(nil, raw)
				require.Equal(t, valid, ok)
				if ok {
					require.Equal(t, want, got)
					roundTrip, err := expandDecimalDeltas(got, len(raw))
					require.NoError(t, err)
					require.Equal(t, raw, roundTrip)
				}
			}
		}
	}
}

func TestDecimalDeltasExact(t *testing.T) {
	for _, scale := range decimalScales {
		raw := make([]byte, 0, 64<<10)
		for i := range 8192 {
			n := int64(17*i%113 - 57)
			if i%11 == 1 {
				n = int64(17*(i-1)%113 - 57)
			}
			raw = little.AppendUint64(raw, math.Float64bits(float64(n)/scale))
		}
		packed, ok := decimalDeltas(nil, raw)
		require.True(t, ok)
		require.Less(t, len(packed), len(raw)/3)
		decoded, err := expandDecimalDeltas(packed, len(raw))
		require.NoError(t, err)
		require.Equal(t, raw, decoded)
		for _, v := range []float64{math.Copysign(0, -1), math.NaN(), math.Inf(-1), math.MaxFloat64, math.SmallestNonzeroFloat64, math.Nextafter(0.25, 1)} {
			little.PutUint64(raw[len(raw)-8:], math.Float64bits(v))
			_, ok := decimalDeltas(nil, raw)
			require.False(t, ok)
		}
	}
	overflow := binary.AppendVarint([]byte{0}, maxDecimal)
	overflow = append(overflow, 2, 0, 0)
	for _, invalid := range [][]byte{nil, {0}, {254, 0, 2, 3, 4}, {0, 255, 254, 232, 253}, {0, 0, 0, 0, 0, 0}, {0, 128, 0, 0, 0, 0}, overflow} {
		_, err := expandDecimalDeltas(invalid, 32)
		require.ErrorIs(t, err, errColumnPage)
	}
}

func TestPackedDecimalColumns(t *testing.T) {
	const members = 4096
	columns := &memberColumns{x: make([]float64, members), y: make([]float64, members)}
	for i := range members {
		columns.x[i] = float64(i-2048) / 1000
		columns.y[i] = float64(3*i%1000) / 100
	}
	columns.finish()
	o := &nativeObservation{scan: true, columns: columns}
	o.finishSizes()
	rows := []Record{{SeriesID: 77, Time: -10, native: o}}
	checkColumnEncoding(t, rows)
	page, err := encodeDiskColumns(nil, rows)
	require.NoError(t, err)
	x, _, err := readColumnDescriptor(page[24+25:], 1, members)
	require.NoError(t, err)
	require.True(t, x.decimal && x.snappyEncoded)
	require.Less(t, len(x.data), members/4)
	// The uncompressed deltas come out of the query budget as well.
	q := NewQuery(View{}, nil, DefaultQueryLimits())
	q.memoryLeft = x.size
	d := columnReader{q: q, rows: rows}
	offsets := little.AppendUint32(make([]byte, 4), members)
	require.ErrorIs(t, d.consume(x, offsets), ErrQueryLimit)
	// A good checksum must not allow a bogus inner length to allocate.
	for _, decoded := range []uint64{1, uint64(x.size + 1), 1 << 31} {
		x.data = binary.AppendUvarint(nil, decoded)
		x.sum = crc32.Checksum(x.data, checksums)
		d.q = nil
		require.ErrorIs(t, d.consume(x, offsets), errColumnPage)
	}
}

func FuzzDecimalDeltas(f *testing.F) {
	f.Add(make([]byte, 512))
	f.Add([]byte{0, 3, 7, 9, 42})
	f.Add([]byte{9, 128, 0, 91, 200, 235})
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 64<<10 {
			return
		}
		size := max(32, min(64<<10, len(data)*8-8))
		_, fullErr := expandDecimalDeltas(data, size)
		empty, checkErr := readDecimalDeltas(nil, data, size, true)
		if (fullErr == nil) != (checkErr == nil) || empty != nil {
			t.Fatal("inconsistent decimal validation")
		}
		if enc, ok := decimalDeltas(nil, data); ok {
			got, err := expandDecimalDeltas(enc, len(data))
			require.NoError(t, err)
			require.Equal(t, data, got)
		}
	})
}
