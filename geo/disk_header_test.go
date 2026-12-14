// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"hash/crc32"
	"math"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

func diskHeaderRows(n int) []Record {
	rows := make([]Record, n)
	for i := range rows {
		rows[i] = testPoint("", int64(i-5), float64(i)/10)
		rows[i].SeriesID = uint64(i%5 + 1)
		if i%4 == 0 {
			rows[i].CRS = "wgs84"
		}
	}
	return rows
}

func TestDiskCompressedHeader(t *testing.T) {
	for _, n := range []int{1, 15, 16, 197, maxDiskPageRows, maxDiskPageRows + 1} {
		rows := diskHeaderRows(n)
		for round := range 2 {
			if round == 1 && n >= 2 {
				rows[0].Time = math.MinInt64
				rows[1].Time = math.MaxInt64
			}
			raw, err := encodeDiskColumns(nil, rows)
			require.NoError(t, err)
			require.Equal(t, n >= 16 && n <= maxDiskPageRows, raw[12]&columnPacked != 0)
			out, err := decodeColumnRows(raw)
			require.NoError(t, err)
			checkRecords(t, rows, out)
			r, err := decodeColumnRow(raw, n-1, nil)
			require.NoError(t, err)
			checkRecords(t, rows[n-1:], []Record{r})
			wire, err := encodeColumnRows(nil, rows)
			require.NoError(t, err)
			require.Zero(t, wire[12])
		}
	}
}

func TestDiskHeaderLimits(t *testing.T) {
	const n = maxDiskPageRows
	raw, err := encodeDiskColumns(nil, diskHeaderRows(n))
	require.NoError(t, err)
	end := 20 + int(little.Uint32(raw[16:]))
	for _, change := range []func([]byte){
		func(b []byte) { b[21] ^= 16 }, // inner decoded length
		func(b []byte) { little.PutUint32(b[4:], n+1) },
		func(b []byte) { little.PutUint32(b[4:], n-1) },
		func(b []byte) { little.PutUint32(b[16:], math.MaxUint32) },
		func(b []byte) { b[12] |= columnFixed },
	} {
		bad := slices.Clone(raw)
		change(bad)
		little.PutUint32(bad[end:], crc32.Checksum(bad[:end], checksums))
		_, err = decodeColumnRows(bad)
		require.ErrorIs(t, err, errColumnPage)
	}
	for _, cut := range []int{20, 21, end - 1, end, end + 3} {
		_, err = decodeColumnRows(raw[:cut])
		require.ErrorIs(t, err, errColumnPage)
	}
	q := NewQuery(View{}, nil, DefaultQueryLimits())
	q.memoryLeft = 4 + n*25 - 1
	_, err = decodeColumnRow(raw, 0, q)
	require.ErrorIs(t, err, ErrQueryLimit)
	require.Zero(t, q.readBuffers)
	_, err = readColumnPage(raw, -1, q, true)
	require.ErrorIs(t, err, errColumnPage)
}

func TestPartDictionaryAndTimeLimits(t *testing.T) {
	v := &mappedChunk{dict: []byte{1, 'a', 5, 'b', 0x80}}
	valid, err := v.dictionaryEntry(0)
	require.NoError(t, err)
	require.Equal(t, "a", string(valid))
	for _, off := range []uint64{2, 4, 5, math.MaxUint64} {
		_, err := v.dictionaryEntry(off)
		require.ErrorIs(t, err, errNativePart)
	}
	for _, ms := range []int64{math.MinInt64, -1, 0, geoWindowWidth, math.MaxInt64} {
		v.p.Window = geoWindow(ms)
		ts, err := v.timestamp(windowOffset(ms))
		require.NoError(t, err)
		require.Equal(t, ms, ts)
		_, err = v.timestamp(uint32(geoWindowWidth))
		require.ErrorIs(t, err, errNativePart)
	}
	v.p.Window = geoWindow(math.MinInt64)
	_, err = v.timestamp(0)
	require.ErrorIs(t, err, errNativePart)
	v.p.Window = geoWindow(math.MaxInt64)
	_, err = v.timestamp(uint32(geoWindowWidth - 1))
	require.ErrorIs(t, err, errNativePart)
}
