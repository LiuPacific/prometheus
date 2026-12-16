// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bytes"
	"hash/crc32"
	"math"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/require"
)

func checkValidationResult(t testing.TB, page []byte, rows []Record, decoded error) {
	t.Helper()
	var v columnValidation
	err := v.validate(page)
	if decoded != nil || len(rows) > maxDiskPageRows {
		require.Error(t, err)
		return
	}
	members := 0
	for _, r := range rows {
		members += r.native.memberCount()
	}
	if members > scanPageMembers {
		require.Error(t, err)
		return
	}
	require.NoError(t, err)
	require.Equal(t, len(rows), v.n)
	for i, want := range rows {
		got := v.rows[i]
		if got.id != want.SeriesID || got.at != want.Time || got.scan != want.native.scan {
			t.Fatalf("identity mismatch at row %d", i)
		}
	}
}

func TestColumnValidationParity(t *testing.T) {
	var v columnValidation
	var work columnReadPage
	require.Less(t, int(unsafe.Sizeof(work)), seriesWorkBytes/8)
	for seed := range uint64(32) {
		rows := generatedColumnInputs(t, seed)
		for len(rows) > 0 {
			end := 0
			members := 0
			for end < len(rows) && end < maxDiskPageRows {
				members += rows[end].native.memberCount()
				if members > scanPageMembers {
					break
				}
				end++
			}
			require.Positive(t, end)
			for _, encode := range []func([]byte, []Record) ([]byte, error){encodeDiskColumns, encodeColumnRows} {
				page, err := encode(nil, rows[:end])
				require.NoError(t, err)
				full, err := borrowDiskColumns(page)
				require.NoError(t, err)
				limits := DefaultQueryLimits()
				limits.MaxBytes = seriesWorkBytes / 2
				got, err := work.decode(page, limits)
				require.NoError(t, err)
				require.Len(t, got, len(full))
				require.Same(t, &work.rows[0], &got[0])
				for i, want := range full {
					require.Equal(t, want.Time, got[i].Time)
					require.Equal(t, want.SeriesID, got[i].SeriesID)
					require.Equal(t, want.CRS, got[i].CRS)
					require.True(t, recordsEqual(want, got[i]))
				}
				checkValidationResult(t, page, full, nil)
				require.NoError(t, v.validate(page))
				require.Equal(t, end, v.n)
			}
			rows = rows[end:]
		}
	}
}

func TestColumnReadPageReuseAfterErrors(t *testing.T) {
	var page columnReadPage
	large, err := encodeDiskColumns(nil, diskHeaderRows(maxDiskPageRows))
	require.NoError(t, err)
	small, err := encodeDiskColumns(nil, diskHeaderRows(1))
	require.NoError(t, err)
	limits := DefaultQueryLimits()
	short := limits
	short.MaxMembers = maxDiskPageRows - 1
	_, err = page.decode(large, short)
	require.ErrorIs(t, err, ErrQueryLimit)
	_, err = page.decode(large[:len(large)-1], limits)
	require.ErrorIs(t, err, errColumnPage)
	rows, err := page.decode(small, limits)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.True(t, recordsEqual(diskHeaderRows(1)[0], rows[0]))
	require.Zero(t, page.rows[5])
	require.Zero(t, page.bodies[5])
	// A page from outside the ordinary disk layout may exceed the
	// fixed row capacity. The generic decoder retains its own budget.
	over, err := encodeDiskColumns(nil, diskHeaderRows(maxDiskPageRows+1))
	require.NoError(t, err)
	rows, err = page.decode(over, limits)
	require.NoError(t, err)
	require.Len(t, rows, maxDiskPageRows+1)
	require.Zero(t, page.used)
}

func TestColumnReadPageSharedText(t *testing.T) {
	var page columnReadPage
	rows := diskHeaderRows(8)
	for i, crs := range []string{"wgs84", "wgs84", "", "local", "local", "", "", "wgs84"} {
		rows[i].CRS = crs
	}
	for _, encode := range []func([]byte, []Record) ([]byte, error){encodeColumnRows, encodeDiskColumns} {
		raw, err := encode(nil, rows)
		require.NoError(t, err)
		full, err := borrowDiskColumns(raw)
		require.NoError(t, err)
		limits := DefaultQueryLimits()
		plain := NewQuery(View{}, nil, limits)
		_, err = readColumnSlice(raw, 0, math.MaxInt, columnReader{q: plain})
		require.NoError(t, err)
		got, err := page.decode(raw, limits)
		require.NoError(t, err)
		require.Equal(t, plain.left, page.q.left)
		require.Equal(t, plain.memoryLeft, page.q.memoryLeft)
		for i := range full {
			require.Equal(t, full[i].CRS, got[i].CRS)
		}
		clear(raw)
		for i := range rows {
			require.Equal(t, rows[i].CRS, got[i].CRS)
		}
		require.Same(t, unsafe.StringData(got[0].CRS), unsafe.StringData(got[1].CRS))
		require.Same(t, unsafe.StringData(got[3].CRS), unsafe.StringData(got[4].CRS))
	}
}

// Recompute both checksums so corruption reaches the semantic checks.
func TestColumnValidationDamage(t *testing.T) {
	row := Record{SeriesID: 1, Time: -3, native: &nativeObservation{
		attrs: []nativeAttr{{name: "a", bits: 1}, {name: "b", isText: true, text: "ok"}},
		point: nativePoint{x: 3, y: 4},
	}}
	page, err := encodeColumnRows(nil, []Record{row})
	require.NoError(t, err)
	const end = 20 + 25
	require.Zero(t, page[12]&columnPacked)
	bad := func(b []byte) {
		t.Helper()
		_, err := borrowDiskColumns(b)
		require.ErrorIs(t, err, errColumnPage)
		var v columnValidation
		require.ErrorIs(t, v.validate(b), errColumnPage)
	}
	var v columnValidation
	require.NoError(t, v.validate(page))
	wrong := bytes.Clone(page)
	wrong[16+16] ^= 1
	little.PutUint32(wrong[end:], crc32.Checksum(wrong[:end], checksums))
	bad(wrong)
	for _, fault := range []string{"coordinate", "text", "duplicate"} {
		t.Run(fault, func(t *testing.T) {
			p := bytes.Clone(page)
			for rest := p[end+4:]; len(rest) != 0; {
				c, tail, e := readColumnDescriptor(rest, 1, 1)
				require.NoError(t, e)
				switch {
				case fault == "coordinate" && c.scope == columnX:
					require.Len(t, c.data, 8)
					little.PutUint64(c.data, math.Float64bits(math.Inf(1)))
				case c.name == "b" && fault == "text":
					c.data[0] = 0xff
				case c.name == "b" && fault == "duplicate":
					rest[21] = 'a'
				default:
					rest = tail
					continue
				}
				length := len(rest) - len(tail) - len(c.data) - 4
				little.PutUint32(rest[17:], crc32.Checksum(c.data, checksums))
				little.PutUint32(rest[length:], crc32.Checksum(rest[:length], checksums))
				bad(p)
				return
			}
			t.Fatal("missed damaged column")
		})
	}
}
