// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bytes"
	"hash/crc32"
	"math"
	"testing"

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
				checkValidationResult(t, page, full, nil)
				require.NoError(t, v.validate(page))
				require.Equal(t, end, v.n)
			}
			rows = rows[end:]
		}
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
