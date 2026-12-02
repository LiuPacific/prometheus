// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"hash/crc32"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNativeRecoveryMetadataAndWALOverlap(t *testing.T) {
	// One page is much larger than this store's recovery scratch. The last
	// member lives on another page, so an overlap must compare both pages.
	o := &nativeObservation{scan: true, members: make([]nativePoint, scanPageMembers+1)}
	o.members[0].attrs = []nativeAttr{{name: "large", text: strings.Repeat("x", 1<<20), isText: true}}
	o.members[scanPageMembers].attrs = []nativeAttr{{name: "reading", bits: 0x7ff8000000000001}}
	o.finishSizes()
	row := Record{SeriesID: 1, Series: "scan", Time: 10, CRS: "WGS84", native: o}
	wire, err := recordBody(row)
	require.NoError(t, err)
	for _, tc := range []string{"matching", "different-last-page", "different-crs", "extra-wire-field"} {
		t.Run(tc, func(t *testing.T) {
			dir := t.TempDir()
			d, err := openStoreDisk(dir, 4096, "wal", func(uint64, Record) error { return nil })
			require.NoError(t, err)
			logged := row
			logged.Body = append([]byte(nil), wire...)
			logged.native = nil
			switch tc {
			case "different-last-page":
				logged.Body[len(logged.Body)-1] ^= 1
			case "different-crs":
				logged.CRS = "other"
			case "extra-wire-field":
				logged.Body = append(logged.Body, 0x78, 1)
			}
			require.NoError(t, d.appendGroup(1, []Record{logged}))
			require.NoError(t, d.flushResident([]residentRow{{1, row}}, 0))
			require.NoError(t, d.close())

			calls := 0
			d, err = openGeoDisk(dir, 4096, "memory", true, func(n uint64, r Record) error {
				require.EqualValues(t, 1, n)
				require.Equal(t, Record{SeriesID: 1, Series: "scan", Time: 10}, r)
				calls++
				return nil
			})
			require.Equal(t, 1, calls)
			if tc != "matching" {
				require.ErrorContains(t, err, "WAL and chunk disagree")
				return
			}
			require.NoError(t, err)
			require.NoError(t, d.close())
			// A caller requesting full rows still receives all the original bytes.
			d, err = openStoreDisk(dir, 4096, "memory", func(_ uint64, r Record) error {
				require.Equal(t, wire, r.Body)
				require.Equal(t, row.CRS, r.CRS)
				return nil
			})
			require.NoError(t, err)
			require.NoError(t, d.close())
		})
	}
}

func TestStoreOpenRejectsMalformedNativeAttributes(t *testing.T) {
	for _, tc := range []string{"point", "scan-header", "scan-last-page"} {
		t.Run(tc, func(t *testing.T) {
			dir := t.TempDir()
			d, err := openStoreDisk(dir, 4096, "memory", func(uint64, Record) error { return nil })
			require.NoError(t, err)
			o := &nativeObservation{scan: tc != "point"}
			// Simulate a malformed but checksum-correct file produced outside
			// the receiver. Reading metadata must still inspect its attribute order.
			invalid := []nativeAttr{{name: "z", bits: 1}, {name: "a", bits: 2}}
			switch tc {
			case "point":
				o.point.attrs = invalid
			case "scan-header":
				o.attrs = invalid
			case "scan-last-page":
				o.members = make([]nativePoint, scanPageMembers+1)
				o.members[scanPageMembers].attrs = invalid
			}
			o.finishSizes()
			r := Record{SeriesID: 1, Time: 2, Series: "test", native: o}
			require.NoError(t, d.flushResident([]residentRow{{1, r}}, 0))
			require.NoError(t, d.close())
			_, err = Open(dir, DefaultStoreOptions())
			require.ErrorIs(t, err, errNativePart)
		})
	}
}

func TestStoreOpenVerifiesScanPageInMetadataRecovery(t *testing.T) {
	for _, missing := range []bool{true, false} {
		name := "invalid-compressed-page"
		if missing {
			name = "missing-segment"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			d, err := openStoreDisk(dir, 4096, "memory", func(uint64, Record) error { return nil })
			require.NoError(t, err)
			row := Record{SeriesID: 1, Series: "sample", Time: 10, native: &nativeObservation{scan: true, members: []nativePoint{{x: 1, y: 2}}}}
			require.NoError(t, d.flushResident([]residentRow{{1, row}}, 0))
			var block string
			for p, err := range d.catalog.parts(byName, nil) {
				require.NoError(t, err)
				block = d.partDir(p)
			}
			require.NoError(t, d.close())
			path := filepath.Join(block, scanFile(1))
			if missing {
				require.NoError(t, os.Remove(path))
			} else {
				raw, err := os.ReadFile(path)
				require.NoError(t, err)
				body := partCursor(raw)
				require.NoError(t, body.checkAttrs())
				count, err := body.memberCount()
				require.NoError(t, err)
				require.Equal(t, 1, count)
				packed, _, err := consumeBytes(body)
				require.NoError(t, err)
				// A zero decoded length is illegal for a nonempty member page.
				packed[0] = 0
				require.NoError(t, os.WriteFile(path, raw, 0o600))
				rowPath := filepath.Join(block, "data")
				frame, err := os.ReadFile(rowPath)
				require.NoError(t, err)
				// Keep the scan reference and outer row checksums valid.
				little.PutUint32(frame[len(frame)-8:], crc32.Checksum(raw, checksums))
				little.PutUint32(frame[len(frame)-4:], rowChecksum(1, frame[:len(frame)-4]))
				require.NoError(t, os.WriteFile(rowPath, frame, 0o600))
			}
			_, err = Open(dir, DefaultStoreOptions())
			if missing {
				require.ErrorIs(t, err, os.ErrNotExist)
			} else {
				require.ErrorIs(t, err, errNativePart)
			}
		})
	}
}
