// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func chunkRecords(t *testing.T) []Record {
	t.Helper()
	records := storageRecords(t)
	// Interleave two windows while retaining an entire non-empty scan, an empty
	// scan, its canonical labels and the CRS of the original observations.
	for i, timestamp := range []int64{geoWindowWidth, 0, geoWindowWidth + 1, -1} {
		r := records[i%3]
		r.Time = timestamp
		r.SeriesID = 1
		r.Series = records[0].Series
		if i < len(records) {
			records[i] = r
		} else {
			records = append(records, r)
		}
	}
	return records
}

func TestHistoryAcrossInterleavedParts(t *testing.T) {
	dir := t.TempDir()
	visit := func(uint64, Record) error { return nil }
	d, err := openTestDisk(dir, "memory", visit)
	require.NoError(t, err)
	records := chunkRecords(t)
	rows := make([]residentRow, len(records))
	for i, r := range records {
		rows[i] = residentRow{lsn: uint64(i + 1), record: r}
	}
	require.NoError(t, d.flushResident(rows, 1))
	require.NoError(t, d.close())
	d, err = openTestDisk(dir, "memory", visit)
	require.NoError(t, err)
	defer d.close()
	buf := new(historyScratch)
	for i, r := range records {
		got, err := d.equalColdRecord(uint64(i+1), r, buf)
		require.NoError(t, err)
		require.True(t, got)
	}
}
