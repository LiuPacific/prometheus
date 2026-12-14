// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestStoreRecoveryRejectsChangedSeriesID(t *testing.T) {
	dir := t.TempDir()
	d, err := openTestDisk(dir, "wal", func(uint64, Record) error { return nil })
	require.NoError(t, err)
	rows := storageRecords(t)
	rows[1].Series = rows[0].Series
	require.NoError(t, appendTestWAL(d, 1, rows[:1]))
	require.NoError(t, d.flushResident([]residentRow{{1, rows[0]}}, 0))
	require.NoError(t, appendTestWAL(d, 2, rows[1:2]))
	require.NoError(t, d.close())

	s, err := Open(dir, DefaultStoreOptions())
	require.ErrorContains(t, err, "series ID")
	require.Nil(t, s)
}

func TestStoreRecoveryKeepsMaximumAcrossLateWAL(t *testing.T) {
	dir := t.TempDir()
	d, err := openTestDisk(dir, "wal", func(uint64, Record) error { return nil })
	require.NoError(t, err)
	rows := storageRecords(t)[1:] // Two scans at times 101 and 90.
	rows[0].SeriesID = 1
	rows[1].Series, rows[1].SeriesID = rows[0].Series, rows[0].SeriesID
	require.NoError(t, appendTestWAL(d, 1, rows[:1]))
	require.NoError(t, d.flushResident([]residentRow{{1, rows[0]}}, 0))
	require.NoError(t, appendTestWAL(d, 2, rows[1:]))
	require.NoError(t, d.close())

	s, err := Open(dir, DefaultStoreOptions())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	require.NoError(t, s.Write(t.Context(), rows[:1]))
	got, err := s.Snapshot().Range(t.Context(), rows[0].Series, rows[1].Time, rows[0].Time)
	require.NoError(t, err)
	checkRecords(t, []Record{rows[1], rows[0]}, got)
}
