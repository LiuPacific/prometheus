// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestStoreDurabilityModeCrashTransitions(t *testing.T) {
	cfg, input := receiverFixture()
	opts := DefaultStoreOptions()
	opts.FlushInterval = time.Hour
	const scanKey = `{"__name__":"fire_hotspots","region":"forest_17"}`
	if phase := os.Getenv("GEO_DURABILITY_CRASH_PHASE"); phase != "" {
		opts.Durability = phase
		dir := os.Getenv("GEO_DURABILITY_CRASH_DIR")
		s, err := Open(dir, opts)
		require.NoError(t, err)
		h, err := NewReceiver(s, cfg)
		require.NoError(t, err)
		if phase == "memory" {
			postStoreObservations(t, h, input.Series[0], http.StatusNoContent)
			// Persist only the second observation of this same new series. A
			// catalog is allowed to retain a reference to an absent first row.
			r, ok := s.residentRecord(2)
			require.True(t, ok)
			require.NoError(t, s.storage.flushResident([]residentRow{{2, r}}, 0))
			entries, err := os.ReadDir(filepath.Join(dir, "wal"))
			require.NoError(t, err)
			require.Empty(t, entries)
		} else {
			old, err := s.Snapshot().Range(t.Context(), scanKey, 0, 1)
			require.NoError(t, err)
			require.Len(t, old, 1)
			require.EqualValues(t, 1, old[0].Time)
			require.EqualValues(t, 1, old[0].SeriesID)
			require.EqualValues(t, 2, s.Snapshot().lsn)
			// Replaying the original packet fills its one lost observation.
			// The third row is recoverable from WAL alone.
			postStoreObservations(t, h, input.Series[0], http.StatusNoContent)
			require.EqualValues(t, 3, s.Snapshot().lsn)
		}
		os.Exit(63)
	}
	dir := t.TempDir()
	for _, mode := range []string{"memory", "wal"} {
		cmd := exec.Command(os.Args[0], "-test.run=^TestStoreDurabilityModeCrashTransitions$")
		cmd.Env = append(os.Environ(), "GEO_DURABILITY_CRASH_DIR="+dir, "GEO_DURABILITY_CRASH_PHASE="+mode)
		output, err := cmd.CombinedOutput()
		var exit *exec.ExitError
		require.ErrorAs(t, err, &exit, "%s", output)
		require.Equal(t, 63, exit.ExitCode(), "%s", output)
	}
	opts.Durability = "memory"
	s, err := Open(dir, opts)
	require.NoError(t, err)
	defer func() { require.NoError(t, s.Close()) }()
	rows, err := s.Snapshot().Range(t.Context(), scanKey, 0, 1)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	for i, r := range rows {
		require.EqualValues(t, 1, r.SeriesID)
		require.Equal(t, "OGC:CRS84", r.CRS)
		checkObservation(t, r, input.Series[0].Observations[i])
	}
	h, err := NewReceiver(s, cfg)
	require.NoError(t, err)
	postStoreObservations(t, h, vehicleSeries(100, 10), http.StatusNoContent)
	entries, err := os.ReadDir(filepath.Join(dir, "wal"))
	require.NoError(t, err)
	require.Empty(t, entries)
	require.NoError(t, s.Close())
	opts.Durability = "wal"
	reopened, err := Open(dir, opts)
	require.NoError(t, err)
	defer func() { require.NoError(t, reopened.Close()) }()
	rows, err = reopened.Snapshot().Range(t.Context(), vehicleLabels, 99, 101)
	require.NoError(t, err)
	require.Len(t, rows, 1)
}
