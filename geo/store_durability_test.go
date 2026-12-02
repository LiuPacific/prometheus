// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo/writepb"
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
		var obs writepb.Observation
		require.NoError(t, proto.Unmarshal(r.Body, &obs))
		require.True(t, proto.Equal(input.Series[0].Observations[i], &obs))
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

func TestMemoryPageAgeAndQueryPin(t *testing.T) {
	opts := DefaultStoreOptions()
	opts.Durability = "memory"
	opts.FlushInterval = 30 * time.Millisecond
	opts.Registerer = prometheus.NewRegistry()
	s, err := Open(t.TempDir(), opts)
	require.NoError(t, err)
	defer func() { require.NoError(t, s.Close()) }()
	row := storageRecords(t)[0]
	newer := row
	newer.Time++
	require.NoError(t, s.Write(t.Context(), []Record{row, newer}))
	require.Positive(t, testutil.ToFloat64(s.metrics.unflushedBytes))
	require.Positive(t, testutil.ToFloat64(s.metrics.oldestUnflushed))
	r, release, ok := s.pinResident(1)
	require.True(t, ok)
	defer func() {
		if release != nil {
			release()
		}
	}()
	require.Equal(t, row.Body, r.Body)
	require.Eventually(t, func() bool { return s.retiredBytes.Load() > 0 }, 5*time.Second, time.Millisecond)
	require.GreaterOrEqual(t, s.retiredBytes.Load(), int64(len(r.Body)))
	require.Eventually(t, func() bool {
		return testutil.ToFloat64(s.metrics.oldestUnflushed) == 0 && testutil.ToFloat64(s.metrics.unflushedBytes) == 0
	}, 5*time.Second, time.Millisecond)
	_, ok = s.residentRecord(1)
	require.False(t, ok)
	release()
	release = nil
	require.Zero(t, s.retiredBytes.Load())
}

func TestNativeMigrationKeepsOldTornWALUntilRootSwitch(t *testing.T) {
	noop := func(uint64, Record) error { return nil }
	rows := chunkRecords(t)
	dir := t.TempDir()
	old, err := openChunkDisk(dir, 1<<20, noop)
	require.NoError(t, err)
	require.NoError(t, old.appendGroup(1, rows[:2]))
	path := old.active.Name()
	_, err = old.active.Write(framePrefix(3))
	require.NoError(t, err)
	require.NoError(t, old.close())
	oldWAL, err := os.ReadFile(path)
	require.NoError(t, err)

	// A crash between creation of the new WAL interval and publication of
	// its root leaves both the old torn tail and the next empty segment.
	require.NoError(t, os.WriteFile(filepath.Join(dir, "wal", walName(3)), nil, 0o640))
	c := &chunkDisk{durability: "wal", workBytes: 65536, covered: make(map[uint64]uint64)}
	visited := 0
	d, err := openDiskFormat(dir, func(uint64, Record) error {
		c.afterSealStep = func(step string) {
			if step == "block-synced" {
				got, err := os.ReadFile(path)
				require.NoError(t, err)
				require.Equal(t, oldWAL, got)
				visited++
			}
		}
		return nil
	}, c)
	require.NoError(t, err)
	require.Positive(t, visited)
	require.NoError(t, d.close())
	require.NoError(t, c.recovered.Close())
	require.NoError(t, os.Remove(c.recovered.Name()))
	// A crash just after root installation can still leave the old source.
	require.NoError(t, os.WriteFile(path, oldWAL, 0o640))
	for _, mode := range []string{"memory", "wal"} {
		c, err := openStoreDisk(dir, 1<<20, mode, noop)
		require.NoError(t, err)
		for i, want := range rows[:2] {
			got, err := c.readRecord(uint64(i + 1))
			require.NoError(t, err)
			require.Equal(t, want, got)
		}
		require.NoError(t, c.close())
	}
}

func TestPartBuildRetriesOnlyTransientErrors(t *testing.T) {
	for _, tc := range []struct {
		err      error
		failures int
		calls    int
	}{
		{syscall.EAGAIN, 1, 2},
		{syscall.ENOSPC, 4, 3},
		{syscall.EIO, 2, 1},
	} {
		calls := 0
		_, err := retryPartBuild(func() (chunkPart, error) {
			calls++
			if calls <= tc.failures {
				return chunkPart{}, fmt.Errorf("build: %w", tc.err)
			}
			return chunkPart{}, nil
		})
		require.Equal(t, tc.calls, calls)
		if tc.calls <= tc.failures {
			require.ErrorIs(t, err, tc.err)
		} else {
			require.NoError(t, err)
		}
	}
}
