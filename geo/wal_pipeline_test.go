// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestWALPipelineOrderedPublication(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprintf("first_sync_failure=%v", fail), func(t *testing.T) {
			opts := DefaultStoreOptions()
			opts.GroupWait = 0
			opts.GroupBytes = 1
			s, err := Open(t.TempDir(), opts)
			require.NoError(t, err)
			require.NotNil(t, s.pipeline)
			entered, release := make(chan uint64, 8), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			t.Cleanup(func() { unblock(); _ = s.Close() })
			injected := errors.New("first sync failed")
			s.pipeline.beforeSync = func(n uint64) error {
				entered <- n
				if n == 1 {
					<-release
					if fail {
						return injected
					}
				}
				return nil
			}
			ack := make(chan error, 8)
			row := storageRecords(t)[0]
			send := func(i int) {
				r := row
				r.Series = fmt.Sprintf("{\"__name__\":\"p%d\"}", i)
				go func() { ack <- s.Write(t.Context(), []Record{r}) }()
			}
			receive := func() uint64 {
				t.Helper()
				select {
				case n := <-entered:
					return n
				case <-time.After(5 * time.Second):
					t.Fatal("writer did not reach Sync")
					return 0
				}
			}
			send(0)
			require.EqualValues(t, 1, receive())
			// Only the first stream is blocked. Each other writer must fill both
			// slots and sync both groups without advancing visible LSN over the gap.
			for i := 1; i < 8; i++ {
				send(i)
			}
			var synced []uint64
			for range 6 {
				n := receive()
				synced = append(synced, n)
				select {
				case <-s.pipeline.ring[n-1].done:
				case <-time.After(5 * time.Second):
					t.Fatal("later Sync did not complete")
				}
			}
			require.ElementsMatch(t, []uint64{2, 3, 4, 6, 7, 8}, synced)
			early := s.Snapshot()
			require.Empty(t, namesIn(t, early))
			select {
			case <-ack:
				t.Fatal("completed a write across an unsynced prefix")
			default:
			}
			stopped := make(chan error, 1)
			go func() { stopped <- s.Close() }()
			unblock()
			for range 8 {
				select {
				case err := <-ack:
					if fail {
						require.ErrorIs(t, err, injected)
					} else {
						require.NoError(t, err)
					}
				case <-time.After(5 * time.Second):
					t.Fatal("write did not drain")
				}
			}
			err = <-stopped
			if fail {
				require.ErrorIs(t, err, injected)
				require.Zero(t, s.last)
				require.Empty(t, entered, "a failed stream must not append behind a partial write")
			} else {
				require.NoError(t, err)
				require.EqualValues(t, 8, s.last)
				require.EqualValues(t, 5, receive())
			}
			require.Zero(t, s.walReserved)
			require.Empty(t, s.pipeline.pending)
		})
	}
}

func TestWALPipelineRotateAndRead(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultStoreOptions()
	opts.GroupWait = 0
	opts.GroupBytes = 1
	opts.FlushInterval = time.Hour
	s, err := Open(dir, opts)
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })
	row := storageRecords(t)[0]
	s.pipeline.segmentLimit = int64(8 * walRecordSize(row, true))
	rows := make([]Record, 32)
	for i := range rows {
		r := row
		r.Series = fmt.Sprintf("{\"__name__\":\"p%02d\"}", i)
		r.SeriesID = uint64(i + 1)
		rows[i] = r
		require.NoError(t, s.Write(t.Context(), []Record{r}))
	}
	s.storage.mu.RLock()
	segments := len(s.storage.segments)
	s.storage.mu.RUnlock()
	require.Greater(t, segments, 1)
	for i, r := range rows {
		got, err := s.log.readRecord(uint64(i + 1))
		require.NoError(t, err)
		require.Equal(t, r, got)
	}
	require.NoError(t, s.Close())
	require.NoDirExists(t, walStreamDir(filepath.Join(dir, "wal", walName(1))))
	opts.WALWriters = 1
	old, err := Open(dir, opts)
	require.NoError(t, err)
	t.Cleanup(func() { _ = old.Close() })
	require.Nil(t, old.pipeline)
	require.Len(t, namesIn(t, old.Snapshot()), len(rows))
	require.NoError(t, old.Write(t.Context(), rows))
	require.EqualValues(t, len(rows), old.Snapshot().lsn)
	require.NoError(t, old.Close())
	opts.WALWriters = 3
	_, err = Open(dir, opts)
	require.Error(t, err)
}

func TestWALPipelineScratchRecovery(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultStoreOptions()
	s, err := Open(dir, opts)
	require.NoError(t, err)
	require.NoError(t, s.Close())
	primary := filepath.Join(dir, "wal", walName(1))
	for _, suffix := range []string{".retired", ".creating"} {
		require.NoError(t, os.Mkdir(primary+suffix, 0o750))
		require.NoError(t, os.WriteFile(filepath.Join(primary+suffix, "1"), nil, 0o640))
	}
	reopened, err := Open(dir, opts)
	require.NoError(t, err)
	require.NoError(t, reopened.Close())
	require.NoDirExists(t, primary+".retired")
	require.NoDirExists(t, primary+".creating")
}

func TestWALPipelineMissingStreams(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultStoreOptions()
	s, err := Open(dir, opts)
	require.NoError(t, err)
	require.NoError(t, s.Write(t.Context(), storageRecords(t)))
	require.NoError(t, s.Close())
	// A backup that omits the active directory must never look like an
	// empty, successfully recovered log, even if no frames are missing on disk.
	primary := filepath.Join(dir, "wal", walName(1))
	path := walStreamDir(primary)
	saved := filepath.Join(dir, "saved")
	require.NoError(t, os.Rename(path, saved))
	_, err = Open(dir, opts)
	require.Error(t, err)
	require.NoError(t, os.Rename(saved, path))
	reopened, err := Open(dir, opts)
	require.NoError(t, err)
	require.EqualValues(t, 3, reopened.Snapshot().lsn)
	require.NoError(t, reopened.Close())
}

func TestWALPipelineSmallHead(t *testing.T) {
	opts := DefaultStoreOptions()
	opts.GroupBytes = 256
	opts.HeadBytes = 4 << 10
	dir := t.TempDir()
	s, err := Open(dir, opts)
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })
	rows := storageRecords(t)
	scan, point := rows[1], rows[0]
	scan.CRS = strings.Repeat("x", opts.HeadBytes-scan.size()-100)
	require.Greater(t, residentCharge(scan)+headGrowth(0), opts.HeadBytes-s.workBytes)
	// This complete scan goes directly to disk. The following point uses
	// the next LSN and should still be able to take the normal buffered path.
	require.NoError(t, s.Write(t.Context(), []Record{scan, point}))
	require.EqualValues(t, 2, s.Snapshot().lsn)
	require.NoError(t, s.Close())
	require.Zero(t, s.walReserved)
	require.LessOrEqual(t, s.highWater, opts.HeadBytes)
	reopened, err := Open(dir, opts)
	require.NoError(t, err)
	t.Cleanup(func() { _ = reopened.Close() })
	for i, want := range []Record{scan, point} {
		got, err := reopened.Snapshot().Range(t.Context(), want.Series, want.Time, want.Time)
		require.NoError(t, err)
		want.SeriesID = uint64(i + 1)
		require.Equal(t, []Record{want}, got)
	}
}
