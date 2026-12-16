// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
)

// Dispatch one request before adding another. This prevents the commit
// loop from absorbing several independent inputs into the same WAL frame.
func queuePageFrames(t *testing.T, s *Store, names []string) []<-chan error {
	t.Helper()
	done := make([]<-chan error, 0, len(names))
	for i, name := range names {
		done = append(done, queuePoint(t, s, name, int64(i+1), float64(i+1)))
		require.Eventually(t, func() bool {
			var m dto.Metric
			return s.metrics.dispatchDuration.Write(&m) == nil && m.GetHistogram().GetSampleCount() == uint64(i+1)
		}, time.Second, time.Millisecond)
	}
	return done
}

func TestWALPageIndependentFrames(t *testing.T) {
	for _, tc := range []struct {
		name                                     string
		groups, batches, bytes, pages, pageBytes int
		fail                                     bool
	}{
		{"single_page", 16, 4, 1 << 20, 1, 1 << 20, false},
		{"sync_failure", 16, 4, 1 << 20, 1, 1 << 20, true},
		// Limits on the old frame scheduler must not split an open page.
		{"old_group_limit_ignored", 1, 4, 1 << 20, 1, 1 << 20, false},
		{"old_frame_limit_ignored", 16, 1, 1 << 20, 1, 1 << 20, false},
		{"old_byte_limit_ignored", 16, 4, 1, 1, 1 << 20, false},
		// Even the header crosses a physical page boundary.
		{"stream", 16, 4, 1 << 20, 3, columnWALHeader / 2, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			opts := StoreOptions{
				MemoryBytes: 256 << 20, Durability: "wal", WALWriters: 1,
				WALBuffers: 4, WALBufferBytes: tc.pageBytes,
				WALInflightGroups: tc.groups, WALSyncBatches: tc.batches, WALSyncBytes: tc.bytes,
				WALPageWait:  50 * time.Millisecond,
				ActiveMaxAge: time.Hour, FlushInterval: time.Hour,
				Registerer: prometheus.NewRegistry(),
			}
			s, err := Open(dir, opts)
			require.NoError(t, err)
			defer s.Close()

			fault := errors.New("injected WAL page sync failure")
			syncing := make(chan uint64, 3)
			gate := make(chan struct{})
			release := sync.OnceFunc(func() { close(gate) })
			defer release()
			s.pipeline.beforeSync = func(first uint64) error {
				syncing <- first
				<-gate
				if tc.fail {
					return fault
				}
				return nil
			}

			names := []string{"alpha", "beta", "gamma"}
			done := queuePageFrames(t, s, names)
			nextSync(t, syncing, 1)
			noReceipt(t, done...)
			require.Zero(t, s.Snapshot().lsn)
			require.Positive(t, s.budget.snapshot()[inflightStage].held)
			require.EqualValues(t, 1, syncHistogram(t, s.metrics.walWrite).Count)
			release()
			for _, reply := range done {
				if tc.fail {
					require.ErrorIs(t, awaitWrite(t, reply), fault)
				} else {
					require.NoError(t, awaitWrite(t, reply))
				}
			}
			if tc.fail {
				require.Zero(t, s.Snapshot().lsn)
				require.ErrorIs(t, s.Close(), fault)
				require.Zero(t, testutil.ToFloat64(s.metrics.walWriterSyncs.WithLabelValues("0")))
				require.Zero(t, s.budget.snapshot()[inflightStage].used())
				return
			}

			require.EqualValues(t, len(names), s.Snapshot().lsn)
			require.EqualValues(t, len(names), testutil.ToFloat64(s.metrics.writerFrames.WithLabelValues("0")))
			require.EqualValues(t, len(names)-tc.pages, testutil.ToFloat64(s.metrics.walPackedFrames))
			require.EqualValues(t, tc.pages, testutil.ToFloat64(s.metrics.walWriterSyncs.WithLabelValues("0")))
			require.EqualValues(t, tc.pages, syncHistogram(t, s.metrics.walWrite).Count)
			require.Len(t, syncing, tc.pages-1)
			if tc.pageBytes < columnWALHeader {
				require.EqualValues(t, len(names), testutil.ToFloat64(s.metrics.pageSeals.WithLabelValues("oversize")))
				require.Greater(t, testutil.ToFloat64(s.metrics.writerBytes.WithLabelValues("0")), float64(tc.pageBytes*len(names)))
			}

			checkPageReplay(t, s, opts, dir, names)
		})
	}
}

// A final small frame must reach durable sync without another request,
// closing the store or filling the page.
func TestWALPageIdleTail(t *testing.T) {
	const wait = 3 * time.Millisecond
	s, err := Open(t.TempDir(), StoreOptions{
		MemoryBytes: 256 << 20, WALWriters: 1, GroupWait: wait, WALPageWait: wait,
		ActiveMaxAge: time.Hour, FlushInterval: time.Hour,
		Registerer: prometheus.NewRegistry(),
	})
	require.NoError(t, err)
	defer func() { require.NoError(t, s.Close()) }()
	require.Zero(t, s.Settings().GroupWait)
	require.Equal(t, wait, s.Settings().WALPageWait)
	started := make(chan time.Time, 1)
	s.pipeline.beforeSync = func(uint64) error {
		started <- time.Now()
		return nil
	}
	// Compare the cold segment with a new tail on an already open file.
	for i := range 2 {
		before := syncHistogram(t, s.metrics.pageWait)
		begin := time.Now()
		done := queuePoint(t, s, "tail", int64(7+i), 3)
		select {
		case at := <-started:
			elapsed := at.Sub(begin)
			page := syncHistogram(t, s.metrics.pageWait).sub(before)
			t.Logf("tail=%d request to sync=%s active page wait=%s", i+1, elapsed, time.Duration(page.NS))
			require.EqualValues(t, 1, page.Count)
			require.GreaterOrEqual(t, elapsed, wait)
		case <-time.After(2 * time.Second):
			t.Fatal("idle page never reached sync")
		}
		require.NoError(t, awaitWrite(t, done))
		require.Zero(t, syncHistogram(t, s.metrics.walWait).Count)
		require.EqualValues(t, i+1, testutil.ToFloat64(s.metrics.syncTriggers.WithLabelValues("page")))
		require.EqualValues(t, i+1, testutil.ToFloat64(s.metrics.pageSeals.WithLabelValues("deadline")))
		require.EqualValues(t, i+1, s.Snapshot().lsn)
	}
}

func checkPageReplay(t *testing.T, s *Store, opts StoreOptions, dir string, names []string) {
	t.Helper()
	// Copy only the acknowledged, idle store before Close can
	// drain the Head. The copied store must reopen from WAL alone.
	image := t.TempDir()
	require.NoError(t, os.CopyFS(image, os.DirFS(dir)))
	blocks, err := os.ReadDir(filepath.Join(image, "blocks"))
	require.NoError(t, err)
	require.Empty(t, blocks)
	require.NoError(t, s.Close())
	opts.Registerer = nil
	opts.WALPageWait = 0
	reopened, err := Open(image, opts)
	require.NoError(t, err)
	defer func() { require.NoError(t, reopened.Close()) }()
	view := reopened.Snapshot()
	require.EqualValues(t, len(names), view.lsn)
	for i, name := range names {
		rows, err := view.Range(t.Context(), name, 0, int64(len(names)+1))
		require.NoError(t, err)
		require.Len(t, rows, 1)
		require.True(t, recordsEqual(testPoint(name, int64(i+1), float64(i+1)), rows[0]))
	}
}

// Hold the first physical page in Sync while each following page reaches
// its own deadline. Fifteen sealed pages share the next Sync. The first
// page can return to the free pool only after its ordered publication.
func TestWALPageSharedSyncBacklog(t *testing.T) {
	t.Run("head", func(t *testing.T) { testPageSyncBacklog(t, false) })
	t.Run("parallel", func(t *testing.T) { testPageSyncBacklog(t, true) })
}

func testPageSyncBacklog(t *testing.T, parallel bool) {
	for _, tc := range []string{"replay", "failure"} {
		t.Run(tc, func(t *testing.T) {
			opts := StoreOptions{
				ParallelParts: parallel,
				MemoryBytes:   1 << 30, WALWriters: 1, WALBuffers: 4, WALBufferBytes: 1 << 20,
				GroupWait: 3 * time.Millisecond, WALPageWait: 3 * time.Millisecond,
				WALInflightGroups: 1, WALSyncBatches: 1, WALSyncBytes: 1,
				ActiveMaxAge: time.Hour, FlushInterval: time.Hour, Registerer: prometheus.NewRegistry(),
			}
			dir := t.TempDir()
			s, err := Open(dir, opts)
			require.NoError(t, err)
			defer s.Close()
			const count = 16
			trace := make(chan walSyncCoverage, count)
			s.pipeline.traceSync = func(c walSyncCoverage) { trace <- c }
			started := make(chan uint64, count)
			first, rest := make(chan struct{}), make(chan struct{})
			releaseFirst := sync.OnceFunc(func() { close(first) })
			releaseRest := sync.OnceFunc(func() { close(rest) })
			defer releaseFirst()
			defer releaseRest()
			fault := errors.New("failed shared WAL sync")
			s.pipeline.beforeSync = func(lsn uint64) error {
				started <- lsn
				if lsn == 1 {
					<-first
					return nil
				}
				<-rest
				if tc == "failure" {
					return fault
				}
				return nil
			}
			var replies []<-chan error
			var names []string
			for i := range count {
				name := "page-" + strconv.Itoa(i)
				names = append(names, name)
				replies = append(replies, queuePoint(t, s, name, int64(i+1), float64(i+1)))
				if i == 0 {
					nextSync(t, started, 1)
					continue
				}
				require.Eventually(t, func() bool { return len(s.pipeline.sealed) == i }, 2*time.Second, time.Millisecond)
			}
			noReceipt(t, replies...)
			require.Zero(t, s.Snapshot().lsn)
			require.Equal(t, count*opts.WALBufferBytes, s.budget.snapshot()[bufferStage].owned)
			require.Empty(t, s.pipeline.writers[0].free)
			require.Zero(t, syncHistogram(t, s.metrics.wait.WithLabelValues("wal_groups")).Count)
			releaseFirst()
			nextSync(t, started, 2)
			require.NoError(t, awaitWrite(t, replies[0]))
			require.Eventually(t, func() bool { return len(s.pipeline.writers[0].free) == 1 }, time.Second, time.Millisecond)
			noReceipt(t, replies[1:]...)
			require.EqualValues(t, 1, s.Snapshot().lsn)
			require.EqualValues(t, count, syncHistogram(t, s.metrics.walWrite).Count)
			require.Zero(t, syncHistogram(t, s.metrics.walWait).Count)
			checkPageSyncHistogram(t, s.metrics, 1, 1)
			releaseRest()
			for _, receipt := range replies[1:] {
				if tc == "failure" {
					require.ErrorIs(t, awaitWrite(t, receipt), fault)
				} else {
					require.NoError(t, awaitWrite(t, receipt))
				}
			}
			require.Empty(t, started)
			if tc == "failure" {
				checkPageSyncHistogram(t, s.metrics, 1, 1)
				require.EqualValues(t, 1, s.Snapshot().lsn)
				require.ErrorIs(t, s.Close(), fault)
				return
			}
			checkPageSyncHistogram(t, s.metrics, 2, count)
			for _, n := range []int{1, count - 1} {
				got := <-trace
				t.Logf("sync first=%d pages=%d groups=%d L0=%d rows=%d", got.firstLSN, got.pages, got.groups, got.l0, got.rows)
				require.Equal(t, n, got.pages)
				require.Equal(t, n, got.groups)
				require.Equal(t, n, got.rows)
				if parallel {
					require.Equal(t, n, got.l0)
				} else {
					require.Zero(t, got.l0)
				}
			}
			require.EqualValues(t, count, s.Snapshot().lsn)
			checkPageReplay(t, s, opts, dir, names)
		})
	}
}

// Forty separately dispatched frames exceed both the old default ring
// size and the single-group settings. A single open page owns them all.
func TestWALPageFortyFramesOneSync(t *testing.T) {
	const count = 40
	dir := t.TempDir()
	opts := StoreOptions{
		MemoryBytes: 256 << 20, Durability: "wal", WALWriters: 1,
		WALBuffers: 4, WALBufferBytes: 1 << 20,
		WALInflightGroups: 1, WALSyncBatches: 1, WALSyncBytes: 1,
		WALPageWait:  500 * time.Millisecond,
		ActiveMaxAge: time.Hour, FlushInterval: time.Hour,
		Registerer: prometheus.NewRegistry(),
	}
	s, err := Open(dir, opts)
	require.NoError(t, err)
	defer s.Close()
	started := make(chan uint64, count)
	gate := make(chan struct{})
	release := sync.OnceFunc(func() { close(gate) })
	defer release()
	s.pipeline.beforeSync = func(first uint64) error {
		started <- first
		<-gate
		return nil
	}
	names := make([]string, count)
	for i := range names {
		names[i] = "independent-frame-" + strconv.Itoa(i)
	}
	done := queuePageFrames(t, s, names)
	nextSync(t, started, 1)
	noReceipt(t, done...)
	require.Zero(t, s.Snapshot().lsn)
	require.Len(t, s.pipeline.writers[0].free, opts.WALBuffers-1)
	require.EqualValues(t, 1, syncHistogram(t, s.metrics.walWrite).Count)
	release()
	for _, reply := range done {
		require.NoError(t, awaitWrite(t, reply))
	}
	require.Empty(t, started)
	require.EqualValues(t, count, s.Snapshot().lsn)
	require.EqualValues(t, count, syncHistogram(t, s.metrics.dispatchDuration).Count)
	require.EqualValues(t, count, testutil.ToFloat64(s.metrics.writerFrames.WithLabelValues("0")))
	require.EqualValues(t, 1, testutil.ToFloat64(s.metrics.walWriterSyncs.WithLabelValues("0")))
	require.EqualValues(t, 1, syncHistogram(t, s.metrics.walWrite).Count)
	require.Zero(t, syncHistogram(t, s.metrics.wait.WithLabelValues("wal_groups")).Count)
	var frames dto.Metric
	require.NoError(t, s.metrics.pageFrames.Write(&frames))
	require.EqualValues(t, 1, frames.GetHistogram().GetSampleCount())
	require.EqualValues(t, count, frames.GetHistogram().GetSampleSum())
	checkPageSyncHistogram(t, s.metrics, 1, 1)
	require.Eventually(t, func() bool { return len(s.pipeline.writers[0].free) == opts.WALBuffers }, time.Second, time.Millisecond)
	checkPageReplay(t, s, opts, dir, names)
	t.Logf("frames=%d pages=1 writes=1 syncs=1 group waits=0 recovered=%d", count, count)
}
