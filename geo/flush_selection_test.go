// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"fmt"
	"math"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// Hold each batch after the readable handoff and before catalog publication.
// With one worker, the next batch cannot advance the source while we inspect it.
func holdPublications(t *testing.T, s *Store) (<-chan chan struct{}, func()) {
	t.Helper()
	ready := make(chan chan struct{})
	stop := make(chan struct{})
	s.storage.afterSealStep = func(event string) {
		if event != "flush-before-publish" {
			return
		}
		next := make(chan struct{})
		select {
		case <-stop:
			return
		case ready <- next:
		}
		select {
		case <-stop:
		case <-next:
		}
	}
	return ready, func() { close(stop) }
}

func TestSplitPartKeyOrderAndSnapshot(t *testing.T) {
	for _, mode := range []string{"memory", "wal"} {
		for _, width := range []int{1, 2} {
			t.Run(fmt.Sprintf("%s/rows=%d", mode, width), func(t *testing.T) {
				runSplitPart(t, t.TempDir(), mode, width, nil)
			})
		}
	}
}

func splitPartInput() ([]int, []Record) {
	// The target series is first in key order but not in append order.
	keys := []int{7, 11, 5, 9}
	rows := make([]Record, 11)
	for i := range rows {
		rows[i] = testPoint("z", int64(i), float64(i))
	}
	for i, n := range keys {
		o := &nativeObservation{scan: true, columns: testColumns(nativePoint{x: float64(n)}, nativePoint{x: float64(n)})}
		if n == 11 {
			o.columns = testColumns()
		}
		o.finishSizes()
		rows[n-1] = Record{Series: "a", Time: int64(i + 1), native: o}
	}
	return keys, rows
}

func runSplitPart(t *testing.T, dir, mode string, width int, onHandoff func(int)) {
	t.Helper()
	opts := testOptions(mode)
	opts.ActiveMaxAge, opts.FlushInterval = time.Hour, time.Hour
	opts.BackgroundConcurrency, opts.FlushConcurrency, opts.FlushPublishBatches = 1, 1, 1
	opts.FlushBatchRows = width
	s, err := Open(dir, opts)
	require.NoError(t, err)
	defer s.Close()
	ready, stop := holdPublications(t, s)
	defer stop()
	keys, rows := splitPartInput()
	require.NoError(t, s.Write(t.Context(), rows[:7]))
	earlier := s.Snapshot()
	require.NoError(t, s.Write(t.Context(), rows[7:]))
	current := s.Snapshot()
	check := func(view View) {
		t.Helper()
		got, err := view.Range(t.Context(), "a", 0, 10)
		require.NoError(t, err)
		pos := 0
		for _, n := range keys {
			if uint64(n) > view.lsn {
				continue
			}
			require.Less(t, pos, len(got))
			require.True(t, recordsEqual(rows[n-1], got[pos]), "view %d LSN %d", view.lsn, n)
			pos++
		}
		require.Len(t, got, pos)
	}
	check(earlier)
	check(current)
	done := make(chan error, 1)
	go func() { done <- s.Drain(t.Context()) }()
	for moved := 0; moved < len(rows); moved += width {
		select {
		case gate := <-ready:
			check(earlier)
			check(current)
			if moved < 4 {
				ns, err := s.storage.sealedRange(t.Context(), "a", 0, 10, current.lsn)
				require.NoError(t, err)
				var want []uint64
				for _, k := range keys[:min(moved+width, 4)] {
					want = append(want, uint64(k))
				}
				require.ElementsMatch(t, want, ns)
			}
			if onHandoff != nil {
				onHandoff(moved)
			}
			close(gate)
		case err := <-done:
			t.Fatalf("drain ended after only %d rows: %v", moved, err)
		case <-time.After(5 * time.Second):
			t.Fatal("no handoff")
		}
	}
	require.NoError(t, awaitWrite(t, done))
	check(earlier)
	check(current)
	require.NoError(t, s.Write(t.Context(), rows[4:5]))
	require.Equal(t, current.lsn, s.Snapshot().lsn)
	require.NoError(t, s.Close())
	reopened, err := Open(dir, opts)
	require.NoError(t, err)
	defer reopened.Close()
	check(reopened.Snapshot())
}

// The next batch has handed off its source, and is still absent from the
// durable catalog. The previously published rows are a prefix in key order,
// never in LSN order. Recovery must preserve the sparse membership exactly.
func TestSplitPartCrash(t *testing.T) {
	if dir := os.Getenv("GEO_SPLIT_CRASH_DIR"); dir != "" {
		width, err := strconv.Atoi(os.Getenv("GEO_SPLIT_CRASH_WIDTH"))
		require.NoError(t, err)
		moved, err := strconv.Atoi(os.Getenv("GEO_SPLIT_CRASH_ROWS"))
		require.NoError(t, err)
		runSplitPart(t, dir, os.Getenv("GEO_SPLIT_CRASH_MODE"), width, func(n int) {
			if n == moved {
				os.Exit(79)
			}
		})
		t.Fatal("missed partial handoff")
	}
	for _, mode := range []string{"wal", "memory"} {
		for _, width := range []int{1, 2} {
			for _, moved := range []int{width, 2 * width} {
				t.Run(fmt.Sprintf("%s/width=%d/published=%d", mode, width, moved), func(t *testing.T) {
					dir := t.TempDir()
					cmd := exec.Command(os.Args[0], "-test.run=^TestSplitPartCrash$")
					cmd.Env = append(os.Environ(), "GEO_SPLIT_CRASH_DIR="+dir, "GEO_SPLIT_CRASH_MODE="+mode, "GEO_SPLIT_CRASH_WIDTH="+strconv.Itoa(width), "GEO_SPLIT_CRASH_ROWS="+strconv.Itoa(moved))
					output, err := cmd.CombinedOutput()
					var exited *exec.ExitError
					require.ErrorAs(t, err, &exited, "%s", output)
					require.Equal(t, 79, exited.ExitCode(), "%s", output)
					keys, rows := splitPartInput()
					check := func(v View, full bool) {
						t.Helper()
						scans, err := v.Range(t.Context(), "a", 0, 10)
						require.NoError(t, err)
						expect := moved
						if full {
							expect = len(keys)
						}
						require.Len(t, scans, expect)
						for i, r := range scans {
							require.Equal(t, uint64(5), r.SeriesID)
							require.True(t, recordsEqual(rows[keys[i]-1], r))
						}
						points, err := v.Range(t.Context(), "z", 0, 10)
						require.NoError(t, err)
						if !full {
							require.Empty(t, points)
							return
						}
						require.Len(t, points, len(rows)-len(keys))
						for _, r := range points {
							require.NotContains(t, keys, int(r.Time)+1)
							require.True(t, recordsEqual(rows[r.Time], r))
						}
					}
					opts := testOptions(mode)
					s, err := Open(dir, opts)
					require.NoError(t, err)
					defer s.Close()
					check(s.Snapshot(), mode == "wal")
					require.NoError(t, s.Write(t.Context(), rows))
					check(s.Snapshot(), true)
					last := s.Snapshot().lsn
					require.NoError(t, s.Write(t.Context(), rows))
					require.ErrorIs(t, s.Write(t.Context(), []Record{testPoint("a", 1, 0)}), ErrConflict)
					require.Equal(t, last, s.Snapshot().lsn)
					require.NoError(t, s.Close())
					fresh, err := Open(dir, opts)
					require.NoError(t, err)
					defer fresh.Close()
					check(fresh.Snapshot(), true)
				})
			}
		}
	}
}

func TestPartLargerThanDiskBatch(t *testing.T) {
	opts := testOptions("memory")
	opts.ActiveMaxAge, opts.FlushInterval = time.Hour, time.Hour
	opts.ActiveBufferBytes = 12 << 20
	opts.MemoryPartTargetBytes, opts.MemoryPartMaxBytes = 5<<20, 6<<20
	opts.FlushBatchBytes = 1 << 20
	opts.BackgroundConcurrency, opts.FlushConcurrency, opts.FlushPublishBatches = 1, 1, 1
	reg := prometheus.NewRegistry()
	opts.Registerer = reg
	s, err := Open(t.TempDir(), opts)
	require.NoError(t, err)
	defer s.Close()
	ready, stop := holdPublications(t, s)
	defer stop()
	rows := make([]Record, 256)
	for i := range rows {
		m := &memberColumns{x: make([]float64, 1024), y: make([]float64, 1024)}
		for j := range m.x {
			m.x[j] = math.Sin(float64(i + j))
			m.y[j] = float64(j)
		}
		m.finish()
		o := &nativeObservation{scan: true, columns: m}
		o.finishSizes()
		rows[i] = Record{Series: "scan", Time: int64(len(rows) - i), native: o}
	}
	require.NoError(t, s.Write(t.Context(), rows))
	view := s.Snapshot()
	done := make(chan error, 1)
	go func() { done <- s.Drain(t.Context()) }()
	batches, transferred, prior := 0, 0, math.MaxInt
	for {
		select {
		case gate := <-ready:
			batches++
			account := s.budget.snapshot()[partStage]
			require.Less(t, account.held, prior)
			prior = account.held
			h := geoMetric(t, reg, "memory_part_size_bytes").GetHistogram()
			require.Equal(t, uint64(1), h.GetSampleCount())
			require.GreaterOrEqual(t, h.GetSampleSum(), float64(4<<20))
			require.LessOrEqual(t, h.GetSampleSum(), float64(opts.MemoryPartTargetBytes))
			ns, err := s.storage.sealedRange(t.Context(), "scan", 0, math.MaxInt64, view.lsn)
			require.NoError(t, err)
			require.Greater(t, len(ns), transferred)
			size := 0
			for j := transferred; j < len(ns); j++ {
				size += recordPayloadSize(rows[len(rows)-1-j])
			}
			require.LessOrEqual(t, size, opts.FlushBatchBytes)
			transferred = len(ns)
			for _, ts := range []int{1, transferred, min(transferred+1, len(rows)), len(rows)} {
				got, err := view.Range(t.Context(), "scan", int64(ts), int64(ts))
				require.NoError(t, err)
				require.Len(t, got, 1)
				require.True(t, recordsEqual(rows[len(rows)-ts], got[0]))
			}
			close(gate)
		case err := <-done:
			require.NoError(t, err)
			require.GreaterOrEqual(t, batches, 4)
			require.Equal(t, len(rows), transferred)
			require.Zero(t, s.budget.snapshot()[partStage].used())
			return
		case <-time.After(10 * time.Second):
			t.Fatal("flush timed out")
		}
	}
}

func TestParallelBatchesDoNotWaitForRetiredReaders(t *testing.T) {
	cfg := testOptions("wal")
	cfg.ActiveMaxAge, cfg.FlushInterval = time.Hour, time.Hour
	cfg.BackgroundConcurrency, cfg.FlushConcurrency, cfg.FlushPublishBatches = 4, 3, 5
	cfg.BackgroundBytes = 0
	cfg.FlushBatchRows = 1
	cfg.MemoryPartTargetBytes = 1
	cfg.MemoryPartsTargetCount, cfg.MemoryPartsMaxCount = 32, 64
	cfg.Registerer = prometheus.NewRegistry()
	s, err := Open(t.TempDir(), cfg)
	require.NoError(t, err)
	defer s.Close()
	gate := make(chan struct{})
	resume := sync.OnceFunc(func() { close(gate) })
	defer resume()
	s.storage.afterSealStep = func(event string) {
		if event == "flush-before-publish" {
			<-gate
		}
	}
	rows := make([]Record, 21)
	for i := range rows {
		rows[i] = testPoint("s", -int64(i)*geoWindowWidth, float64(i))
	}
	require.NoError(t, s.Write(t.Context(), rows))
	before := s.Snapshot()
	done := make(chan error, 1)
	go func() { done <- s.Drain(t.Context()) }()
	require.Eventually(t, func() bool {
		return testutil.ToFloat64(s.metrics.queuedBatches) == 8 && testutil.ToFloat64(s.metrics.stagedRows) == 8
	}, 5*time.Second, 2*time.Millisecond)
	pinned, release := s.storage.pinReadable()
	unpin := sync.OnceFunc(release)
	defer unpin()
	require.Len(t, pinned.staged, 8)
	resume()
	require.NoError(t, awaitWrite(t, done))
	require.Positive(t, s.budget.snapshot()[retiredStage].held)
	require.Zero(t, testutil.ToFloat64(s.metrics.queuedBatches))
	for i := range rows {
		rows[i].Time++
	}
	require.NoError(t, s.Write(t.Context(), rows))
	require.NoError(t, s.Drain(t.Context()))
	got, err := before.Range(t.Context(), "s", math.MinInt64, math.MaxInt64)
	require.NoError(t, err)
	require.Len(t, got, len(rows))
	for i, r := range got {
		require.Equal(t, -int64(len(rows)-i-1)*geoWindowWidth, r.Time)
	}
	got, err = s.Snapshot().Range(t.Context(), "s", math.MinInt64, math.MaxInt64)
	require.NoError(t, err)
	require.Len(t, got, 2*len(rows))
	unpin()
	require.Zero(t, s.budget.snapshot()[retiredStage].used())
	require.Zero(t, testutil.ToFloat64(s.metrics.queuedBatches))
}
