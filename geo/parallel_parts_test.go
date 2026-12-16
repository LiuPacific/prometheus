// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"
)

func parallelOptions(mode string) StoreOptions {
	o := StoreOptions{
		Durability: mode, ParallelParts: true, MemoryBytes: 128 << 20,
		Registerer: prometheus.NewRegistry(), FlushInterval: time.Hour,
	}
	if mode == "wal" {
		o.WALPageWait = 3 * time.Millisecond
	}
	return o
}

func TestParallelPartsInPlaceIndex(t *testing.T) {
	const n = 2071
	keys := []string{"a", "zz", "middling-001", "middling-010", "middle", "middling-002"}
	summaries := make([]seriesSummary, len(keys))
	for i, name := range keys {
		summaries[i].seriesIndex = seriesIndex{name: name, id: uint64(i + 1), order: seriesOrder("middle", name)}
	}
	for _, windows := range []int{1, 3} {
		p := &memoryPart{rows: make([]memoryPartRow, n), byLSN: make([]int, n), windows: make([]memoryPartWindow, 0, windows)}
		j := partBuild{part: p, first: 1<<63 + 17, reserved: partBuildBytes(n, 0, windows)}
		for i := range n {
			p.byLSN[i] = -1 // A reused reverse index need not be zero.
			ss := &summaries[(i*11)%len(keys)]
			ts := int64((i*349)%211) - int64(i%windows)*geoWindowWidth
			r := testPoint(ss.name, ts, float64(i))
			r.SeriesID = ss.id
			if i%3 == 0 {
				j.items = append(j.items, &item{record: r})
			}
			j.items = append(j.items, &item{record: r, summary: ss, fresh: true})
			j.rows = append(j.rows, r)
		}
		j.build()
		require.NoError(t, j.err)
		require.Len(t, p.windows, windows)
		seen := make([]bool, n)
		for pos, v := range p.rows {
			i := v.sequence - j.first
			require.False(t, seen[i])
			seen[i] = true
			require.Equal(t, pos, p.byLSN[i])
			require.Same(t, &summaries[j.rows[i].SeriesID-1].seriesIndex, v.index)
			require.Equal(t, j.rows[i].Time, v.time)
			require.Equal(t, recordPayloadSize(j.rows[i]), v.payload)
			if pos > 0 {
				u := p.rows[pos-1]
				require.Negative(t, compareMemoryKeys(geoWindow(u.time), u.index.name, u.time, u.sequence,
					geoWindow(v.time), v.index.name, v.time, v.sequence))
			}
		}
	}
}

func TestParallelDecodeHandoff(t *testing.T) {
	o := parallelOptions("memory")
	o.DecodeWait = 5 * time.Second
	s, err := Open(t.TempDir(), o)
	require.NoError(t, err)
	defer s.Close()
	opts := DefaultReceiverOptions()
	opts.DecodeConcurrency = 3
	h, err := NewReceiver(s, opts)
	require.NoError(t, err)
	b := s.budget
	before := b.snapshot()[decodeStage].used()
	var held [3]decodeLease
	for i := range held {
		_, held[i], err = h.acquire(t.Context(), 100)
		require.NoError(t, err)
	}
	type outcome struct {
		lease decodeLease
		err   error
	}
	first, cancel := context.WithCancel(t.Context())
	defer cancel()
	var replies [3]chan outcome
	for i := range replies {
		ctx := t.Context()
		if i == 0 {
			ctx = first
		}
		replies[i] = make(chan outcome, 1)
		go func() {
			_, l, e := h.acquire(ctx, int64(80+i))
			replies[i] <- outcome{l, e}
		}()
		require.Eventually(t, func() bool { return b.queuedDecoders.Load() == int64(i+1) }, time.Second, time.Millisecond)
	}
	func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		// Return two slots together. The third waiter must not be
		// admitted until cancellation of the first returns its grant.
		held[0].release()
		held[1].release()
		h.inflight -= 2
		h.wakeAdmissions()
		require.Equal(t, 3, h.inflight)
		require.Equal(t, 1, h.waiters)
		require.Equal(t, 82, h.waitingBytes)
		require.Equal(t, 2.0, testutil.ToFloat64(s.metrics.decoderGrants))
		cancel()
	}()
	for i, reply := range replies {
		select {
		case v := <-reply:
			if i == 0 {
				require.ErrorIs(t, v.err, context.Canceled)
				require.Nil(t, v.lease.b)
			} else {
				require.NoError(t, v.err)
				require.Equal(t, 80+i, v.lease.bytes)
				held[i-1] = v.lease
			}
		case <-time.After(time.Second):
			t.Fatal("decoder handoff stalled")
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	require.Equal(t, 3, h.inflight)
	require.Zero(t, h.waiters)
	require.Zero(t, h.waitingBytes)
	require.Zero(t, b.queuedDecoders.Load())
	for i := range held {
		held[i].release()
		h.inflight--
	}
	require.Equal(t, before, b.snapshot()[decodeStage].used())
	b.mu.Lock()
	defer b.mu.Unlock()
	require.Zero(t, b.receipts)
}

func TestParallelPartsOrderedGates(t *testing.T) {
	o := parallelOptions("wal")
	o.WALPageWait = time.Second
	s, err := Open(t.TempDir(), o)
	require.NoError(t, err)
	defer s.Close()
	syncGate, buildGate := make(chan struct{}), make(chan struct{})
	releaseSync := sync.OnceFunc(func() { close(syncGate) })
	releaseBuild := sync.OnceFunc(func() { close(buildGate) })
	defer releaseBuild()
	defer releaseSync()
	synced := make(chan uint64, 2)
	trace := make(chan walSyncCoverage, 2)
	s.pipeline.traceSync = func(c walSyncCoverage) { trace <- c }
	s.pipeline.beforeSync = func(n uint64) error {
		synced <- n
		<-syncGate
		return nil
	}
	s.builders.beforeBuild = func(n uint64) error {
		if n == 3 {
			<-buildGate
		}
		return nil
	}
	var done []<-chan error
	var jobs []*partBuild
	for n := 1; n <= 6; n++ {
		done = append(done, queuePoint(t, s, strconv.Itoa(n), int64(n), float64(n)))
		var current *partBuild
		require.Eventually(t, func() bool {
			p := s.pipeline
			p.pageMu.Lock()
			defer p.pageMu.Unlock()
			if p.open == nil || p.open.last.first != uint64(n) {
				return false
			}
			current = p.open.last.source.build.job
			return current != nil
		}, time.Second, time.Millisecond)
		jobs = append(jobs, current)
		if n%3 == 0 {
			s.pipeline.flushPage("test")
		}
	}
	nextSync(t, synced, 1)
	for i, j := range jobs {
		if i != 2 {
			select {
			case <-j.done:
				require.NoError(t, j.err)
				require.Equal(t, 1, j.part.count())
			case <-time.After(2 * time.Second):
				t.Fatal("builder stalled behind WAL or earlier builder")
			}
		}
	}
	require.Zero(t, s.Snapshot().lsn)
	noReceipt(t, done...)
	require.Positive(t, s.budget.snapshot()[partStage].reserved)
	releaseSync()
	nextSync(t, synced, 4)
	require.NoError(t, awaitWrite(t, done[0]))
	require.NoError(t, awaitWrite(t, done[1]))
	require.Eventually(t, func() bool { return testutil.ToFloat64(s.metrics.writerFrames.WithLabelValues("0")) == 6 }, time.Second, time.Millisecond)
	old := s.Snapshot()
	require.EqualValues(t, 2, old.lsn)
	noReceipt(t, done[2:]...)
	releaseBuild()
	for _, ch := range done[2:] {
		require.NoError(t, awaitWrite(t, ch))
	}
	require.EqualValues(t, 6, s.Snapshot().lsn)
	series, err := old.Series(t.Context())
	require.NoError(t, err)
	require.Equal(t, []string{"1", "2"}, series)
	require.EqualValues(t, 2, syncHistogram(t, s.metrics.walSync).Count)
	for _, start := range []uint64{1, 4} {
		got := <-trace
		t.Logf("sync first=%d pages=%d frames=groups=%d L0=%d rows=%d", got.firstLSN, got.pages, got.groups, got.l0, got.rows)
		require.Equal(t, walSyncCoverage{firstLSN: start, pages: 1, groups: 3, l0: 3, rows: 3}, got)
	}
	require.EqualValues(t, 6, testutil.ToFloat64(s.metrics.partBuilds.WithLabelValues("l0")))
	wait := syncHistogram(t, s.metrics.storageStage.WithLabelValues("l0", "predecessor"))
	require.EqualValues(t, 6, wait.Count)
	require.Positive(t, wait.NS, "groups 4–6 completed before the paused build of group 3")
	require.Zero(t, s.budget.snapshot()[activeStage].peak)
	require.Zero(t, s.budget.snapshot()[frozenStage].peak)
	require.NoError(t, s.Drain(t.Context()))
	require.Zero(t, s.budget.snapshot()[partStage].used())
}

func TestParallelPartsMergeAndReaders(t *testing.T) {
	for _, mode := range []string{"wal", "memory"} {
		t.Run(mode, func(t *testing.T) {
			o := parallelOptions(mode)
			o.MemoryMergeMaxInputs = 2
			dir := t.TempDir()
			s, err := Open(dir, o)
			require.NoError(t, err)
			defer s.Close()
			gate, started := make(chan struct{}), make(chan struct{})
			release := sync.OnceFunc(func() { close(gate) })
			defer release()
			block := sync.OnceFunc(func() { close(started); <-gate })
			s.storage.afterSealStep = func(step string) {
				if step == "memory-merge" {
					block()
				}
			}
			a, b, c := testPoint("a", 30, 1), testPoint("a", 10, 2), testPoint("a", 20, 3)
			require.NoError(t, s.Write(t.Context(), []Record{a}))
			old := s.Snapshot()
			record, unpin, ok, err := s.borrowResident(1, nil, nil)
			require.NoError(t, err)
			require.True(t, ok)
			require.NoError(t, s.Write(t.Context(), []Record{b}))
			select {
			case <-started:
			case <-time.After(time.Second):
				t.Fatal("merge not started")
			}
			require.NoError(t, s.Write(t.Context(), []Record{c}))
			require.NoError(t, s.Write(t.Context(), []Record{c}))
			require.ErrorIs(t, s.Write(t.Context(), []Record{testPoint("a", 20, 99)}), ErrConflict)
			require.EqualValues(t, 3, s.Snapshot().lsn)
			a.SeriesID, b.SeriesID, c.SeriesID = 1, 1, 1
			check := func(v View, want ...Record) {
				r, e := v.Range(t.Context(), "a", 0, 40)
				require.NoError(t, e)
				checkRecords(t, want, r)
			}
			check(old, a)
			check(s.Snapshot(), b, c, a)
			q := NewQuery(s.Snapshot(), nil, DefaultQueryLimits())
			got, err := q.latest(t.Context(), "a", 10)
			require.NoError(t, err)
			require.EqualValues(t, 10, got.time)
			require.Equal(t, 1, q.probes.l0)
			require.Equal(t, 2, q.probes.skipped)
			require.True(t, recordsEqual(a, record))
			release()
			require.Eventually(t, func() bool { return testutil.ToFloat64(s.metrics.memoryMerges) > 0 }, time.Second, time.Millisecond)
			check(old, a)
			check(s.Snapshot(), b, c, a)
			require.NoError(t, s.Drain(t.Context()))
			check(old, a)
			check(s.Snapshot(), b, c, a)
			require.True(t, recordsEqual(a, record))
			require.Positive(t, s.budget.snapshot()[retiredStage].held)
			unpin()
			require.Zero(t, s.budget.snapshot()[retiredStage].held)
			require.Zero(t, s.budget.snapshot()[partStage].used())
			require.NoError(t, s.Close())
			reopened, e := Open(dir, o)
			require.NoError(t, e)
			defer reopened.Close()
			check(reopened.Snapshot(), b, c, a)
		})
	}
}

// Leave a real, torn first frame in the active file, including its header.
// Recovery must reject this suffix even though the L0 may already be ready.
type interruptedPage struct {
	walSyncFile
	limit int
	err   error
}

func (f interruptedPage) Write(data []byte) (int, error) {
	n, err := f.walSyncFile.Write(data[:f.limit])
	return n, errors.Join(err, f.err)
}

func TestParallelPartsFailure(t *testing.T) {
	for _, phase := range []string{"write", "sync", "build", "install"} {
		t.Run(phase, func(t *testing.T) {
			o := parallelOptions("wal")
			o.WALPageWait = time.Second
			dir := t.TempDir()
			s, err := Open(dir, o)
			require.NoError(t, err)
			defer s.Close()
			bad := errors.New("injected " + phase + " failure")
			fault := func(n uint64) error {
				if n == 2 {
					return bad
				}
				return nil
			}
			switch phase {
			case "sync":
				s.pipeline.beforeSync = func(uint64) error { return bad }
			case "build":
				s.builders.beforeBuild = fault
			case "install":
				s.builders.beforeInstall = fault
			}
			done := queuePageFrames(t, s, []string{"a", "b", "c"})
			require.Eventually(t, func() bool {
				p := s.pipeline
				p.pageMu.Lock()
				defer p.pageMu.Unlock()
				if p.open == nil || p.open.frames != 3 || p.open.pendingBytes != 0 {
					return false
				}
				if phase == "write" {
					h := p.open.first
					h.file = interruptedPage{h.file, h.length - 1, bad}
				}
				p.sealPage("test")
				return true
			}, time.Second, time.Millisecond)
			durable := phase == "build" || phase == "install"
			for i, ch := range done {
				if i == 0 && durable {
					require.NoError(t, awaitWrite(t, ch))
				} else {
					require.ErrorIs(t, awaitWrite(t, ch), bad)
				}
			}
			if !durable {
				require.Zero(t, s.Snapshot().lsn)
			} else {
				require.EqualValues(t, 1, s.Snapshot().lsn)
			}
			require.ErrorIs(t, s.Close(), bad)
			b := s.budget.snapshot()
			require.Zero(t, b[inflightStage].used())
			require.Zero(t, b[partStage].used())
			reopened, e := Open(dir, o)
			require.NoError(t, e)
			defer reopened.Close()
			if durable {
				require.EqualValues(t, 3, reopened.Snapshot().lsn)
			} else if phase == "write" {
				require.Zero(t, reopened.Snapshot().lsn)
			}
			for i, key := range []string{"a", "b", "c"} {
				require.NoError(t, reopened.Write(t.Context(), []Record{testPoint(key, int64(i+1), float64(i+1))}))
			}
			require.EqualValues(t, 3, reopened.Snapshot().lsn)
		})
	}
}

func TestParallelPartsCanceledReceipt(t *testing.T) {
	dir := t.TempDir()
	o := parallelOptions("wal")
	s, err := Open(dir, o)
	require.NoError(t, err)
	defer s.Close()
	inSync, gate := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(gate) })
	defer release()
	s.pipeline.beforeSync = func(first uint64) error {
		if first == 1 {
			close(inSync)
			<-gate
		}
		return nil
	}
	packet := []Record{testPoint("a", 11, 123), testPoint("b", 22, 456)}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- s.Write(ctx, packet) }()
	select {
	case <-inSync:
	case <-time.After(time.Second):
		t.Fatal("write did not reach WAL sync")
	}
	cancel()
	require.ErrorIs(t, awaitWrite(t, result), context.Canceled)
	require.Zero(t, s.Snapshot().lsn)
	release()
	require.Eventually(t, func() bool { return s.Snapshot().lsn == 2 }, time.Second, time.Millisecond)
	require.NoError(t, s.Write(t.Context(), packet))
	require.EqualValues(t, 2, s.Snapshot().lsn)
	require.NoError(t, s.Close())
	reopened, err := Open(dir, o)
	require.NoError(t, err)
	defer reopened.Close()
	for _, row := range packet {
		got, err := reopened.Snapshot().Range(t.Context(), row.Series, 0, 30)
		require.NoError(t, err)
		require.Len(t, got, 1)
		require.True(t, recordsEqual(row, got[0]))
	}
}

func TestParallelPartsBoundedDuringSlowMerge(t *testing.T) {
	for _, mode := range []string{"memory", "wal"} {
		t.Run(mode, func(t *testing.T) {
			o := parallelOptions(mode)
			o.BackgroundConcurrency, o.FlushConcurrency = 1, 1
			o.MemoryMergeMaxInputs = 2
			o.MemoryPartsTargetCount, o.MemoryPartsMaxCount = 4, 6
			o.MemoryPartsBytes = 256 << 10
			s, err := Open(t.TempDir(), o)
			require.NoError(t, err)
			defer s.Close()
			entered, gate := make(chan struct{}), make(chan struct{})
			release := sync.OnceFunc(func() { close(gate) })
			defer release()
			pause := sync.OnceFunc(func() { close(entered); <-gate })
			s.storage.afterSealStep = func(step string) {
				if step == "memory-merge" {
					pause()
				}
			}
			for i := 1; i <= 5; i++ {
				require.NoError(t, s.Write(t.Context(), []Record{testPoint("a", int64(i), float64(i))}))
				if i == 2 {
					select {
					case <-entered:
					case <-time.After(time.Second):
						t.Fatal("merge did not start")
					}
				}
			}
			old := s.Snapshot()
			done := queuePoint(t, s, "a", 6, 6)
			value := func(key string) float64 { return testutil.ToFloat64(s.metrics.queue.WithLabelValues(key)) }
			require.Eventually(t, func() bool {
				return value("l0") == 5 && value("part_install") == 1 && value("write_queue") > 0
			}, 500*time.Millisecond, time.Millisecond)
			noReceipt(t, done)
			require.EqualValues(t, 5, s.Snapshot().lsn)
			require.EqualValues(t, o.MemoryPartsMaxCount, value("memory_parts")+value("part_install"))
			require.EqualValues(t, o.MemoryPartsMaxCount, testutil.ToFloat64(s.metrics.partSlotPeak))
			held := s.budget.snapshot()[partStage]
			require.Positive(t, held.reserved)
			require.LessOrEqual(t, held.peak, o.MemoryPartsBytes)
			release()
			require.NoError(t, awaitWrite(t, done))
			// No Drain or Close wake-up. An idle final batch independently
			// advances past merge, flush, handoff and manifest installation.
			require.Eventually(t, func() bool {
				return testutil.ToFloat64(s.metrics.unpublished) == 0 && s.budget.snapshot()[partStage].used() == 0
			}, 3*time.Second, time.Millisecond)
			require.Positive(t, syncHistogram(t, s.metrics.wait.WithLabelValues("part_slots")).Count)
			require.LessOrEqual(t, s.budget.snapshot()[partStage].peak, o.MemoryPartsBytes)
			for _, view := range []View{old, s.Snapshot()} {
				rows, err := view.Range(t.Context(), "a", 0, 10)
				require.NoError(t, err)
				require.Len(t, rows, int(view.lsn))
			}
			require.EqualValues(t, 6, s.Snapshot().lsn)
			require.EqualValues(t, o.MemoryPartsMaxCount, testutil.ToFloat64(s.metrics.partSlotPeak))
		})
	}
}

func TestParallelPartsSplitAndDrain(t *testing.T) {
	for _, mode := range []string{"memory", "wal"} {
		t.Run(mode, func(t *testing.T) {
			o := parallelOptions(mode)
			o.MemoryPartsTargetCount, o.MemoryPartsMaxCount = 2, 3
			o.MemoryPartMaxBytes = 20 << 10
			o.MemoryPartsBytes = 60 << 10
			o.FlushBatchRows = 93
			if mode == "wal" {
				o.WALBufferBytes = 16 << 10
			}
			s, err := Open(t.TempDir(), o)
			require.NoError(t, err)
			defer s.Close()
			var rows []Record
			for i := range 1620 {
				rows = append(rows, testPoint("a", int64(i%3)*7200000+int64(1620-i), float64(i)))
			}
			require.NoError(t, s.Write(t.Context(), slices.Clone(rows)))
			require.EqualValues(t, len(rows), s.Snapshot().lsn)
			require.NoError(t, s.Drain(t.Context()))
			require.NoError(t, s.Write(t.Context(), slices.Clone(rows)))
			require.EqualValues(t, len(rows), s.Snapshot().lsn)
			all, e := s.Snapshot().Range(t.Context(), "a", 0, 22000000)
			require.NoError(t, e)
			require.Len(t, all, len(rows))
			b := s.budget.snapshot()
			require.Zero(t, b[partStage].used())
			require.LessOrEqual(t, b[partStage].peak, o.MemoryPartsBytes)
		})
	}
}

func TestParallelPartsCrash(t *testing.T) {
	opts := parallelOptions("wal")
	opts.MemoryMergeMaxInputs = 2
	cfg, packet := v2Fixture()
	if dir := os.Getenv("GEO_PART_CRASH_DIR"); dir != "" {
		phase := os.Getenv("GEO_PART_CRASH_PHASE")
		s, err := Open(dir, opts)
		require.NoError(t, err)
		h, err := NewReceiver(s, cfg)
		require.NoError(t, err)
		s.builders.beforeInstall = func(uint64) error {
			if phase == "install" {
				os.Exit(73)
			}
			return nil
		}
		s.storage.afterSealStep = func(step string) {
			if phase == step {
				os.Exit(73)
			}
		}
		postV2(t, h, packet, 204)
		for i := range 3 {
			require.NoError(t, s.Write(t.Context(), []Record{testPoint("z", int64(i), float64(i))}))
		}
		if phase == "memory-merge" {
			time.Sleep(time.Second)
		}
		require.NoError(t, s.Close())
		t.Fatal("crash boundary not reached")
	}
	for _, phase := range []string{"install", "memory-merge", "block-renamed", "manifest-synced"} {
		t.Run(phase, func(t *testing.T) {
			dir := t.TempDir()
			cmd := exec.Command(os.Args[0], "-test.run=^TestParallelPartsCrash$")
			cmd.Env = append(os.Environ(), "GEO_PART_CRASH_DIR="+dir, "GEO_PART_CRASH_PHASE="+phase)
			buf, err := cmd.CombinedOutput()
			var status *exec.ExitError
			require.ErrorAs(t, err, &status, "%s", buf)
			require.Equal(t, 73, status.ExitCode(), "%s", buf)
			s, err := Open(dir, opts)
			require.NoError(t, err)
			defer s.Close()
			before := s.Snapshot().lsn
			require.GreaterOrEqual(t, before, uint64(4))
			h, err := NewReceiver(s, cfg)
			require.NoError(t, err)
			postV2(t, h, packet, 204)
			require.Equal(t, before, s.Snapshot().lsn)
		})
	}
}

// A memory-mode receipt establishes visibility. Only a durable manifest
// establishes recovery. Use a previous checkpoint to distinguish a clean
// empty store from a store which lost the earlier durable prefix as well.
func TestParallelMemoryCrash(t *testing.T) {
	opts := parallelOptions("memory")
	opts.BackgroundConcurrency, opts.FlushConcurrency, opts.MemoryMergeMaxInputs = 1, 1, 2
	cfg, packet := v2Fixture()
	const seed = `{"__name__":"car_location","id":"seed"}`
	if dir := os.Getenv("GEO_MEMORY_CRASH_DIR"); dir != "" {
		phase := os.Getenv("GEO_MEMORY_CRASH_PHASE")
		s, err := Open(dir, opts)
		require.NoError(t, err)
		h, err := NewReceiver(s, cfg)
		require.NoError(t, err)
		var armed atomic.Bool
		s.storage.afterSealStep = func(step string) {
			if step == phase && armed.Load() {
				os.Exit(73)
			}
		}
		require.NoError(t, s.Write(t.Context(), []Record{testPoint(seed, 1, 9)}))
		require.NoError(t, s.Drain(t.Context()))
		armed.Store(true)
		postV2(t, h, packet, 204)
		require.EqualValues(t, 5, s.Snapshot().lsn)
		if phase == "memory-merge" {
			require.NoError(t, s.Write(t.Context(), []Record{testPoint(seed, 2, 10)}))
			time.Sleep(2 * time.Second)
		}
		require.NoError(t, s.Drain(t.Context()))
		t.Fatal("crash boundary not reached")
	}
	for _, phase := range []string{"memory-merge", "block-renamed", "flush-before-publish", "manifest-synced"} {
		t.Run(phase, func(t *testing.T) {
			dir := t.TempDir()
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestParallelMemoryCrash$")
			cmd.Env = append(os.Environ(), "GEO_MEMORY_CRASH_DIR="+dir, "GEO_MEMORY_CRASH_PHASE="+phase)
			buf, err := cmd.CombinedOutput()
			var status *exec.ExitError
			require.ErrorAs(t, err, &status, "%s", buf)
			require.Equal(t, 73, status.ExitCode(), "%s", buf)
			s, err := Open(dir, opts)
			require.NoError(t, err)
			defer s.Close()
			want := uint64(1)
			if phase == "manifest-synced" {
				want = 5
			}
			require.Equal(t, want, s.Snapshot().lsn)
			rows, err := s.Snapshot().Range(t.Context(), seed, 0, 3)
			require.NoError(t, err)
			require.Len(t, rows, 1)
			require.Equal(t, 9.0, rows[0].native.points()[0].x)
			h, err := NewReceiver(s, cfg)
			require.NoError(t, err)
			for range 2 {
				postV2(t, h, packet, 204)
				require.EqualValues(t, 5, s.Snapshot().lsn)
			}
			q := NewQuery(s.Snapshot(), h.QuerySchemas(), DefaultQueryLimits())
			var age int64
			g, err := q.ReadFiltered(t.Context(), metricMatchers("weather_scan"), 0, &age, nil)
			require.NoError(t, err)
			defer g.Release()
			require.Len(t, g.Observations, 2)
			observation := g.Observations[0]
			require.Equal(t, "A", observation.Labels.Get("id"))
			require.Len(t, observation.Points, 3)
			require.Equal(t, observation.Points[0].X, observation.Points[1].X)
			require.Equal(t, 25.3, observation.Points[0].Attrs["temperature"].Number)
			require.NotContains(t, observation.Points[1].Attrs, "temperature")
			require.Contains(t, observation.Points[2].Attrs, "temperature")
			require.Zero(t, observation.Points[2].Attrs["temperature"].Number)
		})
	}
}

// A stalled codec must not own the coordinator lock or prevent a later
// frame from being dispatched and indexed. A timer can close the page while
// both frames are outstanding, but neither can reach the file prematurely.
func TestParallelPageEncoder(t *testing.T) {
	o := parallelOptions("wal")
	o.WALPageWait = time.Second
	s, err := Open(t.TempDir(), o)
	require.NoError(t, err)
	defer s.Close()
	p := s.pipeline
	entered, gate := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(gate) })
	defer release()
	p.beforeFrame = func(n uint64) {
		if n == 1 {
			close(entered)
			<-gate
		}
	}
	a := queuePoint(t, s, "one", 1, 1)
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("first encoder did not start")
	}
	b := queuePoint(t, s, "two", 2, 2)
	var reserved int
	var done chan struct{}
	require.Eventually(t, func() bool {
		p.pageMu.Lock()
		defer p.pageMu.Unlock()
		pg := p.open
		if pg == nil || pg.frames != 2 {
			return false
		}
		for h := pg.first; h != nil; h = h.next {
			select {
			case <-h.source.build.job.done:
			default:
				return false
			}
		}
		reserved = pg.pendingBytes
		done = pg.done
		return reserved == pg.first.plan.bytes+pg.last.plan.bytes && pg.block.used == 0
	}, time.Second, time.Millisecond)
	require.Positive(t, reserved)
	require.LessOrEqual(t, reserved, s.opts.WALBufferBytes)
	p.expirePage(done)
	require.Empty(t, p.sealed)
	require.Zero(t, s.Snapshot().lsn)
	noReceipt(t, a, b)
	release()
	require.NoError(t, awaitWrite(t, a))
	require.NoError(t, awaitWrite(t, b))
	require.EqualValues(t, 2, s.Snapshot().lsn)
	var metric dto.Metric
	require.NoError(t, s.metrics.syncL0.Write(&metric))
	require.Equal(t, 2.0, metric.GetHistogram().GetSampleSum())
	require.EqualValues(t, 1, syncHistogram(t, s.metrics.syncL0).Count)
}
