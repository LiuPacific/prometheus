// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
)

func nextSync(t testing.TB, synced <-chan uint64, want uint64) {
	t.Helper()
	select {
	case n := <-synced:
		require.Equal(t, want, n)
	case <-time.After(5 * time.Second):
		t.Fatalf("WAL sync for LSN %d not reached", want)
	}
}

func queuePoint(t testing.TB, s *Store, name string, ts int64, x float64) <-chan error {
	t.Helper()
	rows := []Record{testPoint(name, ts, x)}
	require.NoError(t, packPointRows(rows, s.opts, nil))
	batch, err := enqueueTest(s, rows)
	require.NoError(t, err)
	return batch.done
}

func awaitWrite(t testing.TB, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("no terminal write receipt")
	}
	return nil
}

func noReceipt(t testing.TB, replies ...<-chan error) {
	t.Helper()
	for _, done := range replies {
		select {
		case err := <-done:
			t.Fatalf("premature acknowledgement or failure: %v", err)
		default:
		}
	}
}

// Dispatch a second lane while lane zero still owns the first sync. The
// buffers are reusable but the LSN, geometry and receipts are not.
func TestWALIndependentLanesOrderedVisibility(t *testing.T) {
	for _, failure := range []bool{false, true} {
		t.Run(fmt.Sprint("failed_first_sync_", failure), func(t *testing.T) {
			o := testOptions("wal")
			o.WALWriters, o.WALBuffers, o.WALSyncBatches = 2, 2, 1
			o.GroupWait = 0
			o.Registerer = prometheus.NewRegistry()
			s, err := Open(t.TempDir(), o)
			require.NoError(t, err)
			defer s.Close()
			synced := make(chan uint64, 8)
			gate := make(chan struct{})
			release := sync.OnceFunc(func() { close(gate) })
			defer release()
			injected := errors.New("injected sync failure")
			s.pipeline.beforeSync = func(n uint64) error {
				synced <- n
				if n == 1 {
					<-gate
					if failure {
						return injected
					}
				}
				return nil
			}
			a := queuePoint(t, s, "a", 10, 5)
			nextSync(t, synced, 1)
			// The same key must wait for the first definition. An independent
			// series can reach a different writer immediately.
			retry := queuePoint(t, s, "a", 10, 5)
			conflict := queuePoint(t, s, "a", 10, 7)
			b := queuePoint(t, s, "b", 10, 5)
			nextSync(t, synced, 2)
			c := queuePoint(t, s, "c", 10, 5)
			require.Eventually(t, func() bool { return len(s.pipeline.writers[0].ready) == 1 }, 3*time.Second, time.Millisecond)
			require.Eventually(t, func() bool { return testutil.ToFloat64(s.metrics.syncedPending) == 1 }, 3*time.Second, time.Millisecond)
			before := s.Snapshot()
			require.Zero(t, before.lsn)
			noReceipt(t, a, b, c, retry, conflict)
			balances := s.budget.snapshot()
			require.Zero(t, balances[activeStage].used())
			require.Positive(t, balances[inflightStage].held)
			require.Positive(t, balances[queueStage].held)
			release()
			if failure {
				for _, done := range []<-chan error{a, b, c, retry, conflict} {
					require.ErrorIs(t, awaitWrite(t, done), injected)
				}
				require.Zero(t, s.Snapshot().lsn)
				require.ErrorIs(t, s.Close(), injected)
				require.Equal(t, 1., testutil.ToFloat64(s.metrics.syncedFailed))
			} else {
				for _, done := range []<-chan error{a, b, c, retry} {
					require.NoError(t, awaitWrite(t, done))
				}
				require.ErrorIs(t, awaitWrite(t, conflict), ErrConflict)
				require.Equal(t, uint64(3), s.Snapshot().lsn)
				got, err := before.Range(t.Context(), "a", 0, 20)
				require.NoError(t, err)
				require.Empty(t, got)
				got, err = s.Snapshot().Range(t.Context(), "a", 0, 20)
				require.NoError(t, err)
				require.Len(t, got, 1)
				require.True(t, recordsEqual(testPoint("a", 10, 5), got[0]))
				require.NoError(t, s.Close())
			}
			require.Zero(t, testutil.ToFloat64(s.metrics.syncedPending))
			for _, idx := range []stage{queueStage, inflightStage} {
				require.Zero(t, s.budget.snapshot()[idx].used())
			}
		})
	}
}

func TestWALKeepsWritingAcrossFullHeadAndRotation(t *testing.T) {
	t.Run("rotate", func(t *testing.T) { holdHeadThroughWAL(t, 1, 3, 1, nil) })
	for _, writers := range []int{1, 2} {
		for _, groups := range []int{2, 4, 8, 16} {
			t.Run(fmt.Sprintf("writers%d_groups%d", writers, groups), func(t *testing.T) {
				holdHeadThroughWAL(t, writers, groups, 4<<20, nil)
			})
		}
	}
}

// A large scan bypasses the Active limit only at its own publication.
// It must leave the single flush worker available to the preceding Point.
func TestWALDirectAfterBlockedHead(t *testing.T) {
	points := make([]nativePoint, 128)
	for j := range points {
		points[j] = nativePoint{x: float64(j), y: float64(-j)}
	}
	r := Record{Series: "direct", Time: 3, native: &nativeObservation{scan: true, columns: testColumns(points...)}}
	r.native.finishSizes()
	for _, writers := range []int{1, 2} {
		t.Run(strconv.Itoa(writers), func(t *testing.T) { holdHeadThroughWAL(t, writers, 4, 4<<20, &r) })
	}
}

func holdHeadThroughWAL(t *testing.T, writers, groups, segment int, direct *Record) {
	o := testOptions("wal")
	o.GroupWait = 0
	o.WALBufferBytes = 128
	o.WALSegmentBytes = segment
	o.WALWriters, o.WALBuffers, o.WALSyncBatches = writers, 4, 1
	o.ActiveHeadBytes, o.ActiveBufferBytes, o.FrozenHeadBytes = 1024, 1, o.quotaMinimums()[frozenStage]
	partLimit := o.quotaMinimums()[partStage]
	o.MemoryPartsBytes, o.MemoryPartTargetBytes, o.MemoryPartMaxBytes, o.MemoryPartsFlushBytes = partLimit, 1, partLimit, 1
	o.FlushConcurrency, o.BackgroundConcurrency = 1, 1
	o.WALInflightGroups = groups
	o.Registerer = prometheus.NewRegistry()
	dir := t.TempDir()
	s, err := Open(dir, o)
	require.NoError(t, err)
	defer s.Close()
	blocked := make(chan struct{})
	gate := make(chan struct{})
	release := sync.OnceFunc(func() { close(gate) })
	defer release()
	hold := sync.OnceFunc(func() { close(blocked); <-gate })
	s.storage.afterSealStep = func(step string) {
		if step == "flush-build" {
			hold()
		}
	}
	synced := make(chan uint64, groups+4)
	s.pipeline.beforeSync = func(n uint64) error { synced <- n; return nil }
	first := queuePoint(t, s, "a", 1, 1)
	nextSync(t, synced, 1)
	require.NoError(t, awaitWrite(t, first))
	select {
	case <-blocked:
	case <-time.After(4 * time.Second):
		t.Fatal("no flush reached")
	}
	var receipts []<-chan error
	for i := 2; i <= groups+1; i++ {
		if i == 3 && direct != nil {
			rows := []Record{*direct}
			batch, err := enqueueTest(s, rows)
			require.NoError(t, err)
			receipts = append(receipts, batch.done)
		} else {
			receipts = append(receipts, queuePoint(t, s, strconv.Itoa(i), int64(i), 2))
		}
		nextSync(t, synced, uint64(i))
	}
	// beforeSync marks entry. Wait for actual durable completions too.
	require.Eventually(t, func() bool {
		var synced dto.Metric
		return s.metrics.syncObservations.Write(&synced) == nil && synced.GetHistogram().GetSampleSum() == float64(groups+1)
	}, 2*time.Second, time.Millisecond)
	require.Equal(t, uint64(1), s.Snapshot().lsn)
	require.Equal(t, float64(groups), testutil.ToFloat64(s.metrics.syncedPending))
	if direct != nil {
		got, err := s.Snapshot().Range(t.Context(), direct.Series, 0, 10)
		require.NoError(t, err)
		require.Empty(t, got)
		require.Zero(t, s.storage.sealedLSN())
	}
	extra := queuePoint(t, s, "extra", 42, 2)
	receipts = append(receipts, extra)
	noReceipt(t, receipts...)
	select {
	case n := <-synced:
		t.Fatalf("WAL admitted LSN %d beyond the %d-position limit", n, groups)
	case <-time.After(10 * time.Millisecond):
	}
	balance := s.budget.snapshot()
	require.Positive(t, balance[activeStage].used())
	require.Zero(t, balance[frozenStage].used())
	require.Positive(t, balance[inflightStage].used())
	require.Positive(t, balance[queueStage].used())
	release()
	for _, done := range receipts {
		require.NoError(t, awaitWrite(t, done))
	}
	require.NoError(t, s.Drain(t.Context()))
	require.Equal(t, uint64(groups+2), s.Snapshot().lsn)
	require.NoError(t, s.Close())
	if direct != nil {
		next, err := Open(dir, o)
		require.NoError(t, err)
		defer next.Close()
		for i, name := range []string{"a", "2", direct.Series, "4", "5", "extra"} {
			got, err := next.Snapshot().Range(t.Context(), name, 0, 42)
			require.NoError(t, err)
			require.Len(t, got, 1)
			require.Equal(t, uint64(i+1), got[0].SeriesID)
			if i == 2 {
				require.True(t, recordsEqual(*direct, got[0]))
			}
		}
	}
}

type shortWAL struct{ bytes.Buffer }

func (w *shortWAL) Write(b []byte) (int, error) { return w.Buffer.Write(b[:len(b)-1]) }

func TestWALSizeAndShortWrite(t *testing.T) {
	rows := []Record{testPoint("a", 1, 0), testPoint("b", 2, 1), testPoint("a", 3, 2)}
	rows[0].SeriesID, rows[1].SeriesID, rows[2].SeriesID = 1, 2, 1
	var two walPlan
	require.NoError(t, two.add(1, rows[:2]))
	for _, delta := range []int{-1, 0, 1} {
		plan, err := fitWAL(1, rows, walPlan{}, two.bytes+delta)
		require.NoError(t, err)
		n := 2
		if delta < 0 {
			n = 1
		}
		require.Equal(t, n, plan.end())
		var dst bytes.Buffer
		buf := newWALBuffer(17, 0, 0, nil)
		require.NoError(t, buf.encode(&dst, plan, 1, 0, 123, 1, 1, rows[:n]))
		require.NoError(t, buf.flush())
		require.Equal(t, plan.bytes, dst.Len())
		require.ErrorIs(t, buf.encode(&shortWAL{}, plan, 1, 0, 123, 1, 1, rows[:n]), io.ErrShortWrite)
	}
}

func TestWALFitExactPrefix(t *testing.T) {
	for seed := range uint64(4) {
		rows := generatedColumnInputs(t, seed)
		for i := range rows {
			rows[i].Series = strconv.Itoa(i)
		}
		// Measure every valid prefix independently. Exercise both sides of
		// each cut, including a streamed first row, sparse fields, partial
		// pages, scans and a candidate with a previously measured prefix.
		prefix := make([]walPlan, len(rows)+1)
		for i := range rows {
			require.NoError(t, prefix[i+1].add(1, rows[:i+1]))
		}
		for n := 1; n <= len(rows); n++ {
			for _, delta := range []int{-1, 0, 1} {
				want := n
				if delta < 0 && n > 1 {
					want--
				}
				for _, start := range []int{0, want / 2, want - 1} {
					got, err := fitWAL(1, rows, prefix[start], prefix[n].bytes+delta)
					require.NoError(t, err)
					require.Equal(t, prefix[want], got)
				}
			}
		}
	}
}

func TestWALFitRejectsInvalidPlan(t *testing.T) {
	row := testPoint("track", 1, 0)
	row.SeriesID = 1
	rows := []Record{row}
	_, err := fitWAL(^uint64(0), rows, walPlan{}, 1024)
	require.Error(t, err)
	_, err = fitWAL(1, nil, walPlan{}, 1024)
	require.Error(t, err)

	// A plan measured for a known series cannot silently omit a new
	// definition if its assigned first LSN has changed.
	plan, err := fitWAL(2, rows, walPlan{}, 1024)
	require.NoError(t, err)
	buf := newWALBuffer(1024, 0, 0, nil)
	require.Error(t, buf.encode(nil, plan, 1, 0, 123, 1, 1, rows))
}

func BenchmarkWALFitPoint(b *testing.B) {
	rows := make([]Record, 18000)
	for i := range rows {
		r := testPoint("a", int64(i), 1)
		r.SeriesID, r.CRS = 1, "EPSG:4326"
		r.native.attrs = []nativeAttr{{name: "value", bits: uint64(i)}}
		r.native.finishSizes()
		rows[i] = r
	}
	require.NoError(b, packPointRows(rows, testOptions("wal"), nil))
	for _, start := range []int{0, 16000} {
		b.Run(strconv.Itoa(start), func(b *testing.B) {
			var previous walPlan
			if start > 0 {
				require.NoError(b, previous.add(2, rows[:start]))
			}
			for b.Loop() {
				plan, err := fitWAL(2, rows, previous, 1<<20)
				if err != nil || plan.rows < start || plan.rows >= len(rows) {
					b.Fatalf("unexpected plan %+v: %v", plan, err)
				}
			}
		})
	}
}

func TestWALNoAcknowledgementOnCanceledContext(t *testing.T) {
	s, err := Open(t.TempDir(), testOptions("wal"))
	require.NoError(t, err)
	defer s.Close()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, s.Write(ctx, []Record{testPoint("a", 1, 3)}), context.Canceled)
	require.Zero(t, s.Snapshot().lsn)
}

func TestWALInflightSpaceYieldsOnce(t *testing.T) {
	scan := func(name string, members int) []Record {
		m := &memberColumns{x: make([]float64, members), y: make([]float64, members)}
		m.finish()
		o := &nativeObservation{scan: true, columns: m}
		o.finishSizes()
		return []Record{{Series: name, Time: 1, native: o}}
	}
	o := testOptions("wal")
	o.WALWriters, o.WALSyncBatches, o.GroupWait = 2, 1, 0
	first := scan("first", 1<<16)
	require.NoError(t, (&Store{opts: o}).prepareInput(first, nil))
	used := first[0].page.bytes + inputBlockBytes(&first[0], 1) + headBaseBytes + headRowBytes + groupDescriptorBytes + walItemBytes + walFreshBytes
	o.WALInflightBytes = used + (128 << 10)
	s, err := Open(t.TempDir(), o)
	require.NoError(t, err)
	defer s.Close()
	synced := make(chan uint64, 16)
	gate := make(chan struct{})
	release := sync.OnceFunc(func() { close(gate) })
	defer release()
	s.pipeline.beforeSync = func(n uint64) error {
		synced <- n
		if n == 1 {
			<-gate
		}
		return nil
	}
	enqueue := func(rows []Record) <-chan error {
		b, err := enqueueTest(s, rows)
		require.NoError(t, err)
		return b.done
	}
	a := enqueue(first)
	nextSync(t, synced, 1)
	require.Equal(t, 128<<10, s.budget.snapshot()[inflightStage].left())
	large := enqueue(scan("large", 1<<16))
	conflict := enqueue(scan("large", 16))
	small := enqueue(scan("small", 2048))
	nextSync(t, synced, 2)
	tail := queuePoint(t, s, "tail", 1, 1)
	noReceipt(t, a, large, conflict, small, tail)
	require.Zero(t, s.Snapshot().lsn)
	release()
	for _, done := range []<-chan error{a, large, small, tail} {
		require.NoError(t, awaitWrite(t, done))
	}
	require.ErrorIs(t, awaitWrite(t, conflict), ErrConflict)
	require.Equal(t, uint64(4), s.Snapshot().lsn)
	s.indexMu.RLock()
	defer s.indexMu.RUnlock()
	require.Equal(t, uint64(2), s.summaries["small"].id)
	require.Equal(t, uint64(3), s.summaries["large"].id)
	require.Equal(t, uint64(4), s.summaries["tail"].id)
}

// A subsequent group can be encoded with the same block before the
// first Sync returns. Its publication needs a separate successful Sync.
func TestWALReadyFrameNeedsOwnSync(t *testing.T) {
	for _, failNext := range []bool{false, true} {
		t.Run(fmt.Sprint("fail_next_", failNext), func(t *testing.T) {
			o := testOptions("wal")
			o.WALBuffers, o.WALWriters = 1, 1
			o.WALInflightGroups, o.WALSyncBatches = 2, 2
			o.GroupWait = 0
			o.Registerer = prometheus.NewRegistry()
			s, err := Open(t.TempDir(), o)
			require.NoError(t, err)
			defer s.Close()
			entered := make(chan uint64, 2)
			one, two := make(chan struct{}), make(chan struct{})
			releaseOne := sync.OnceFunc(func() { close(one) })
			releaseTwo := sync.OnceFunc(func() { close(two) })
			defer releaseOne()
			defer releaseTwo()
			failed := errors.New("second sync failed")
			s.pipeline.beforeSync = func(first uint64) error {
				entered <- first
				if first == 1 {
					<-one
					return nil
				}
				<-two
				if failNext {
					return failed
				}
				return nil
			}
			a := queuePoint(t, s, "one", 1, 1)
			nextSync(t, entered, 1)
			b := queuePoint(t, s, "two", 2, 2)
			require.Eventually(t, func() bool {
				return len(s.pipeline.writers[0].ready) == 1
			}, 3*time.Second, time.Millisecond)
			noReceipt(t, a, b)
			require.Zero(t, s.Snapshot().lsn)
			releaseOne()
			nextSync(t, entered, 2)
			require.NoError(t, awaitWrite(t, a))
			noReceipt(t, b)
			old := s.Snapshot()
			require.EqualValues(t, 1, old.lsn)
			records, err := old.Range(t.Context(), "one", 1, 1)
			require.NoError(t, err)
			require.Len(t, records, 1)
			require.True(t, recordsEqual(testPoint("one", 1, 1), records[0]))
			releaseTwo()
			if failNext {
				require.ErrorIs(t, awaitWrite(t, b), failed)
				require.EqualValues(t, 1, s.Snapshot().lsn)
				require.ErrorIs(t, s.Close(), failed)
				return
			}
			require.NoError(t, awaitWrite(t, b))
			require.EqualValues(t, 2, s.Snapshot().lsn)
			records, err = old.Range(t.Context(), "two", 2, 2)
			require.NoError(t, err)
			require.Empty(t, records)
			require.NoError(t, s.Close())
		})
	}
}
