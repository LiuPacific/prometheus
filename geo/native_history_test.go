// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo/geotest"
)

type pausedHistoryRead struct {
	logBackend
	series          string
	at              int64
	entered, resume chan struct{}
	once, unpause   sync.Once
	comparedLSN     atomic.Uint64
	comparisonErr   error
}

func pauseHistoryRead(s *Store, series string, at int64) *pausedHistoryRead {
	p := &pausedHistoryRead{logBackend: s.log, series: series, at: at, entered: make(chan struct{}), resume: make(chan struct{})}
	s.log = p
	return p
}

func (p *pausedHistoryRead) wait(t *testing.T) {
	t.Helper()
	select {
	case <-p.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("historical lookup did not start")
	}
}

func (p *pausedHistoryRead) release() {
	p.unpause.Do(func() { close(p.resume) })
}

func (p *pausedHistoryRead) equalColdRecord(n uint64, r Record, scratch *historyScratch) (bool, error) {
	p.comparedLSN.Store(n)
	if p.comparisonErr != nil {
		return false, p.comparisonErr
	}
	return p.logBackend.equalColdRecord(n, r, scratch)
}

func (p *pausedHistoryRead) sealedRange(ctx context.Context, series string, lo, hi int64, through uint64) ([]uint64, error) {
	if series == p.series && lo == p.at && hi == p.at {
		p.once.Do(func() { close(p.entered) })
		<-p.resume
	}
	return p.logBackend.sealedRange(ctx, series, lo, hi, through)
}

func TestColdLookupAllowsConcurrentOrderedWrites(t *testing.T) {
	for _, tc := range []struct {
		name, mode string
		writers    int
		crossGroup bool
	}{
		{"wal", "wal", 2, false},
		{"memory", "memory", 2, false},
		{"wal/cross_group", "wal", 2, true},
		{"serial/cross_group", "wal", 1, true},
		{"memory/cross_group", "memory", 2, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			opts := DefaultStoreOptions()
			opts.Durability = tc.mode
			if tc.mode == "wal" {
				opts.WALWriters = tc.writers
			}
			if tc.crossGroup && tc.mode == "memory" {
				opts.InputFragmentBytes = 1
			}
			if tc.crossGroup && tc.mode == "wal" {
				opts.WALBufferBytes = 1
			}
			cfg, _ := receiverFixture()
			mk := func(name string, at int64, x float64) Record {
				r, err := observationRecord(name, cfg.Metrics["vehicle_position"], vehicleSeries(at, x).Observations[0])
				require.NoError(t, err)
				return r
			}
			a := vehicleLabels
			b := `{"__name__":"vehicle_position","vehicle":"B"}`
			s, err := Open(dir, opts)
			require.NoError(t, err)
			require.NoError(t, s.Write(t.Context(), []Record{mk(a, 10, 1), mk(a, 40, 2), mk(b, 10, 3)}))
			require.NoError(t, s.Close())
			s, err = Open(dir, opts)
			require.NoError(t, err)
			defer func() { require.NoError(t, s.Close()) }()
			gate := pauseHistoryRead(s, a, 20)
			defer gate.release()
			// Enqueue synchronously. The ordered writes behind these items in
			// the same FIFO prove both retries reached the pending lookup.
			enqueue := func(r Record) <-chan error {
				batch, err := enqueueTest(s, []Record{r})
				require.NoError(t, err)
				return batch.done
			}
			first := enqueue(mk(a, 20, 4))
			gate.wait(t)
			same := enqueue(mk(a, 20, 4))
			conflict := enqueue(mk(a, 20, 9))
			for _, other := range []Record{mk(b, 11, 3), mk(a, 41, 5)} {
				select {
				case err := <-enqueue(other):
					require.NoError(t, err)
				case <-time.After(3 * time.Second):
					t.Fatal("ordered write waited for a different key")
				}
			}
			for _, waiter := range []<-chan error{first, same, conflict} {
				select {
				case <-waiter:
					t.Fatal("a pending key returned before its disk lookup")
				default:
				}
			}
			before := s.Snapshot()
			gate.release()
			require.NoError(t, <-first)
			require.NoError(t, <-same)
			require.ErrorIs(t, <-conflict, ErrConflict)
			require.Zero(t, gate.comparedLSN.Load())
			require.Equal(t, before.lsn+1, s.Snapshot().lsn)
			old, err := before.Range(t.Context(), a, 20, 20)
			require.NoError(t, err)
			require.Empty(t, old)
			got, err := s.Snapshot().Range(t.Context(), a, 20, 20)
			require.NoError(t, err)
			require.Len(t, got, 1)
			require.True(t, recordsEqual(mk(a, 20, 4), got[0]))
			require.NoError(t, s.Write(t.Context(), []Record{mk(b, 12, 6)}))
		})
	}
}

func TestConcurrentScanBackfillAcrossGroups(t *testing.T) {
	for _, mode := range []string{"wal", "dual", "memory"} {
		t.Run(mode, func(t *testing.T) {
			opts := DefaultStoreOptions()
			const quantum = 256 << 10
			if mode != "memory" {
				opts.WALBufferBytes = quantum
			} else {
				opts.InputFragmentBytes = quantum
			}
			if mode == "dual" {
				opts.WALWriters = 2
			} else {
				opts.Durability = mode
			}
			opts.FlushInterval = time.Hour
			reg := prometheus.NewRegistry()
			opts.Registerer = reg
			dir := t.TempDir()
			s, err := Open(dir, opts)
			require.NoError(t, err)
			defer func() { require.NoError(t, s.Close()) }()
			cfg, input := receiverFixture()
			h, err := NewReceiver(s, cfg)
			require.NoError(t, err)
			series := input.Series[0]
			late := series.Observations[0]
			series.Observations = series.Observations[1:]
			postStoreObservations(t, h, series, http.StatusNoContent)
			key := namesIn(t, s.Snapshot())[0]
			gate := pauseHistoryRead(s, key, late.GetTimestampMs())
			defer gate.release()

			series.Observations = []*geotest.Observation{late}
			scan := late.GetMultipoint()
			for j := range 10000 {
				scan.Points = append(scan.Points, &geotest.Point{X: proto.Float64(5), Y: proto.Float64(float64(j))})
			}
			want, err := observationRecord(key, cfg.Metrics["fire_hotspots"], late)
			require.NoError(t, err)
			size := walRecordSize(want, false)
			require.LessOrEqual(t, size, quantum)
			require.Greater(t, 2*size, quantum)
			post := func() <-chan *httptest.ResponseRecorder {
				req := receiverPost(t, input)
				done := make(chan *httptest.ResponseRecorder, 1)
				go func() {
					w := httptest.NewRecorder()
					h.ServeHTTP(w, req)
					done <- w
				}()
				return done
			}
			first := post()
			gate.wait(t)
			s.mu.Lock()
			charge := s.budget.snapshot()[queueStage].held
			s.mu.Unlock()
			require.Positive(t, charge)
			waiters := []<-chan *httptest.ResponseRecorder{first, post(), post(), post()}
			// The writer has taken all four large requests, but none can
			// complete until the shared lookup reports the missing key.
			require.Eventually(t, func() bool {
				s.mu.Lock()
				defer s.mu.Unlock()
				return s.budget.snapshot()[queueStage].held == len(waiters)*charge && len(s.queues[1]) == 0
			}, 5*time.Second, time.Millisecond)
			before := s.Snapshot()
			gate.release()
			for _, done := range waiters {
				w := <-done
				require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())
				require.Equal(t, "1", w.Header().Get(AcknowledgedHeader))
			}
			require.Zero(t, gate.comparedLSN.Load())
			view := s.Snapshot()
			require.Equal(t, before.lsn+1, view.lsn)
			got, err := view.Range(t.Context(), key, 0, 0)
			require.NoError(t, err)
			require.Len(t, got, 1)
			require.True(t, recordsEqual(want, got[0]))
			require.Equal(t, want.CRS, got[0].CRS)
			postStoreObservations(t, h, vehicleSeries(42, 7), http.StatusNoContent)
			// The oversized scan freezes its Head chunk. Retry once the
			// writer has installed its in-memory part, then again on disk.
			require.Eventually(t, func() bool {
				s.indexMu.RLock()
				defer s.indexMu.RUnlock()
				for _, part := range s.parts {
					if _, ok := part.part.findLSN(view.lsn); ok {
						return true
					}
				}
				return false
			}, 5*time.Second, time.Millisecond)
			conflict := geotest.CloneSeries(series)
			conflict.Observations[0].GetMultipoint().Points[1].X = proto.Float64(9)
			postStoreObservations(t, h, series, http.StatusNoContent)
			postStoreObservations(t, h, conflict, http.StatusBadRequest)
			require.Zero(t, gate.comparedLSN.Load())
			require.Zero(t, geoMetric(t, reg, "write_rejected_requests_total", "reason", "storage").GetCounter().GetValue())
			require.NoError(t, s.Close())
			opts.Registerer = nil
			reopened, err := Open(dir, opts)
			require.NoError(t, err)
			defer func() { require.NoError(t, reopened.Close()) }()
			schema := cfg.Metrics["fire_hotspots"]
			schema.DefaultCRS = "changed"
			cfg.Metrics["fire_hotspots"] = schema
			h, err = NewReceiver(reopened, cfg)
			require.NoError(t, err)
			postStoreObservations(t, h, series, http.StatusNoContent)
			postStoreObservations(t, h, conflict, http.StatusBadRequest)
			recovered, err := reopened.Snapshot().Range(t.Context(), key, 0, 0)
			require.NoError(t, err)
			checkRecords(t, got, recovered)
		})
	}
}

type historyIOError struct {
	logBackend
	err error
}

func (p historyIOError) sealedRange(context.Context, string, int64, int64, uint64) ([]uint64, error) {
	return nil, p.err
}

func TestHistoryCloseAndFailureDrain(t *testing.T) {
	for _, scenario := range []string{"canceled", "lookup_failure", "sync_failure"} {
		t.Run(scenario, func(t *testing.T) {
			dir := t.TempDir()
			opts := DefaultStoreOptions()
			opts.WALBufferBytes = 1
			cfg, _ := receiverFixture()
			record := func(at int64) Record {
				r, err := observationRecord(vehicleLabels, cfg.Metrics["vehicle_position"], vehicleSeries(at, 4).Observations[0])
				require.NoError(t, err)
				return r
			}
			s, err := Open(dir, opts)
			require.NoError(t, err)
			require.NoError(t, s.Write(t.Context(), []Record{record(20)}))
			require.NoError(t, s.Close())
			s, err = Open(dir, opts)
			require.NoError(t, err)
			gate := pauseHistoryRead(s, vehicleLabels, 10)
			defer func() { gate.release(); _ = s.Close() }()
			var failure error
			switch scenario {
			case "lookup_failure":
				failure = errors.New("historical disk read failed")
				gate.logBackend = historyIOError{gate.logBackend, failure}
			case "sync_failure":
				failure = errors.New("backfill WAL sync failed")
				s.pipeline.beforeSync = func(n uint64) error {
					if n == 3 {
						return failure
					}
					return nil
				}
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			row := record(10)
			go func() { done <- s.Write(ctx, []Record{row}) }()
			gate.wait(t)
			retry, err := enqueueTest(s, []Record{row})
			require.NoError(t, err)
			// LSN 2 must commit while the original write and retry wait.
			barrier, err := enqueueTest(s, []Record{record(30)})
			require.NoError(t, err)
			waitDiskWork(t, barrier.done)
			if failure == nil {
				cancel()
				require.ErrorIs(t, <-done, context.Canceled)
			}
			closed := make(chan error, 1)
			go func() { closed <- s.Close() }()
			select {
			case <-closed:
				t.Fatal("close released files while a lookup was pending")
			case <-time.After(10 * time.Millisecond):
			}
			gate.release()
			require.ErrorIs(t, <-retry.done, failure)
			if failure != nil {
				require.ErrorIs(t, <-done, failure)
			}
			require.ErrorIs(t, <-closed, failure)
			require.Empty(t, s.history.keys)
			require.Zero(t, s.budget.snapshot()[queueStage].used())
			require.Zero(t, s.budget.snapshot()[inflightStage].used())
			if failure != nil {
				require.Equal(t, uint64(2), s.last)
			}
			// An unsynced tail may survive restart even without an acknowledgement.
			if scenario == "sync_failure" {
				return
			}
			reopened, err := Open(dir, opts)
			require.NoError(t, err)
			defer func() { require.NoError(t, reopened.Close()) }()
			rows, err := reopened.Snapshot().Range(t.Context(), vehicleLabels, 10, 10)
			require.NoError(t, err)
			if failure != nil {
				require.Empty(t, rows)
			} else {
				require.Len(t, rows, 1)
				require.NoError(t, reopened.Write(t.Context(), []Record{row}))
				require.Equal(t, uint64(3), reopened.Snapshot().lsn)
			}
		})
	}
}

// Hold only the original answer, after the disk snapshot has proven absence.
// A new ticket for the same key can finish while the canceled one is in I/O.
type heldHistoryAnswer struct {
	logBackend
	once    atomic.Bool
	arrived chan struct{}
	release chan struct{}
	fail    error
}

func (p *heldHistoryAnswer) sealedRange(ctx context.Context, series string, lo, hi int64, through uint64) ([]uint64, error) {
	hits, err := p.logBackend.sealedRange(ctx, series, lo, hi, through)
	if series == "late" && lo == 10 && hi == 10 && p.once.CompareAndSwap(false, true) {
		close(p.arrived)
		<-p.release
		if p.fail != nil {
			return nil, p.fail
		}
	}
	return hits, err
}

func TestCanceledHistoryRetryBeforeStaleResult(t *testing.T) {
	for _, mode := range []string{"wal", "memory"} {
		for _, failure := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/fault_%t", mode, failure), func(t *testing.T) {
				dir := t.TempDir()
				o := testOptions(mode)
				o.GroupWait = 0
				s, err := Open(dir, o)
				require.NoError(t, err)
				row := func(at int64, x float64) []Record { return []Record{testPoint("late", at, x)} }
				require.NoError(t, s.Write(t.Context(), row(50, 7)))
				require.NoError(t, s.Close())
				s, err = Open(dir, o)
				require.NoError(t, err)
				defer s.Close()
				held := &heldHistoryAnswer{logBackend: s.log, arrived: make(chan struct{}), release: make(chan struct{})}
				if failure {
					held.fail = errors.New("failed old lookup")
				}
				resume := sync.OnceFunc(func() { close(held.release) })
				defer resume()
				s.log = held
				done := make(chan error, 1)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				go func() { done <- s.Write(ctx, row(10, 1)) }()
				select {
				case <-held.arrived:
				case <-time.After(5 * time.Second):
					t.Fatal("initial lookup did not start")
				}
				cancel()
				require.ErrorIs(t, awaitWrite(t, done), context.Canceled)
				require.Equal(t, uint64(1), s.Snapshot().lsn)
				go func() { done <- s.Write(t.Context(), row(10, 9)) }()
				select {
				case err = <-done:
					require.NoError(t, err)
				case <-time.After(time.Second):
					t.Fatal("retry blocked behind canceled history read")
				}
				require.Equal(t, uint64(2), s.Snapshot().lsn)
				require.NoError(t, s.Write(t.Context(), row(10, 9)))
				require.ErrorIs(t, s.Write(t.Context(), row(10, 1)), ErrConflict)
				require.Positive(t, s.budget.snapshot()[queueStage].reserved, "retire original Q only when its read returns")
				resume()
				require.Eventually(t, func() bool { return s.budget.snapshot()[queueStage].reserved == 0 }, 5*time.Second, time.Millisecond)
				require.Equal(t, uint64(2), s.Snapshot().lsn)
				rows, err := s.Snapshot().Range(t.Context(), "late", 10, 10)
				require.NoError(t, err)
				require.Len(t, rows, 1)
				require.True(t, recordsEqual(row(10, 9)[0], rows[0]))
				if failure {
					require.ErrorIs(t, s.Write(t.Context(), row(60, 2)), held.fail)
				} else {
					require.NoError(t, s.Write(t.Context(), row(10, 9)))
					require.ErrorIs(t, s.Write(t.Context(), row(10, 1)), ErrConflict)
				}
				require.ErrorIs(t, s.Close(), held.fail)
				require.Empty(t, s.history.keys)
				require.Zero(t, s.budget.snapshot()[queueStage].used())
			})
		}
	}
}
