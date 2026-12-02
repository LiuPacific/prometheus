// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type pausedHistoryRead struct {
	logBackend
	series          string
	at              int64
	entered, resume chan struct{}
	once            sync.Once
}

func (p *pausedHistoryRead) sealedRange(ctx context.Context, series string, lo, hi int64, through uint64) ([]uint64, error) {
	if series == p.series && lo == p.at && hi == p.at {
		p.once.Do(func() { close(p.entered) })
		<-p.resume
	}
	return p.logBackend.sealedRange(ctx, series, lo, hi, through)
}

func TestColdLookupAllowsConcurrentOrderedWrites(t *testing.T) {
	for _, mode := range []string{"wal", "memory"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			opts := DefaultStoreOptions()
			opts.Durability = mode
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
			gate := &pausedHistoryRead{logBackend: s.log, series: a, at: 20, entered: make(chan struct{}), resume: make(chan struct{})}
			s.log = gate
			release := sync.OnceFunc(func() { close(gate.resume) })
			defer release()
			async := func(r Record) <-chan error {
				done := make(chan error, 1)
				go func() { done <- s.Write(t.Context(), []Record{r}) }()
				return done
			}
			first := async(mk(a, 20, 4))
			select {
			case <-gate.entered:
			case <-time.After(3 * time.Second):
				t.Fatal("disk lookup did not start")
			}
			same := async(mk(a, 20, 4))
			conflict := async(mk(a, 20, 9))
			for _, other := range []Record{mk(b, 11, 3), mk(a, 41, 5)} {
				select {
				case err := <-async(other):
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
			release()
			require.NoError(t, <-first)
			require.NoError(t, <-same)
			require.ErrorIs(t, <-conflict, ErrConflict)
			got, err := s.Snapshot().Range(t.Context(), a, 20, 20)
			require.NoError(t, err)
			require.Len(t, got, 1)
			require.Equal(t, mk(a, 20, 4).Body, got[0].Body)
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
	for _, fault := range []bool{false, true} {
		t.Run(fmt.Sprintf("io_failure=%t", fault), func(t *testing.T) {
			dir := t.TempDir()
			opts := DefaultStoreOptions()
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
			gate := &pausedHistoryRead{logBackend: s.log, series: vehicleLabels, at: 10, entered: make(chan struct{}), resume: make(chan struct{})}
			failure := errors.New("historical disk read failed")
			if fault {
				gate.logBackend = historyIOError{s.log, failure}
			}
			s.log = gate
			release := sync.OnceFunc(func() { close(gate.resume) })
			defer func() { release(); _ = s.Close() }()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			row := record(10)
			go func() { done <- s.Write(ctx, []Record{row}) }()
			select {
			case <-gate.entered:
			case <-time.After(3 * time.Second):
				t.Fatal("lookup did not enter")
			}
			if !fault {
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
			release()
			if fault {
				require.ErrorIs(t, <-done, failure)
				require.ErrorIs(t, <-closed, failure)
			} else {
				require.NoError(t, <-closed)
			}
			reopened, err := Open(dir, opts)
			require.NoError(t, err)
			defer func() { require.NoError(t, reopened.Close()) }()
			rows, err := reopened.Snapshot().Range(t.Context(), vehicleLabels, 10, 10)
			require.NoError(t, err)
			if fault {
				require.Empty(t, rows)
			} else {
				require.Len(t, rows, 1)
			}
		})
	}
}
