// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

type coldBodyGate struct {
	logBackend
	entered, resume chan struct{}
	once            sync.Once
}

func (g *coldBodyGate) equalColdRecord(n uint64, r Record, scratch *historyScratch) (bool, error) {
	g.once.Do(func() { close(g.entered); <-g.resume })
	return g.logBackend.equalColdRecord(n, r, scratch)
}

func TestHistoryWaiterAfterDirectPublication(t *testing.T) {
	rows := memoryStoreTestRows(t, true, 5)
	late, changed := rows[1], rows[0]
	changed.Time = late.Time
	failure := errors.New("cold comparison failed")
	for _, tc := range []struct {
		name         string
		retry        Record
		inject, want error
	}{
		{"duplicate", late, nil, nil},
		{"conflict", changed, nil, ErrConflict},
		{"read_failure", late, failure, failure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := DefaultStoreOptions()
			// Fit the scan itself but not its Head metadata. Each request forms its own group.
			opts.ActiveHeadBytes, opts.WALBufferBytes = max(late.size(), opts.quotaMinimums()[activeStage]), 1
			s, err := Open(t.TempDir(), opts)
			require.NoError(t, err)
			probe := &writeHistoryProbes{logBackend: s.log}
			s.log = probe
			gate := pauseHistoryRead(s, late.Series, late.Time)
			gate.comparisonErr = tc.inject
			t.Cleanup(func() { gate.release(); _ = s.Close() })
			require.NoError(t, s.Write(t.Context(), rows[2:3]))
			first, err := enqueueTest(s, []Record{late})
			require.NoError(t, err)
			gate.wait(t)
			retry, err := enqueueTest(s, []Record{tc.retry})
			require.NoError(t, err)
			// A later write in the same FIFO completes only after the retry joined the lookup.
			barrier, err := enqueueTest(s, rows[3:4])
			require.NoError(t, err)
			waitDiskWork(t, barrier.done)
			next := s.Snapshot().lsn + 1
			gate.release()
			waitDiskWork(t, first.done)
			require.ErrorIs(t, <-retry.done, tc.want)
			require.Equal(t, 1, probe.ranges)
			require.Equal(t, next, gate.comparedLSN.Load())
			require.Equal(t, next, s.Snapshot().lsn)
			require.ErrorIs(t, s.Write(t.Context(), rows[4:]), tc.inject)
			require.ErrorIs(t, s.Close(), tc.inject)
		})
	}
}

func TestColdLargeScanChecksEachWaitingBody(t *testing.T) {
	opts := DefaultStoreOptions()
	opts.Durability = "memory"
	opts.ActiveHeadBytes = 128 << 10
	opts.Registerer = prometheus.NewRegistry()
	dir := t.TempDir()
	s, err := Open(dir, opts)
	require.NoError(t, err)
	points := make([]nativePoint, scanPageMembers+3)
	points[0].attrs = []nativeAttr{{name: "note", isText: true, text: strings.Repeat("s", 64<<10)}}
	points[1].attrs = []nativeAttr{{name: "n", bits: 0x7ff8000000001234}}
	for i := range points {
		points[i].x = float64(i)
	}
	row := Record{Series: "scan", Time: -2, CRS: "A", native: &nativeObservation{scan: true, columns: testColumns(points...)}}
	row.native.finishSizes()
	require.NoError(t, s.Write(t.Context(), []Record{row}))
	require.NoError(t, s.Close())
	s, err = Open(dir, opts)
	require.NoError(t, err)
	gate := &coldBodyGate{logBackend: s.log, entered: make(chan struct{}), resume: make(chan struct{})}
	s.log = gate
	release := sync.OnceFunc(func() { close(gate.resume) })
	defer func() { release(); require.NoError(t, s.Close()) }()
	async := func(r Record) <-chan error {
		out := make(chan error, 1)
		go func() { out <- s.Write(t.Context(), []Record{r}) }()
		return out
	}
	first := async(row)
	select {
	case <-gate.entered:
	case <-time.After(4 * time.Second):
		t.Fatal("cold scan comparison was not scheduled")
	}
	require.EqualValues(t, historyScratchBytes, testutil.ToFloat64(s.metrics.historyScratch))
	changed := row
	points[len(points)-1].y++
	changed.native = &nativeObservation{scan: true, columns: testColumns(points...)}
	different := row
	points[1].attrs[0].bits++
	points[len(points)-1].y--
	different.native = &nativeObservation{scan: true, columns: testColumns(points...)}
	raw, conflict, unknown := async(row), async(changed), async(different)
	other := testPoint("unrelated", 1, 3)
	select {
	case err := <-async(other):
		require.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("ordered write blocked on a cold scan")
	}
	release()
	require.NoError(t, <-first)
	require.NoError(t, <-raw)
	require.ErrorIs(t, <-conflict, ErrConflict)
	require.ErrorIs(t, <-unknown, ErrConflict)
	require.Zero(t, testutil.ToFloat64(s.metrics.historyScratch))
	require.Zero(t, testutil.ToFloat64(s.metrics.historySpill))
	require.LessOrEqual(t, s.budget.snapshot()[activeStage].high, opts.ActiveHeadBytes)
	files, err := filepath.Glob(filepath.Join(dir, "blocks", ".build-*", "row-*"))
	require.NoError(t, err)
	require.Empty(t, files)
}
