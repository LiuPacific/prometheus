// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Derive admission, WAL inspection and actual decode charges independently
// on the same mixed schemas. The reader must always fit both estimates.
func TestReplayChargeUpperBound(t *testing.T) {
	for seed := range uint64(8) {
		rows := generatedColumnInputs(t, seed)
		wal, err := encodeColumnRows(nil, rows)
		require.NoError(t, err)
		for j, r := range rows {
			r.native = r.native.expandedPoint()
			bound := replayBound([]Record{r})
			need, err := replayRowBound(wal, j)
			require.NoError(t, err)
			require.LessOrEqual(t, need, bound)
			q := &Query{memoryLeft: need, left: QueryLimits{MaxMembers: math.MaxInt, MaxBytes: math.MaxInt}}
			_, err = readColumnRange(wal, j, j+1, q, true)
			require.NoError(t, err)
			require.GreaterOrEqual(t, q.memoryLeft, 0)
		}
		_, err = replayRowBound(wal[:len(wal)/2], 0)
		require.Error(t, err)
	}
}

func TestReplayQuotaAndRetirement(t *testing.T) {
	const count = 32000
	const work = 256 << 10
	const extra = 320 + count*16 - work/2
	m := &memberColumns{x: make([]float64, count), y: make([]float64, count)}
	m.finish()
	obs := &nativeObservation{scan: true, columns: m}
	obs.finishSizes()
	row := Record{SeriesID: 1, Series: "large", Time: 18, native: obs}
	rows := []Record{row}
	require.Equal(t, extra, replayBound(rows)-work/2)
	cfg := StoreOptions{
		MemoryBytes: 128 << 20, WALSegmentBytes: 1, FlushWorkBytes: work,
		RecoveryBytes: extra - 1, ActiveMaxAge: time.Hour, FlushInterval: time.Hour,
		StageQuotas: map[string]StageQuota{"recovery": {MinBytes: 64 << 10}},
	}

	t.Run("reject_before_dispatch", func(t *testing.T) {
		s, err := Open(t.TempDir(), cfg)
		require.NoError(t, err)
		defer s.Close()
		require.ErrorIs(t, s.Write(t.Context(), rows), ErrTooLarge)
		require.Zero(t, s.Snapshot().lsn)
		require.Zero(t, s.budget.snapshot()[inflightStage].high)
		require.NoError(t, s.Write(t.Context(), []Record{testPoint("ok", 1, 1)}))
	})
	t.Run("read_only_preflight", func(t *testing.T) {
		dir := t.TempDir()
		d, err := openTestDisk(dir, "wal", func(uint64, Record) error { return nil })
		require.NoError(t, err)
		require.NoError(t, appendTestWAL(d, 1, rows))
		require.NoError(t, d.close())
		require.ErrorContains(t, rejectUnchanged(t, dir, cfg), "short by 1")
		exact := cfg
		exact.RecoveryBytes = extra
		s, err := Open(dir, exact)
		require.NoError(t, err)
		defer s.Close()
		acct := s.budget.snapshot()[recoveryStage]
		require.Equal(t, extra, acct.high)
		require.Zero(t, acct.used())
		require.EqualValues(t, 1, s.Snapshot().lsn)
	})
	t.Run("release_after_durable_coverage", func(t *testing.T) {
		exact := cfg
		exact.RecoveryBytes = extra
		dir := t.TempDir()
		s, err := Open(dir, exact)
		require.NoError(t, err)
		defer s.Close()
		peak := func() int {
			s.budget.mu.Lock()
			defer s.budget.mu.Unlock()
			return s.budget.recoveryPeak
		}
		require.NoError(t, s.Write(t.Context(), rows))
		require.Equal(t, extra, peak())
		require.NoError(t, s.Write(t.Context(), []Record{testPoint("ok", 2, 1)}))
		require.NoError(t, s.Drain(t.Context()))
		require.Zero(t, peak())
		require.NoError(t, s.Close())
		next, err := Open(dir, exact)
		require.NoError(t, err)
		defer next.Close()
		require.EqualValues(t, 2, next.Snapshot().lsn)
	})
}

func TestReplayTrackerCollisionAndCancellation(t *testing.T) {
	o := testOptions("wal")
	o.FlushWorkBytes = 256 << 10
	b := newLedger(o)
	s := &Store{opts: o, budget: b}
	claim := func(n uint32) *writeBatch {
		r := Record{native: &nativeObservation{scan: true, columns: &memberColumns{count: n}}}
		job := new(writeBatch)
		require.NoError(t, s.claimReplay([]Record{r}, job))
		return job
	}
	a := claim(60000)
	b1 := claim(50000)
	c := claim(45000)
	require.Positive(t, c.replayExtra)
	b.releaseReplay(c)
	require.Equal(t, a.replayExtra, b.recoveryPeak)
	a.replaySegment = 1
	b1.replaySegment = 65
	b.releaseReplay(b1)
	b.releaseReplay(a)
	b.retireReplay(1)
	require.GreaterOrEqual(t, b.recoveryPeak, b1.replayExtra)
	b.retireReplay(65)
	require.Zero(t, b.recoveryPeak)
	require.Zero(t, b.replay.pending)
}
