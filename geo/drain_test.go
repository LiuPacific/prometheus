// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

func TestSharedBufferAndSnapshotAcrossDrain(t *testing.T) {
	for _, mode := range []string{"wal", "memory"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			cfg := testOptions(mode)
			cfg.ActiveMaxAge, cfg.FlushInterval = time.Hour, time.Hour
			cfg.BackgroundConcurrency, cfg.FlushConcurrency = 1, 1
			cfg.FlushBatchRows = 119
			cfg.FlushPublishBatches = 1
			reg := prometheus.NewRegistry()
			cfg.Registerer = reg
			s, err := Open(dir, cfg)
			require.NoError(t, err)
			defer s.Close()
			started, gate := make(chan struct{}), make(chan struct{})
			release := sync.OnceFunc(func() { close(gate) })
			defer release()
			block := sync.OnceFunc(func() { close(started); <-gate })
			s.storage.afterSealStep = func(step string) {
				if step == "flush-before-publish" {
					block()
				}
			}
			rows := make([]Record, 1200)
			for i := range rows {
				name := "hot"
				if i%10 == 0 {
					name = fmt.Sprint("cold", i)
				}
				rows[i] = testPoint(name, int64(len(rows)-i), float64(i))
			}
			require.NoError(t, s.Write(t.Context(), rows))
			visible := s.Snapshot()
			require.Equal(t, uint64(len(rows)), visible.lsn)
			s.indexMu.RLock()
			count, buffers, rowsInBuffer := s.activeRows, s.active.length, s.currentBuffer.rows
			s.indexMu.RUnlock()
			require.Equal(t, len(rows), count)
			require.Equal(t, count, rowsInBuffer, "one shared buffer can span locator pages and more than 64 observations of one series")
			require.Greater(t, buffers, 1)
			wait := make(chan error, 1)
			go func() { wait <- s.Drain(t.Context()) }()
			select {
			case <-started:
			case <-time.After(5 * time.Second):
				t.Fatal("drain never published")
			}
			noReceipt(t, wait)
			got, err := visible.Range(t.Context(), "hot", 0, 2000)
			require.NoError(t, err)
			require.Len(t, got, 1080)
			require.NoError(t, s.Write(t.Context(), []Record{testPoint("hot", 1300, 1)}))
			require.NoError(t, s.Write(t.Context(), []Record{rows[1]}))
			require.ErrorIs(t, s.Write(t.Context(), []Record{testPoint("hot", rows[1].Time, -10)}), ErrConflict)
			require.Equal(t, uint64(1201), s.Snapshot().lsn)
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			require.ErrorIs(t, s.Drain(ctx), context.Canceled)
			release()
			require.NoError(t, awaitWrite(t, wait))
			require.Equal(t, float64(len(rows)), geoMetric(t, reg, "freeze_observations", "reason", "drain").GetHistogram().GetSampleSum())
			require.NoError(t, s.Drain(t.Context()))
			for _, st := range []stage{queueStage, inflightStage, activeStage, frozenStage, partStage, retiredStage} {
				require.Zero(t, s.budget.snapshot()[st].used(), stageNames[st])
			}
			got, err = visible.Range(t.Context(), "hot", 0, 2000)
			require.NoError(t, err)
			require.Len(t, got, 1080)
			require.NoError(t, s.Close())
			require.ErrorIs(t, s.Drain(t.Context()), errClosed)
			next, err := Open(dir, cfg)
			require.NoError(t, err)
			defer next.Close()
			got, err = next.Snapshot().Range(t.Context(), "hot", 0, 2000)
			require.NoError(t, err)
			require.Len(t, got, 1081)
			require.True(t, recordsEqual(rows[1], got[len(got)-2]))
			require.Equal(t, int64(1300), got[len(got)-1].Time)
		})
	}
}

func TestLowRetiredLimitKeepsReadSourceUntilDurable(t *testing.T) {
	for _, mode := range []string{"wal", "memory"} {
		t.Run(mode, func(t *testing.T) {
			cfg := testOptions(mode)
			cfg.RetiredBytes = cfg.quotaMinimums()[retiredStage]
			cfg.ActiveMaxAge, cfg.FlushInterval = time.Hour, time.Hour
			s, err := Open(t.TempDir(), cfg)
			require.NoError(t, err)
			defer s.Close()
			started, gate := make(chan struct{}), make(chan struct{})
			release := sync.OnceFunc(func() { close(gate) })
			defer release()
			s.storage.afterSealStep = func(step string) {
				if step == "flush-before-publish" {
					close(started)
					<-gate
				}
			}
			// An older reader is still borrowing the guaranteed slot.
			require.True(t, s.budget.take(retiredStage, cfg.RetiredBytes))
			defer s.budget.take(retiredStage, -cfg.RetiredBytes)
			row := testPoint("a", 1, 3)
			require.NoError(t, s.Write(t.Context(), []Record{row}))
			wait := make(chan error, 1)
			go func() { wait <- s.Drain(t.Context()) }()
			select {
			case <-started:
			case <-time.After(3 * time.Second):
				t.Fatal("no durable handoff")
			}
			accounts := s.budget.snapshot()
			require.Positive(t, accounts[partStage].held)
			require.Equal(t, cfg.RetiredBytes, accounts[retiredStage].held)
			q := NewQuery(s.Snapshot(), nil, QueryLimits{MaxBytes: 1})
			_, _, _, err = s.borrowResident(1, q, nil)
			require.ErrorIs(t, err, ErrQueryLimit)
			q = NewQuery(s.Snapshot(), nil, DefaultQueryLimits())
			initial := q.memoryLeft
			r, unpin, ok, err := s.borrowResident(1, q, nil)
			require.NoError(t, err)
			require.True(t, ok)
			require.Less(t, q.memoryLeft, initial)
			require.Nil(t, r.page)
			release()
			require.NoError(t, awaitWrite(t, wait))
			require.True(t, recordsEqual(row, r))
			unpin()
			require.Equal(t, initial, q.memoryLeft)
			require.Zero(t, s.budget.snapshot()[partStage].held)
		})
	}
}

func TestOversizeObservationUsesOneDirectPublication(t *testing.T) {
	for _, mode := range []string{"wal", "memory"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			o := testOptions(mode)
			o.ActiveHeadBytes, o.ActiveBufferBytes = o.quotaMinimums()[activeStage], 1
			o.FlushBatchBytes = 1
			if mode == "wal" {
				o.WALBufferBytes = 13
			}
			s, err := Open(dir, o)
			require.NoError(t, err)
			defer s.Close()
			r := testPoint("direct", 5, 7)
			require.NoError(t, s.Write(t.Context(), []Record{r, r}))
			require.Equal(t, uint64(1), s.Snapshot().lsn)
			require.Zero(t, s.budget.snapshot()[activeStage].peak)
			require.NoError(t, s.Drain(t.Context()))
			got, err := s.Snapshot().Range(t.Context(), "direct", 0, 10)
			require.NoError(t, err)
			require.Len(t, got, 1)
			require.True(t, recordsEqual(r, got[0]))
			require.NoError(t, s.Close())
			next, err := Open(dir, o)
			require.NoError(t, err)
			defer next.Close()
			require.Equal(t, uint64(1), next.Snapshot().lsn)
		})
	}
}
