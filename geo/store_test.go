// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"errors"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo/writepb"
)

func BenchmarkStoreOrderedWriteAfterSeal(b *testing.B) {
	const series = 32
	dir := b.TempDir()
	opts := DefaultStoreOptions()
	opts.GroupWait = 0
	rows := make([]Record, series)
	for i := range rows {
		rows[i].Series = fmt.Sprintf(`{"__name__":"vehicle_position","vehicle":"%d"}`, i)
	}
	write := func(s *Store, ts int64) {
		obs := &writepb.Observation{TimestampMs: &ts, Geometry: &writepb.Observation_Point{
			Point: &writepb.Point{X: proto.Float64(1), Y: proto.Float64(2)},
		}}
		body, err := proto.Marshal(obs)
		require.NoError(b, err)
		for i := range rows {
			rows[i].Time, rows[i].Body = ts, body
		}
		require.NoError(b, s.Write(b.Context(), rows))
	}
	// Reopening checkpoints the pending WAL and leaves all seed records in two blocks.
	for ts := range int64(2) {
		s, err := Open(dir, opts)
		require.NoError(b, err)
		write(s, ts)
		require.NoError(b, s.Close())
	}
	s, err := Open(dir, opts)
	require.NoError(b, err)
	b.Cleanup(func() { require.NoError(b, s.Close()) })
	ts := int64(2)
	for b.Loop() {
		write(s, ts)
		ts++
	}
}

type interceptAppend struct {
	logBackend
	append func(uint64, []Record) error
}

func (l interceptAppend) appendGroup(first uint64, rows []Record) error { return l.append(first, rows) }

func namesIn(t *testing.T, view View) []string {
	t.Helper()
	names, err := view.Series(t.Context())
	require.NoError(t, err)
	return names
}

func TestStoreAdmissionAndDurability(t *testing.T) {
	r := storageRecords(t)[1]
	r.SeriesID = 1
	dir := t.TempDir()
	opts := StoreOptions{GroupBytes: 1, QueueBytes: r.size(), HeadBytes: 4 * r.size()}
	s, err := Open(dir, opts)
	require.NoError(t, err)
	entered, release := make(chan struct{}), make(chan struct{})
	log := s.log
	s.log = interceptAppend{log, func(n uint64, rows []Record) error {
		close(entered)
		<-release
		return log.appendGroup(n, rows)
	}}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- s.Write(ctx, []Record{r}) }()
	<-entered
	// No part of this scan can be read while its sync is pending.
	view := s.Snapshot()
	require.Empty(t, namesIn(t, view))
	require.ErrorIs(t, s.Write(t.Context(), []Record{r}), ErrBusy)
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	close(release)
	require.NoError(t, s.Close())
	require.Error(t, s.Write(t.Context(), []Record{r}))
	_, err = view.Series(t.Context())
	require.ErrorIs(t, err, errClosed)
	s, err = Open(dir, opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	require.NoError(t, s.Write(t.Context(), []Record{r}))
	got, err := s.Snapshot().Range(t.Context(), r.Series, math.MinInt64, math.MaxInt64)
	require.NoError(t, err)
	require.Equal(t, []Record{r}, got)
}

func TestStoreGroupCommitAndConflicts(t *testing.T) {
	s, err := Open(t.TempDir(), DefaultStoreOptions())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	log := s.log
	var synced []int
	s.log = interceptAppend{log, func(n uint64, rows []Record) error {
		synced = append(synced, len(rows))
		return log.appendGroup(n, rows)
	}}
	input := storageRecords(t)
	// One sync publishes three distinct observations and confirms the duplicate.
	require.NoError(t, s.Write(t.Context(), append(input, input[0])))
	require.Equal(t, []int{3}, synced)
	old := input[0]
	retry := old
	retry.CRS = "changed default"
	conflict := old
	conflict.Body = input[1].Body
	const clients = 16
	done := make(chan error, clients)
	for i := range clients {
		go func() {
			if i%2 == 0 {
				done <- s.Write(t.Context(), []Record{retry})
			} else {
				done <- s.Write(t.Context(), []Record{conflict})
			}
		}()
	}
	var clashes int
	for range clients {
		if err := <-done; err != nil {
			require.ErrorIs(t, err, ErrConflict)
			clashes++
		}
	}
	require.Equal(t, clients/2, clashes)
	require.Equal(t, []int{3}, synced)
	got, err := s.Snapshot().Range(t.Context(), old.Series, old.Time, old.Time)
	require.NoError(t, err)
	require.Equal(t, []Record{old}, got)
}

func TestStoreSyncErrorStopsPublication(t *testing.T) {
	s, err := Open(t.TempDir(), DefaultStoreOptions())
	require.NoError(t, err)
	failed := errors.New("WAL sync failed")
	s.log = interceptAppend{s.log, func(uint64, []Record) error { return failed }}
	rows := storageRecords(t)
	require.ErrorIs(t, s.Write(t.Context(), rows), failed)
	require.Empty(t, namesIn(t, s.Snapshot()))
	require.ErrorIs(t, s.Write(t.Context(), rows), failed)
	require.ErrorIs(t, s.Close(), failed)
}

func TestStoreSnapshotAcrossCheckpoints(t *testing.T) {
	rows := storageRecords(t)
	opts := DefaultStoreOptions()
	opts.GroupBytes = 64
	opts.HeadBytes = 2 * rows[1].size()
	s, err := Open(t.TempDir(), opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	require.NoError(t, s.Write(t.Context(), rows[:1]))
	view := s.Snapshot()
	require.NoError(t, s.Write(t.Context(), rows[1:]))
	require.Eventually(t, func() bool {
		s.indexMu.RLock()
		defer s.indexMu.RUnlock()
		return s.sealed >= 2 && s.series[rows[0].Series] == nil
	}, 5*time.Second, time.Millisecond)
	require.Equal(t, []string{rows[0].Series}, namesIn(t, view))
	for i, r := range rows {
		got, err := view.Range(t.Context(), r.Series, math.MinInt64, math.MaxInt64)
		require.NoError(t, err)
		if i == 0 {
			require.Equal(t, []Record{r}, got)
		} else {
			require.Empty(t, got)
		}
	}
	require.NoError(t, s.Write(t.Context(), rows))
	require.Len(t, namesIn(t, s.Snapshot()), 3)
}

func TestStoreAdmissionAcrossSizes(t *testing.T) {
	// During a small write, an individually large scan can use the spare
	// capacity even if it exceeds the large class's normal byte allocation.
	s := &Store{opts: StoreOptions{GroupBytes: 512, QueueBytes: 1024}, wake: make(chan struct{}, 1)}
	makeRecord := func(size int) Record { return Record{Body: make([]byte, size-64)} }
	_, err := s.enqueue([]Record{makeRecord(100)})
	require.NoError(t, err)
	_, err = s.enqueue([]Record{makeRecord(800)})
	require.NoError(t, err)
	_, err = s.enqueue([]Record{makeRecord(200)})
	require.ErrorIs(t, err, ErrBusy)
}

func TestStoreRejectsOversizedBatchBeforeCommit(t *testing.T) {
	s, err := Open(t.TempDir(), StoreOptions{GroupBytes: 128, HeadBytes: 512, QueueBytes: 512})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	r := storageRecords(t)[0]
	require.ErrorIs(t, s.Write(t.Context(), []Record{r, {Body: make([]byte, 1024)}}), ErrTooLarge)
	require.Empty(t, namesIn(t, s.Snapshot()))
}

func TestStoreCanceledSnapshot(t *testing.T) {
	s, err := Open(t.TempDir(), DefaultStoreOptions())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = s.Snapshot().Range(ctx, "absent", 0, 10)
	require.ErrorIs(t, err, context.Canceled)
	_, err = s.Snapshot().Series(ctx)
	require.ErrorIs(t, err, context.Canceled)
}
