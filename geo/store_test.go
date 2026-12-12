// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"sync"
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
	opts := DefaultStoreOptions()
	opts.WALWriters = 1 // This fixture intercepts the serial append.
	s, err := Open(t.TempDir(), opts)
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

func TestHTTPRequestsShareDurableGroup(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprintf("sync_failure=%t", fail), func(t *testing.T) {
			cfg, _ := receiverFixture()
			a, b := vehicleSeries(1, 10), vehicleSeries(2, 20)
			first, err := observationRecord(vehicleLabels, cfg.Metrics["vehicle_position"], a.Observations[0])
			require.NoError(t, err)
			second, err := observationRecord(vehicleLabels, cfg.Metrics["vehicle_position"], b.Observations[0])
			require.NoError(t, err)

			opts := DefaultStoreOptions()
			opts.WALWriters = 1 // Exercise the serial append interceptor.
			// The target fits exactly two observations but only one full label definition.
			// A long wait prevents the first request from opening a WAL group alone.
			opts.GroupBytes = walRecordSize(first, true) + walRecordSize(second, false)
			opts.GroupWait = 5 * time.Second
			s, err := Open(t.TempDir(), opts)
			require.NoError(t, err)
			h, err := NewReceiver(s, cfg)
			require.NoError(t, err)
			entered, release := make(chan int, 2), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			disk := s.log
			syncErr := errors.New("injected WAL sync failure")
			s.log = interceptAppend{disk, func(lsn uint64, rows []Record) error {
				entered <- len(rows)
				<-release
				if fail {
					return syncErr
				}
				return disk.appendGroup(lsn, rows)
			}}
			t.Cleanup(func() {
				unblock()
				if fail {
					require.ErrorIs(t, s.Close(), syncErr)
				} else {
					require.NoError(t, s.Close())
				}
			})

			done := make(chan *httptest.ResponseRecorder, 2)
			for _, series := range []*writepb.Series{a, b} {
				req := receiverPost(t, &writepb.Request{Series: []*writepb.Series{series}})
				go func() {
					w := httptest.NewRecorder()
					h.ServeHTTP(w, req)
					done <- w
				}()
			}
			select {
			case count := <-entered:
				require.Equal(t, 2, count)
			case <-time.After(2 * time.Second):
				t.Fatal("ready HTTP requests did not fill the compact WAL group")
			}
			require.Empty(t, namesIn(t, s.Snapshot()))
			select {
			case <-done:
				t.Fatal("received HTTP response before shared WAL synchronization")
			default:
			}
			unblock()
			for range 2 {
				w := <-done
				if fail {
					require.Equal(t, http.StatusInternalServerError, w.Code)
					require.Empty(t, w.Header().Get(AcknowledgedHeader))
				} else {
					require.Equal(t, http.StatusNoContent, w.Code)
					require.Equal(t, "1", w.Header().Get(AcknowledgedHeader))
				}
			}
			if fail {
				require.Empty(t, namesIn(t, s.Snapshot()))
				return
			}
			got, err := s.Snapshot().Range(t.Context(), vehicleLabels, 1, 2)
			require.NoError(t, err)
			require.Len(t, got, 2)
			require.Equal(t, got[0].SeriesID, got[1].SeriesID)
			for i, r := range []Record{first, second} {
				require.Equal(t, r.Body, got[i].Body)
			}
		})
	}
}

func TestStoreSyncErrorStopsPublication(t *testing.T) {
	opts := DefaultStoreOptions()
	opts.WALWriters = 1 // This fixture intercepts the serial append.
	s, err := Open(t.TempDir(), opts)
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
	// The third series advances observation time and closes the first window.
	var future writepb.Observation
	require.NoError(t, proto.Unmarshal(rows[2].Body, &future))
	rows[2].Time += int64(2 * time.Hour / time.Millisecond)
	future.TimestampMs = proto.Int64(rows[2].Time)
	var err error
	rows[2].Body, err = proto.MarshalOptions{Deterministic: true}.Marshal(&future)
	require.NoError(t, err)
	s, err := Open(t.TempDir(), opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	require.NoError(t, s.Write(t.Context(), rows[:1]))
	view := s.Snapshot()
	require.NoError(t, s.Write(t.Context(), rows[1:]))
	require.Eventually(t, func() bool {
		s.indexMu.RLock()
		defer s.indexMu.RUnlock()
		return s.summaries[rows[0].Series].head == nil && s.summaries[rows[1].Series].head == nil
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
	_, _, err := s.enqueue([]Record{makeRecord(100)})
	require.NoError(t, err)
	_, _, err = s.enqueue([]Record{makeRecord(800)})
	require.NoError(t, err)
	_, _, err = s.enqueue([]Record{makeRecord(200)})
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
