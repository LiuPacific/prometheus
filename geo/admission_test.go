// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	v2 "github.com/prometheus/prometheus/geo/writepb/v2"
)

func TestAdmissionWaitLimits(t *testing.T) {
	// Keep the number of queued goroutines bounded on large hosts.
	if runtime.GOMAXPROCS(0) > 8 {
		previous := runtime.GOMAXPROCS(4)
		t.Cleanup(func() { runtime.GOMAXPROCS(previous) })
	}
	want := 128 * runtime.GOMAXPROCS(0)
	defaults := DefaultStoreOptions()
	require.Equal(t, want, defaults.DecodeWaiters)
	require.Equal(t, 200*time.Millisecond, defaults.DecodeWait)
	for _, tc := range []struct {
		name    string
		opts    StoreOptions
		waiters int
		wait    time.Duration
	}{
		{"default", StoreOptions{}, want, 200 * time.Millisecond},
		{"override", StoreOptions{DecodeWaiters: 2, DecodeWait: 25 * time.Millisecond}, 2, 25 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				o, err := tc.opts.resolve(hostLimits{memory: 1 << 30, files: 1024})
				require.NoError(t, err)
				require.Equal(t, tc.waiters, o.DecodeWaiters)
				require.Equal(t, tc.wait, o.DecodeWait)
				s := &Store{opts: o, budget: newLedger(o), metrics: newStoreMetrics()}
				cfg := DefaultReceiverOptions()
				cfg.DecodeConcurrency = 2
				h, err := NewReceiver(s, cfg)
				require.NoError(t, err)
				for range cfg.DecodeConcurrency {
					_, held, err := h.acquire(t.Context(), 100)
					require.NoError(t, err)
					defer held.release()
				}

				// Lower the concurrency with both decoders busy. The queue still
				// admits exactly the configured number of waiting requests.
				cfg.DecodeConcurrency = 1
				require.NoError(t, h.ApplyOptions(cfg))
				start := time.Now()
				done := make(chan error, tc.waiters)
				for range tc.waiters {
					go func() {
						_, _, err := h.acquire(t.Context(), 100)
						done <- err
					}()
				}
				synctest.Wait()
				require.Equal(t, tc.waiters, h.waiters)
				_, _, err = h.acquire(t.Context(), 100)
				require.ErrorIs(t, err, ErrBusy)
				require.Zero(t, time.Since(start))
				require.EqualValues(t, 1, testutil.ToFloat64(s.metrics.decodeBlocked.WithLabelValues("waiting_limit")))
				for range tc.waiters {
					require.ErrorIs(t, <-done, ErrBusy)
				}
				require.Equal(t, tc.wait, time.Since(start))
				require.EqualValues(t, tc.waiters, testutil.ToFloat64(s.metrics.decodeBlocked.WithLabelValues("deadline")))
				require.Zero(t, h.waitingBytes)
				require.Zero(t, h.waiters)

				// A blocked transfer has its own timer with the same duration.
				require.True(t, s.budget.take(queueStage, o.WriteQueueBytes))
				rows := []Record{testPoint("station", 1, 1)}
				require.NoError(t, s.prepareInput(rows, nil))
				start = time.Now()
				_, err = s.transferFragment(t.Context(), &writeBatch{}, rows, nil)
				require.ErrorIs(t, err, ErrBusy)
				require.Equal(t, tc.wait, time.Since(start))
				require.Nil(t, s.firstWait)
			})
		})
	}
}

// A full identity dictionary must reject only new keys. Keep the exact
// receipt path, including the decoder and metadata errors, in this test.
func TestFullDictionaryKeepsKnownKeysWritable(t *testing.T) {
	for _, mode := range []string{"memory", "wal"} {
		t.Run(mode, func(t *testing.T) {
			o := testOptions(mode)
			s, err := Open(t.TempDir(), o)
			require.NoError(t, err)
			defer s.Close()
			cfg, req := v2Fixture()
			req.Batches = req.Batches[2:]
			batch := req.Batches[0]
			h, err := NewReceiver(s, cfg)
			require.NoError(t, err)
			postV2(t, h, req, http.StatusNoContent)
			s.labels.clear()
			b := s.budget
			size := b.snapshot()[metadataStage].left()
			require.True(t, b.take(metadataStage, size))
			defer b.take(metadataStage, -size)
			*batch.TimestampMs = 1
			postV2(t, h, req, http.StatusNoContent)
			batch.Labels[0].Text[0] = 'E'
			reply := postV2(t, h, req, http.StatusTooManyRequests)
			require.Contains(t, reply.Body.String(), "series metadata")
			require.Equal(t, uint64(2), s.Snapshot().lsn)
			require.NoError(t, s.Write(t.Context(), []Record{testPoint(`{"__name__":"car_location","id":"D"}`, 2, 1)}))
			require.Equal(t, uint64(3), s.Snapshot().lsn)
			require.Zero(t, b.snapshot()[metadataStage].left())
			require.NoError(t, s.Drain(t.Context()))
		})
	}
}

// Dropping the last receipt restores the fixed slot. The amount charged
// to the ledger does not change, so the wakeup needs its own event.
func TestReceiptReturnsToWaitingDecoder(t *testing.T) {
	o := testOptions("memory")
	o.DecodeWait = 2 * time.Second
	h := testReceiver(nil)
	b := newLedger(o)
	h.budget, h.limits = b, o
	require.NoError(t, h.ApplyOptions(DefaultReceiverOptions()))
	_, l, err := h.acquire(t.Context(), 100)
	require.NoError(t, err)
	l.trim(0)
	size := b.snapshot()[metadataStage].left()
	require.True(t, b.take(metadataStage, size))
	defer b.take(metadataStage, -size)
	ch := make(chan error, 1)
	go func() {
		_, next, err := h.acquire(t.Context(), 100)
		if err == nil {
			next.release()
		}
		ch <- err
	}()
	require.Eventually(t, func() bool { h.mu.Lock(); defer h.mu.Unlock(); return h.waiters == 1 }, time.Second, time.Millisecond)
	l.release()
	require.NoError(t, awaitWrite(t, ch))
	require.Zero(t, b.snapshot()[metadataStage].left())
}

// A page emitted by the decoder is too large for Q. The large text belongs
// to just one row. Both of its small neighbours must remain independently
// admissible, including a retry when all preceding rows are already visible.
func TestSmallQueuePageTransfer(t *testing.T) {
	const n = 137
	for _, mode := range []string{"wal", "memory"} {
		t.Run(mode, func(t *testing.T) {
			opts := testOptions(mode)
			opts.WriteQueueBytes = 8192
			opts.InputFragmentBytes = 8192
			opts.ActiveBufferBytes = 4096
			opts.FrozenHeadBytes = 4096
			opts.MetadataBytes = 160 << 10
			opts.DecodeWait = time.Second * 2
			if mode == "wal" {
				opts.WALBufferBytes, opts.WALSegmentBytes, opts.WALInflightBytes = 1024, 4096, 8192
			}
			dir := t.TempDir()
			s, err := Open(dir, opts)
			require.NoError(t, err)
			defer s.Close()
			cfg, _ := v2Fixture()
			cfg.Metrics["car_location"] = MetricSchema{Geometry: "point", ObservationAttributes: map[string]string{"note": "string"}}
			h, err := NewReceiver(s, cfg)
			require.NoError(t, err)
			note := strings.Repeat("n", 4500)
			batch := &v2.Batch{
				Metric: "car_location", Geometry: v2.Geometry_POINT, Count: n, SeriesCount: 1,
				Labels: []*v2.Column{v2.Strings("id", []string{"A"})}, Series: make([]uint32, n),
				X: make([]float64, n), Y: make([]float64, n), TimestampsMs: make([]int64, n),
				ObsAttrs: []*v2.Column{v2.Strings("note", []string{"", note, "x"}).At(n, []uint32{0, n / 2, n - 1})},
			}
			for i := range n {
				batch.X[i], batch.Y[i] = float64(i), -1
				batch.TimestampsMs[i] = int64(i)
			}
			req := &v2.Request{Batches: []*v2.Batch{batch}}
			postV2(t, h, req, http.StatusNoContent)
			before := s.Snapshot()
			require.Equal(t, uint64(n), before.lsn)
			postV2(t, h, req, http.StatusNoContent)
			require.Equal(t, before.lsn, s.Snapshot().lsn)
			acct := s.budget.snapshot()[queueStage]
			require.Greater(t, acct.peak, opts.WriteQueueBytes*3/4)
			require.LessOrEqual(t, acct.peak, opts.WriteQueueBytes)
			check := func(v View) {
				t.Helper()
				rows, err := v.Range(t.Context(), `{"__name__":"car_location","id":"A"}`, 0, n)
				require.NoError(t, err)
				require.Len(t, rows, n)
				for j, r := range rows {
					a := r.native.expandedPoint()
					require.Equal(t, int64(j), r.Time)
					require.Equal(t, float64(j), a.point.x)
					switch j {
					case 0, n / 2, n - 1:
						require.Len(t, a.attrs, 1)
						require.Equal(t, map[int]string{0: "", n / 2: note, n - 1: "x"}[j], a.attrs[0].text)
					default:
						require.Empty(t, a.attrs)
					}
				}
			}
			check(before)
			require.NoError(t, s.Drain(t.Context()))
			check(before)
			require.NoError(t, s.Close())
			after, err := Open(dir, opts)
			require.NoError(t, err)
			defer after.Close()
			check(after.Snapshot())
		})
	}
}

// No age trigger or subsequent input is available. Put the waiting
// decoder behind an unsealed page. Exercise Q separately with all
// downstream stages empty, including the first definition of a new key.
func TestRecoveryOfProgressHeadroom(t *testing.T) {
	for _, mode := range []string{"memory", "wal"} {
		for _, stage := range []string{"decode", "known", "new"} {
			t.Run(mode+"/"+stage, func(t *testing.T) {
				o := testOptions(mode)
				reg := prometheus.NewRegistry()
				o.Registerer = reg
				o.ActiveBufferBytes = 4 << 20
				o.StageQuotas = map[string]StageQuota{"active-head": {MinBytes: 64 << 10}, "frozen-head": {MinBytes: 64 << 10}, "memory-parts": {MinBytes: 64 << 10}}
				o.ActiveMaxAge, o.FlushInterval = time.Hour, time.Hour
				o.DecodeWait = 2 * time.Second
				s, err := Open(t.TempDir(), o)
				require.NoError(t, err)
				defer s.Close()
				data := make([]Record, 2048)
				for i := range data {
					data[i] = testPoint("known", int64(i), 1)
				}
				require.NoError(t, s.Write(t.Context(), data))
				b := s.budget
				var batch *writeBatch
				var input []Record
				meta := 12 << 20
				if stage != "decode" {
					require.NoError(t, s.Drain(t.Context()))
					key := "known"
					if stage == "new" {
						key = "new"
						meta += 256 << 10
					}
					obs := &nativeObservation{scan: true, columns: testColumns(), attrs: []nativeAttr{{name: "text", isText: true, text: strings.Repeat("x", 128<<10)}}}
					obs.finishSizes()
					input = []Record{{Series: key, Time: 4096, native: obs}}
					require.NoError(t, s.prepareInput(input, nil))
					batch, err = s.beginRequest(input, nil)
					require.NoError(t, err)
					require.Equal(t, stage == "new", batch.claims != nil)
				} else {
					require.Greater(t, b.snapshot()[activeStage].owned, 64<<10)
				}
				// Unrelated reservations model the exact 128 MiB example.
				// A new key has to pay J before Q can use progress capacity.
				b.mu.Lock()
				b.dropScratch()
				fill := meta - b.accounts[metadataStage].used()
				b.mu.Unlock()
				require.True(t, b.take(metadataStage, fill))
				defer b.take(metadataStage, -fill)
				// Fill a different stage from the producer under test. An
				// allocation inside its own floor does not consume free().
				other := decodeStage
				if stage == "decode" {
					other = queueStage
					require.True(t, b.take(decodeStage, b.floor[decodeStage]))
					defer b.take(decodeStage, -b.floor[decodeStage])
				}
				require.True(t, b.take(other, 48<<20))
				defer b.take(other, -(48 << 20))
				b.mu.Lock()
				held := b.room(partStage)
				b.mu.Unlock()
				require.True(t, b.take(partStage, held))
				defer b.take(partStage, -held)
				require.False(t, b.take(metadataStage, 1))
				if stage == "decode" {
					h, err := NewReceiver(s, DefaultReceiverOptions())
					require.NoError(t, err)
					_, l, err := h.acquire(t.Context(), 512)
					require.NoError(t, err)
					l.release()
				} else {
					count, err := s.transferFragment(t.Context(), batch, input, nil)
					s.endInput(batch, err)
					require.NoError(t, err)
					require.Equal(t, 1, count)
					require.NoError(t, awaitWrite(t, batch.done))
					require.Equal(t, uint64(2049), s.Snapshot().lsn)
				}
				require.Eventually(t, func() bool {
					b.mu.Lock()
					defer b.mu.Unlock()
					return b.free() >= 0 && b.pressureWaiters == 0 && b.receipts == 0 && b.accounts[activeStage].held == 0 && b.accounts[frozenStage].held == 0 && b.accounts[partStage].held == held
				}, 2*time.Second, time.Millisecond)
				require.Zero(t, geoMetric(t, reg, "write_receipts").GetGauge().GetValue())
				require.Zero(t, geoMetric(t, reg, "memory_waiters").GetGauge().GetValue())
				require.Zero(t, geoMetric(t, reg, "memory_bytes", "kind", "guard_used").GetGauge().GetValue())
				if stage != "decode" {
					require.Positive(t, geoMetric(t, reg, "memory_guard_uses_total").GetCounter().GetValue())
					require.Positive(t, geoMetric(t, reg, "memory_guard_seconds_total").GetCounter().GetValue())
					require.Greater(t, geoMetric(t, reg, "memory_bytes", "kind", "guard_peak").GetGauge().GetValue(), float64(128<<10))
				}
			})
		}
	}
}

// Only the handed-off prefix of a split write may proceed after cancellation.
// A subsequent retry must find the prefix exactly once, with one more LSN.
func TestCanceledFragmentRetainsOnlyHandedOffPrefix(t *testing.T) {
	for _, mode := range []string{"wal", "memory"} {
		t.Run(mode, func(t *testing.T) {
			o := testOptions(mode)
			o.InputFragmentBytes = 1
			s, err := Open(t.TempDir(), o)
			require.NoError(t, err)
			defer s.Close()
			points := func() []Record { return []Record{testPoint("sent", 1, 10), testPoint("unsent", 2, 20)} }
			rows := points()
			require.NoError(t, packPointRows(rows, s.opts, nil))
			require.NoError(t, s.prepareInput(rows, nil))
			batch, err := s.beginRequest(rows, nil)
			require.NoError(t, err)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			n, err := s.transferFragment(ctx, batch, rows, nil)
			require.NoError(t, err)
			require.Equal(t, 1, n)
			cancel()
			k, err := s.transferFragment(ctx, batch, rows[n:], nil)
			s.endInput(batch, err)
			require.ErrorIs(t, err, context.Canceled)
			require.Zero(t, k)
			require.ErrorIs(t, awaitWrite(t, batch.done), context.Canceled)
			require.Equal(t, uint64(1), s.Snapshot().lsn)
			require.Equal(t, []string{"sent"}, namesIn(t, s.Snapshot()))
			require.NoError(t, s.Write(t.Context(), points()))
			require.Equal(t, uint64(2), s.Snapshot().lsn)
		})
	}
}

// Fill Q with one geometry while I is stopped before synchronization.
// Remove a middle waiter and verify the other geometry receives the next
// full page before the same-geometry producer can refill the queue.
func TestQueueFairnessAtFullCapacity(t *testing.T) {
	o := testOptions("wal")
	o.WALInflightGroups = 1
	o.GroupWait = 0
	o.DecodeWait = 5 * time.Second
	o.InputFragmentBytes = 1024
	point := func(ts int64) []Record {
		r := []Record{testPoint("p", ts, 1)}
		require.NoError(t, packPointRows(r, o, nil))
		return r
	}
	sample := point(0)
	temp := Store{opts: o}
	require.NoError(t, temp.prepareInput(sample, nil))
	_, size, _ := temp.fragment(sample)
	const full = 8
	o.WriteQueueBytes = full * (size + queuePlanBytes)
	s, err := Open(t.TempDir(), o)
	require.NoError(t, err)
	defer s.Close()
	gate := make(chan struct{})
	release := sync.OnceFunc(func() { close(gate) })
	defer release()
	entered := make(chan uint64, 1)
	s.pipeline.beforeSync = func(n uint64) error {
		if n == 1 {
			entered <- n
			<-gate
		}
		return nil
	}
	first := queuePoint(t, s, "gate", 0, 1)
	nextSync(t, entered, 1)
	var pending []<-chan error
	for i := range full {
		batch, err := enqueueTest(s, point(int64(i)))
		require.NoError(t, err)
		pending = append(pending, batch.done)
	}
	require.Zero(t, s.budget.snapshot()[queueStage].left())
	wait := func(ctx context.Context, rows []Record) *writeBatch {
		require.NoError(t, s.prepareInput(rows, nil))
		batch, err := s.beginRequest(rows, nil)
		require.NoError(t, err)
		go func() {
			_, err := s.transferFragment(ctx, batch, rows, nil)
			s.endInput(batch, err)
		}()
		require.Eventually(t, func() bool {
			s.mu.Lock()
			defer s.mu.Unlock()
			return s.lastWait == batch
		}, time.Second, time.Millisecond)
		return batch
	}
	scan := &nativeObservation{scan: true, columns: testColumns(), attrs: []nativeAttr{{name: "text", isText: true, text: strings.Repeat("x", 1024)}}}
	scan.finishSizes()
	empty := Record{Series: "scan", Time: 1, native: scan}
	require.LessOrEqual(t, 64+len(sample[0].Series)+len(sample[0].CRS)+sample[0].wireBodySize(), s.opts.InputFragmentBytes/4)
	require.Greater(t, empty.size(), s.opts.InputFragmentBytes/4)
	front := wait(t.Context(), []Record{empty})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	middle := wait(ctx, point(80))
	last := wait(t.Context(), point(90))
	cancel()
	require.ErrorIs(t, awaitWrite(t, middle.done), context.Canceled)
	noReceipt(t, front.done, last.done)
	release()
	require.NoError(t, awaitWrite(t, first))
	for _, done := range pending {
		require.NoError(t, awaitWrite(t, done))
	}
	require.NoError(t, awaitWrite(t, front.done))
	require.NoError(t, awaitWrite(t, last.done))
	require.Equal(t, uint64(full+3), s.Snapshot().lsn)
	// A newly defining Point series may itself be waiting for the
	// previous group. The independent scan can pass that dependency,
	// but the later Point must never displace it.
	seenScan := false
	var prior int64
	for j := uint64(2); j <= full+3; j++ {
		r, ok := s.residentRecord(j)
		require.True(t, ok)
		if r.Series == "scan" {
			require.False(t, seenScan)
			require.True(t, recordsEqual(empty, r))
			seenScan = true
			continue
		}
		require.Equal(t, "p", r.Series)
		if prior < full {
			require.Equal(t, prior, r.Time)
		} else {
			require.True(t, seenScan)
			require.Equal(t, int64(90), r.Time)
		}
		prior++
	}
	require.Equal(t, int64(full+1), prior)
	s.mu.Lock()
	defer s.mu.Unlock()
	require.Nil(t, s.firstWait)
	require.Nil(t, s.lastWait)
	require.Empty(t, s.definitions)
}
