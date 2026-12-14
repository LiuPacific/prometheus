// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"

	"github.com/stretchr/testify/require"
)

// Hold each write until the next frame is already queued. No writer waits
// for new work in production. This ordering makes block reuse deterministic.
type stagedWALFile struct {
	writing, release chan struct{}
	frames           int
	synced           []int
	failure          error
}

func (f *stagedWALFile) Write(b []byte) (int, error) {
	f.writing <- struct{}{}
	<-f.release
	f.frames++
	return len(b), nil
}

func (f *stagedWALFile) Sync() error {
	f.synced = append(f.synced, f.frames)
	f.frames = 0
	return f.failure
}

func TestWALReadyFramesReusePhysicalBuffers(t *testing.T) {
	for _, tc := range []struct {
		name          string
		frames, bytes int
		syncs         []int
		distinct      int
		fail          bool
	}{
		{"ready", 5, 5, []int{5}, 2, false},
		{"frame_limit", 3, 5, []int{3, 2}, 4, false},
		{"byte_limit", 5, 2, []int{2, 2, 1}, 5, false},
		{"oversize", 5, 0, []int{1, 1, 1, 1, 1}, 5, false},
		{"failure", 5, 5, []int{5}, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := testPoint("a", 1, 0)
			r.SeriesID = 1
			var plan walPlan
			require.NoError(t, plan.add(2, []Record{r}))
			plan.trigger = "next"
			o := testOptions("wal")
			o.WALBuffers = 2
			o.WALSyncBatches = tc.frames
			o.WALSyncBytes = max(1, tc.bytes*plan.bytes)
			m := newStoreMetrics()
			p := newWALPipeline(&disk{storeID: 1, metrics: m}, o)
			w := &p.writers[0]
			defer func() { close(w.jobs); p.workers.Wait() }()
			f := &stagedWALFile{writing: make(chan struct{}, 5), release: make(chan struct{})}
			defer close(f.release)
			if tc.fail {
				f.failure = errors.New("test sync failure")
			}
			seg := &walSegment{first: 1, number: 1}
			var slots []*walSlot
			submit := func(i int) {
				t.Helper()
				var b *walBuffer
				select {
				case b = <-w.free:
				case <-time.After(time.Second):
					t.Fatal("held an encoding block until sync")
				}
				row := r
				row.Time = int64(i)
				h := &walSlot{first: uint64(i + 2), number: uint64(i), seg: seg, file: f, buffer: b, plan: plan, rows: []Record{row}, dispatched: time.Now(), done: make(chan struct{})}
				w.jobs <- h
				slots = append(slots, h)
			}
			submit(0)
			for j := range 5 {
				select {
				case <-f.writing:
				case <-time.After(time.Second):
					t.Fatal("no queued frame written")
				}
				if j < 4 {
					submit(j + 1)
					require.Eventually(t, func() bool { return len(w.ready) == 1 }, time.Second, time.Millisecond)
				}
				f.release <- struct{}{}
			}
			for _, slot := range slots {
				select {
				case <-slot.done:
				case <-time.After(time.Second):
					t.Fatal("no sync completion")
				}
				require.ErrorIs(t, slot.err, f.failure)
				require.Equal(t, plan.bytes, slot.encoded)
			}
			require.Equal(t, tc.syncs, f.synced)
			require.Len(t, w.free, 2)
			if !tc.fail {
				require.EqualValues(t, len(tc.syncs), geoMetric(t, m.registry, "wal_sync_frames").GetHistogram().GetSampleCount())
				require.EqualValues(t, 5, geoMetric(t, m.registry, "wal_sync_frames").GetHistogram().GetSampleSum())
				require.EqualValues(t, tc.distinct, geoMetric(t, m.registry, "wal_sync_buffers").GetHistogram().GetSampleSum())
			}
		})
	}
}

type countingWALFile struct {
	bytes.Buffer
	syncs int
	short bool
}

func (f *countingWALFile) Write(b []byte) (int, error) {
	if f.short && f.Len() != 0 {
		return f.Buffer.Write(b[:len(b)-1])
	}
	return f.Buffer.Write(b)
}

func (f *countingWALFile) Sync() error {
	f.syncs++
	return nil
}

// Stop the first sync while the next group borrows its single physical
// block. Only the writer may touch the file, even for a streamed frame.
func TestWALEncoderOverlapsSync(t *testing.T) {
	require.LessOrEqual(t, int(unsafe.Sizeof(walSlot{}))+4*walItemBytes, walSlotControlBytes)
	require.LessOrEqual(t, int(unsafe.Sizeof(walBuffer{})+unsafe.Sizeof(bufferSyncStats{}))+3*walItemBytes, 512)
	for _, test := range []string{"next", "streamed", "bad-plan", "failed-sync", "short-write"} {
		t.Run(test, func(t *testing.T) {
			o := testOptions("wal")
			o.WALBuffers, o.WALBufferBytes = 1, 1024
			p := newWALPipeline(&disk{storeID: 1, metrics: newStoreMetrics()}, o)
			w := &p.writers[0]
			defer func() { close(w.jobs); p.workers.Wait() }()
			entered, gate := make(chan struct{}), make(chan struct{})
			release := sync.OnceFunc(func() { close(gate) })
			defer release()
			failed := errors.New("sync interrupted")
			p.beforeSync = func(first uint64) error {
				if first == 1 {
					close(entered)
					<-gate
					if test == "failed-sync" {
						return failed
					}
				}
				return nil
			}
			f := &countingWALFile{short: test == "short-write"}
			seg := &walSegment{first: 1, number: 1}
			submit := func(n uint64) *walSlot {
				t.Helper()
				var b *walBuffer
				select {
				case b = <-w.free:
				case <-time.After(time.Second):
					t.Fatal("encoding block unavailable during sync")
				}
				point := testPoint("a", int64(n), float64(n))
				point.SeriesID = 1
				if test == "streamed" && n == 2 {
					point.SeriesID = 2
					point.Series = strings.Repeat("x", o.WALBufferBytes*2)
				}
				h := &walSlot{first: n, number: n - 1, seg: seg, file: f, buffer: b, rows: []Record{point}, done: make(chan struct{}), dispatched: time.Now()}
				require.NoError(t, h.plan.add(n, h.rows))
				if test == "bad-plan" && n == 2 {
					h.plan.bytes++
				}
				w.jobs <- h
				return h
			}
			a := submit(1)
			select {
			case <-entered:
			case <-time.After(time.Second):
				t.Fatal("first sync was not reached")
			}
			require.Nil(t, a.buffer)
			b := submit(2)
			select {
			case ready := <-w.ready:
				// Observe via the channel so the encoder is synchronized.
				w.ready <- ready
				require.Same(t, b, ready)
				switch test {
				case "streamed":
					require.Greater(t, b.plan.bytes, len(b.buffer.data))
					require.Zero(t, b.buffer.used)
				case "bad-plan":
					require.Error(t, b.err)
				default:
					require.NoError(t, b.err)
					require.Equal(t, b.plan.bytes, b.buffer.used)
				}
			case <-time.After(time.Second):
				t.Fatal("second group waited for the file sync to encode")
			}
			require.Equal(t, a.plan.bytes, f.Len())
			require.Zero(t, f.syncs)
			for _, h := range []*walSlot{a, b} {
				select {
				case <-h.done:
					t.Fatal("premature WAL completion")
				default:
				}
			}
			release()
			for _, h := range []*walSlot{a, b} {
				select {
				case <-h.done:
				case <-time.After(time.Second):
					t.Fatal("missing completion")
				}
			}
			switch test {
			case "short-write":
				require.NoError(t, a.err)
				require.ErrorIs(t, b.err, io.ErrShortWrite)
				require.Equal(t, 1, f.syncs)
			case "failed-sync":
				require.ErrorIs(t, a.err, failed)
				require.ErrorIs(t, b.err, failed)
				require.Equal(t, a.plan.bytes, f.Len())
				require.Zero(t, f.syncs)
			case "bad-plan":
				require.NoError(t, a.err)
				require.Error(t, b.err)
				require.Equal(t, a.plan.bytes, f.Len())
				require.Equal(t, 1, f.syncs)
			default:
				require.NoError(t, a.err)
				require.NoError(t, b.err)
				require.Equal(t, a.plan.bytes+b.plan.bytes, f.Len())
				require.Equal(t, 2, f.syncs)
			}
			if b.err != nil {
				// A frame that is valid on its own cannot pass a failed prefix.
				length, syncs := f.Len(), f.syncs
				next := submit(3)
				select {
				case <-next.done:
				case <-time.After(time.Second):
					t.Fatal("failed prefix left a later slot unresolved")
				}
				require.ErrorIs(t, next.err, b.err)
				require.Equal(t, length, f.Len())
				require.Equal(t, syncs, f.syncs)
			}
			require.Len(t, w.free, 1)
		})
	}
}

// The writer is held in Sync while four more frames are encoded into two
// physical blocks. One block spans two sync groups. A failed sync or short
// write must release every reference without publishing a later frame.
func TestWALQueuedFramePacking(t *testing.T) {
	for _, tc := range []string{"success", "sync-error", "short-write"} {
		t.Run(tc, func(t *testing.T) {
			row := testPoint("s", 10, 1)
			row.SeriesID = 1
			var frame walPlan
			require.NoError(t, frame.add(2, []Record{row}))
			o := testOptions("wal")
			o.WALBuffers, o.WALBufferBytes = 2, frame.bytes*3
			o.WALSyncBatches = 2
			m := newStoreMetrics()
			p := newWALPipeline(&disk{storeID: 1, metrics: m}, o)
			lane := &p.writers[0]
			defer func() { close(lane.jobs); p.workers.Wait() }()
			entered, gate := make(chan struct{}), make(chan struct{})
			release := sync.OnceFunc(func() { close(gate) })
			defer release()
			failure := errors.New("failed packed sync")
			p.beforeSync = func(first uint64) error {
				if first == 1 {
					close(entered)
					<-gate
				}
				if first == 2 && tc == "sync-error" {
					return failure
				}
				return nil
			}
			f := &countingWALFile{short: tc == "short-write"}
			seg := &walSegment{first: 1, number: 1}
			var expected bytes.Buffer
			var slots []*walSlot
			for i := range 5 {
				n := uint64(i + 1)
				h := &walSlot{first: n, number: n - 1, seg: seg, file: f, done: make(chan struct{}), dispatched: time.Now()}
				select {
				case h.buffer = <-lane.free:
				case <-time.After(time.Second):
					t.Fatal("queued frames monopolized the encoding blocks")
				}
				r := row
				r.Time += int64(i)
				h.rows = []Record{r}
				require.NoError(t, h.plan.add(n, h.rows))
				b := newWALBuffer(o.WALBufferBytes, 0, 0, nil)
				require.NoError(t, b.encode(&expected, h.plan, n, n-1, 1, 1, 1, h.rows))
				require.NoError(t, b.flush())
				lane.jobs <- h
				slots = append(slots, h)
				if i == 0 {
					select {
					case <-entered:
					case <-time.After(time.Second):
						t.Fatal("no first sync")
					}
				} else {
					require.Eventually(t, func() bool { return len(lane.ready) == i }, time.Second, time.Millisecond)
				}
			}
			// Observe the completed encoding through the channel, not a timer.
			for _, h := range slots[1:] {
				require.Same(t, h, <-lane.ready)
			}
			require.Empty(t, lane.free)
			require.Same(t, slots[1].buffer, slots[2].buffer)
			require.Same(t, slots[2].buffer, slots[3].buffer)
			require.NotSame(t, slots[3].buffer, slots[4].buffer)
			require.Equal(t, 3, slots[1].buffer.refs)
			require.Equal(t, 2*frame.bytes, slots[3].offset)
			for _, h := range slots[1:] {
				lane.ready <- h
			}
			release()
			for _, h := range slots {
				select {
				case <-h.done:
				case <-time.After(time.Second):
					t.Fatal("missing frame completion")
				}
				require.Nil(t, h.buffer)
				switch {
				case h.first == 1 || tc == "success":
					require.NoError(t, h.err)
				case tc == "sync-error":
					require.ErrorIs(t, h.err, failure)
				default:
					require.ErrorIs(t, h.err, io.ErrShortWrite)
				}
			}
			require.Nil(t, lane.tail)
			require.Len(t, lane.free, 2)
			for range 2 {
				b := <-lane.free
				require.Zero(t, b.refs)
				require.Zero(t, b.used)
			}
			written, syncs, packed := expected.Len(), 3, 2
			switch tc {
			case "short-write":
				written, syncs, packed = slots[0].plan.bytes+frame.bytes-1, 1, 0
			case "sync-error":
				written, syncs, packed = slots[0].plan.bytes+2*frame.bytes, 1, 0
			}
			require.Equal(t, expected.Bytes()[:written], f.Bytes())
			require.Equal(t, syncs, f.syncs)
			require.EqualValues(t, packed, geoMetric(t, m.registry, "wal_packed_frames_total").GetCounter().GetValue())
			require.EqualValues(t, packed*frame.bytes, geoMetric(t, m.registry, "wal_packed_bytes_total").GetCounter().GetValue())
		})
	}
}
