// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
)

func blockTestStore(t *testing.T, opts StoreOptions) *Store {
	t.Helper()
	opts.MemoryBytes = 1 << 30
	o, err := opts.resolve(detectLimits())
	require.NoError(t, err)
	budget := newLedger(o)
	p := newWALPipeline(&disk{metrics: newStoreMetrics()}, o)
	s := &Store{opts: o, budget: budget, pipeline: p}
	if o.WALPageWait > 0 {
		t.Cleanup(func() { closeTestPages(p) })
	} else {
		t.Cleanup(func() { p.close(s) })
	}
	return s
}

func TestWALBlockPoolLifecycle(t *testing.T) {
	s := blockTestStore(t, StoreOptions{})
	b, p := s.budget, s.pipeline
	w := &p.writers[0]
	initial := b.free()
	unit := 1 << 20
	ready, jobs, free := w.ready, w.jobs, w.free
	ring := &p.ring[0]
	check := func(count int) {
		t.Helper()
		a := b.snapshot()[bufferStage]
		require.Equal(t, count, p.pool.count)
		require.Equal(t, count*unit, a.owned)
		require.Equal(t, a.owned, b.goal(bufferStage))
		require.Zero(t, a.reserved)
		require.Equal(t, initial-(count-4)*unit, b.free())
		require.Equal(t, 4*unit, b.floor[bufferStage])
		require.Equal(t, 16*unit, a.limit)
		require.True(t, ready == w.ready && jobs == w.jobs && free == w.free && ring == &p.ring[0])
		checkQuotaLedger(t, b)
	}
	hold := func() *walBuffer {
		buf := p.acquireBlock(s, 0)
		require.Equal(t, unit, cap(buf.data))
		require.Len(t, buf.data, unit)
		buf.refs = 1
		buf.used = len(buf.data)
		return buf
	}
	now := time.Now()
	ticks := func(n int) {
		for range n {
			now = now.Add(quotaPeriod)
			s.trimWALBlocks(now)
		}
	}
	for round := range 2 {
		check(4)
		a, c := hold(), hold()
		check(4)
		d := hold()
		check(16)
		require.Equal(t, 3., testutil.ToFloat64(p.disk.metrics.walGrowBusy))
		require.Equal(t, 4., testutil.ToFloat64(p.disk.metrics.walGrowFrom))
		require.Len(t, free, 13)
		t.Logf("cycle %d: 2 busy -> 4 allocated, 3 busy -> 16 allocated, block size %d", round+1, unit)
		for _, block := range []*walBuffer{a, c, d} {
			w.releaseBlock(block)
		}
		ticks(7)
		check(16)
		ticks(1)
		check(8)
		ticks(8)
		check(4)
		require.Len(t, w.dormant, 12)
		for _, block := range w.dormant {
			require.Nil(t, block.data)
			require.Zero(t, testutil.ToFloat64(block.capacity))
		}
		t.Log("8 quiet windows -> 8 blocks, 16 -> 4, released 12 MiB")
		// Advance the retry boundary along with the simulated clock.
		p.pool.retry = time.Time{}
	}
	require.Equal(t, uint64(24*unit), b.samples[bufferStage].grown)
	require.Equal(t, uint64(24*unit), b.samples[bufferStage].shrunk)
}

func TestWALBlockPoolBoundaries(t *testing.T) {
	const mb = 1 << 20
	for _, tc := range []struct {
		name string
		opts StoreOptions
		want int
	}{
		{"fixed", StoreOptions{MemoryPolicy: "fixed"}, 4},
		{"cap", StoreOptions{WALMaxBuffers: 7}, 7},
		{"groups", StoreOptions{WALInflightGroups: 3}, 4},
		{"single_block_short", StoreOptions{}, 4},
		{"two_and_remainder", StoreOptions{}, 6},
		{"pending", StoreOptions{}, 4},
		{"stalled_writer", StoreOptions{}, 4},
		{"stalled_flush", StoreOptions{}, 4},
		{"two_writers", StoreOptions{WALWriters: 2}, 16},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := blockTestStore(t, tc.opts)
			b, p := s.budget, s.pipeline
			switch tc.name {
			case "single_block_short", "two_and_remainder":
				left := mb - 1
				if tc.name == "two_and_remainder" {
					left += 2 * mb
				}
				for _, st := range []stage{decodeStage, queueStage, inflightStage, activeStage, partStage} {
					require.True(t, b.take(st, min(b.room(st), b.gap(st)+b.free()-left)))
					if b.free() == left {
						break
					}
				}
				require.Equal(t, left, b.free())
			case "pending":
				for _, st := range []stage{decodeStage, queueStage, inflightStage, activeStage, partStage} {
					a := &b.samples[st]
					a.pendingBlocks = min(a.blocks.maximum-a.blocks.count, b.targetRoom()/a.blocks.size)
				}
				require.Less(t, b.targetRoom(), mb)
			case "stalled_writer":
				b.walStalled = true
			case "stalled_flush":
				b.samples[workStage].rising = 2
			}
			for range min(3, p.pool.initial) {
				buf := p.acquireBlock(s, 0)
				buf.refs = 1
				defer p.writers[0].releaseBlock(buf)
			}
			require.Equal(t, tc.want*mb, b.snapshot()[bufferStage].owned)
			require.Equal(t, tc.want, p.pool.count*len(p.writers))
			require.Zero(t, b.progressUsed+b.installUsed)
			if len(p.writers) == 2 {
				require.Len(t, p.writers[1].free, tc.want/2)
			}
			checkQuotaLedger(t, b)
		})
	}
}

func TestWALBlockPoolRetainedReference(t *testing.T) {
	s := blockTestStore(t, StoreOptions{})
	p := s.pipeline
	w := &p.writers[0]
	var held []*walBuffer
	for range 5 {
		buf := p.acquireBlock(s, 0)
		buf.refs = 1
		held = append(held, buf)
	}
	for _, buf := range held[:4] {
		w.releaseBlock(buf)
	}
	last := held[4]
	require.True(t, last.elastic)
	last.refs = 2
	last.data[0] = 123
	w.releaseBlock(last)
	s.budget.waitForCapacity(1)
	for range 5 {
		s.trimWALBlocks(time.Now())
	}
	require.Equal(t, 123, int(last.data[0]))
	require.Equal(t, 5<<20, s.budget.snapshot()[bufferStage].owned)
	w.releaseBlock(last)
	s.trimWALBlocks(time.Now())
	require.Equal(t, 4<<20, s.budget.snapshot()[bufferStage].owned)
	require.Nil(t, last.data)
	s.budget.waitForCapacity(-1)
	checkQuotaLedger(t, s.budget)
}

func TestWALBlockPoolOrderedSync(t *testing.T) {
	for _, failure := range []bool{false, true} {
		t.Run(fmt.Sprintf("failure_%t", failure), func(t *testing.T) {
			opts := StoreOptions{MemoryBytes: 1 << 30, Registerer: prometheus.NewRegistry()}
			s, err := Open(t.TempDir(), opts)
			require.NoError(t, err)
			defer s.Close()
			gate, started := make(chan struct{}), make(chan struct{})
			release := sync.OnceFunc(func() { close(gate) })
			defer release()
			fault := errors.New("interrupted WAL growth sync")
			s.pipeline.beforeSync = func(first uint64) error {
				if first == 1 {
					close(started)
					<-gate
					if failure {
						return fault
					}
				}
				return nil
			}
			done := []<-chan error{queuePoint(t, s, "a", 1, 1)}
			select {
			case <-started:
			case <-time.After(3 * time.Second):
				t.Fatal("writer did not enter sync")
			}
			for i := 1; i <= 8; i++ {
				done = append(done, queuePoint(t, s, fmt.Sprintf("new%d", i), 1, 1))
				require.Eventually(t, func() bool { return len(s.pipeline.writers[0].ready) == i }, time.Second, time.Millisecond)
				if i == 2 {
					require.Equal(t, 4<<20, s.budget.snapshot()[bufferStage].owned)
				}
				if i >= 3 {
					require.Equal(t, 16<<20, s.budget.snapshot()[bufferStage].owned)
				}
			}
			noReceipt(t, done...)
			require.Zero(t, s.Snapshot().lsn)
			release()
			for _, result := range done {
				if failure {
					require.ErrorIs(t, awaitWrite(t, result), fault)
				} else {
					require.NoError(t, awaitWrite(t, result))
				}
			}
			if failure {
				require.Zero(t, s.Snapshot().lsn)
				require.ErrorIs(t, s.Close(), fault)
			} else {
				require.Equal(t, uint64(len(done)), s.Snapshot().lsn)
				require.NoError(t, s.Close())
			}
		})
	}
}

func TestWALBlockPoolStalledAfterGrowth(t *testing.T) {
	s := blockTestStore(t, StoreOptions{})
	p := s.pipeline
	var held []*walBuffer
	for range 3 {
		buf := p.acquireBlock(s, 0)
		buf.refs = 1
		held = append(held, buf)
	}
	require.Equal(t, 16, p.pool.count)
	s.budget.walStalled = true
	s.trimWALBlocks(time.Now())
	require.Equal(t, 8, p.pool.count)
	for _, buf := range held {
		require.Len(t, buf.data, 1<<20)
		p.writers[0].releaseBlock(buf)
	}
	s.trimWALBlocks(time.Now())
	require.Equal(t, 4, p.pool.count)
	checkQuotaLedger(t, s.budget)
}

// Mock frames have no publication reservations. Stop the page writer
// without attempting to drain them through the Store publication path.
func closeTestPages(p *walPipeline) {
	p.flushPage("close")
	p.stopPageWorkers()
	p.workers.Wait()
}

// Retire the whole group in order. Every frame except the last one on
// each page still leaves that page unavailable to another write.
func retireTestPages(t *testing.T, p *walPipeline, slots ...*walSlot) {
	t.Helper()
	w := &p.writers[0]
	for _, h := range slots {
		require.Same(t, h, p.at(0))
		free := len(w.free)
		if p.pages[p.head].frames == 1 {
			free++
		}
		p.retireFrame()
		require.Len(t, w.free, free)
	}
	require.Zero(t, p.count)
}

// Record the first LSN of each complete page, independently of which
// sequence number the writer reports to the sync hook.
type orderedPageFile struct {
	stagedWALFile
	first []uint64
}

func (f *orderedPageFile) Write(b []byte) (int, error) {
	f.first = append(f.first, little.Uint64(b[4:12]))
	return f.stagedWALFile.Write(b)
}

func checkPageSyncHistogram(t *testing.T, m *storeMetrics, syncs, pages int) {
	t.Helper()
	var metric dto.Metric
	require.NoError(t, m.syncPages.Write(&metric))
	h := metric.GetHistogram()
	require.EqualValues(t, syncs, h.GetSampleCount())
	require.EqualValues(t, pages, h.GetSampleSum())
}

// Block the oldest write while two other pages seal. A short middle page
// cannot accept the following full frame. Both still count as busy pages.
func TestWALPageFIFOAndReclamation(t *testing.T) {
	const unit = 1 << 20
	s := blockTestStore(t, StoreOptions{WALPageWait: time.Second})
	p := s.pipeline
	m := p.disk.metrics
	w := &p.writers[0]
	f := &orderedPageFile{stagedWALFile: stagedWALFile{writing: make(chan struct{}, 3), release: make(chan struct{})}}
	release := sync.OnceFunc(func() { close(f.release) })
	defer release()
	syncing, gate := make(chan uint64, 3), make(chan struct{})
	finishSync := sync.OnceFunc(func() { close(gate) })
	defer finishSync()
	p.beforeSync = func(first uint64) error {
		syncing <- first
		<-gate
		return nil
	}
	seg := &walSegment{first: 1, number: 1}
	var slots []*walSlot
	for i := range 3 {
		first := uint64(i + 1)
		row := testPoint("x", 1, 0)
		row.SeriesID = first
		var plan walPlan
		require.NoError(t, plan.add(first, []Record{row}))
		if i != 1 {
			// A name near 1 MiB takes three bytes to encode its length.
			row.Series = strings.Repeat(string(rune('a'+i)), unit-plan.bytes-1)
			plan = walPlan{}
			require.NoError(t, plan.add(first, []Record{row}))
			require.Equal(t, unit, plan.bytes)
		}
		h := &walSlot{first: first, number: uint64(i), seg: seg, file: f, plan: plan, rows: []Record{row}, dispatched: time.Now()}
		slots = append(slots, h)
		p.appendPage(s, h)
	}
	select {
	case <-f.writing:
	case <-time.After(time.Second):
		t.Fatal("no page written")
	}
	require.Eventually(t, func() bool { return len(p.sealed) == 2 }, time.Second, time.Millisecond)
	require.EqualValues(t, 2, testutil.ToFloat64(m.pageSeals.WithLabelValues("full")))
	require.EqualValues(t, 1, testutil.ToFloat64(m.pageSeals.WithLabelValues("next")))
	require.EqualValues(t, 3, testutil.ToFloat64(m.walGrowBusy))
	require.Len(t, w.free, 13)
	require.Equal(t, 16*unit, s.budget.snapshot()[bufferStage].owned)
	release()
	nextSync(t, syncing, 1)
	// Keep all three physical pages until their frames are published.
	// No completion or successful sync metric may escape the gate.
	require.Equal(t, []uint64{1, 2, 3}, f.first)
	require.Len(t, w.free, 13)
	checkPageSyncHistogram(t, m, 0, 0)
	for _, h := range slots {
		select {
		case <-h.done:
			t.Fatal("page completed before shared sync")
		default:
		}
	}
	finishSync()
	for _, h := range slots {
		select {
		case <-h.done:
		case <-time.After(time.Second):
			t.Fatal("missing page completion")
		}
		require.NoError(t, h.err)
		require.Equal(t, h.plan.bytes, h.encoded)
	}
	require.Empty(t, syncing)
	require.Equal(t, []int{3}, f.synced)
	checkPageSyncHistogram(t, m, 1, 3)
	require.Len(t, w.free, 13)
	retireTestPages(t, p, slots...)
	require.Len(t, w.free, 16)
	now := time.Now()
	for range 17 {
		now = now.Add(quotaPeriod)
		s.trimWALBlocks(now)
	}
	require.Len(t, w.free, 4)
	require.Equal(t, 4*unit, s.budget.snapshot()[bufferStage].owned)
	for range 4 {
		b := <-w.free
		require.Len(t, b.data, unit)
		w.free <- b
	}
	checkQuotaLedger(t, s.budget)
}

func TestWALPageGrowthGuard(t *testing.T) {
	for _, tc := range []string{"full_pool", "stalled", "draining", "maintenance_failed", "healthy"} {
		t.Run(tc, func(t *testing.T) {
			s := blockTestStore(t, StoreOptions{WALPageWait: 3 * time.Millisecond})
			p := s.pipeline
			defer func() { p.count = 0 }()
			p.count = 3
			p.pages[0].first = &walSlot{dispatched: time.Now()}
			want := 4
			switch tc {
			case "full_pool":
				p.count = len(p.pages)
			case "stalled":
				p.at(0).dispatched = time.Now().Add(-2 * quotaPeriod)
			case "draining":
				s.draining = true
			case "maintenance_failed":
				s.maintenanceFailed = true
			case "healthy":
				want = 16
			}
			for range 3 {
				page := p.acquireBlock(s, 0)
				page.refs = 1
				defer p.writers[0].releaseBlock(page)
			}
			require.Equal(t, want<<20, s.budget.snapshot()[bufferStage].owned)
			checkQuotaLedger(t, s.budget)
		})
	}
}

// The second frame at 2 ms does not reset the first frame's 3 ms timer.
func TestWALPageOldestDeadline(t *testing.T) {
	o, err := (StoreOptions{MemoryBytes: 256 << 20, WALPageWait: 3 * time.Millisecond, WALInflightGroups: 1, WALSyncBatches: 1, WALSyncBytes: 1}).resolve(detectLimits())
	require.NoError(t, err)
	synctest.Test(t, func(t *testing.T) {
		budget := newLedger(o)
		p := newWALPipeline(&disk{storeID: 1}, o)
		s := &Store{opts: o, budget: budget, pipeline: p}
		defer closeTestPages(p)
		seg := &walSegment{first: 1, number: 1}
		f := &countingWALFile{}
		start := time.Now()
		var slots []*walSlot
		for i := range 40 {
			if i > 0 {
				time.Sleep(50 * time.Microsecond)
			}
			r := testPoint("a", int64(i+1), 0)
			r.SeriesID = 1
			slot := &walSlot{first: uint64(i + 1), number: uint64(i), seg: seg, file: f, rows: []Record{r}, dispatched: time.Now()}
			require.NoError(t, slot.plan.add(slot.first, slot.rows))
			slots = append(slots, slot)
			p.appendPage(s, slot)
			synctest.Wait()
			require.Equal(t, 1, p.count)
			require.Equal(t, slots[0].done, slot.done)
			select {
			case <-slots[0].done:
				t.Fatal("page completed before the oldest frame reached its deadline")
			default:
			}
		}
		for _, slot := range slots {
			<-slot.done
			require.NoError(t, slot.err)
			require.Equal(t, o.WALPageWait, slot.completed.Sub(start))
		}
		require.Equal(t, 1, f.syncs)
		retireTestPages(t, p, slots...)
	})
}

// Use a two-byte length prefix for the 4 KiB fixtures. Replacing a
// single-byte name with N bytes then grows the frame by exactly N bytes.
func submitPageFrame(t *testing.T, s *Store, f walSyncFile, seg *walSegment, first uint64, size int) *walSlot {
	t.Helper()
	r := testPoint("x", int64(first), 0)
	r.SeriesID = first
	h := &walSlot{first: first, number: first - 1, file: f, seg: seg, rows: []Record{r}, dispatched: time.Now()}
	require.NoError(t, h.plan.add(first, h.rows))
	if size > 0 {
		h.rows[0].Series = strings.Repeat("a", size-h.plan.bytes)
		h.plan = walPlan{}
		require.NoError(t, h.plan.add(first, h.rows))
		require.Equal(t, size, h.plan.bytes)
	}
	s.pipeline.appendPage(s, h)
	return h
}

// Report a short physical write on page two, after the first page has
// been written successfully but before either page is synchronized.
type shortSecondPageFile struct {
	*stagedWALFile
}

func (f shortSecondPageFile) Write(b []byte) (int, error) {
	if f.frames == 1 {
		b = b[:len(b)-1]
	}
	return f.stagedWALFile.Write(b)
}

// Four frames form three sealed pages with 1, 2 and 1 frames respectively.
// The frame scheduler's former limits cannot split a page or a sync.
func TestWALPageSharedSyncBoundaries(t *testing.T) {
	const unit = 4096
	for _, tc := range []struct {
		name          string
		frames, bytes int
		writes        []int
	}{
		{"all", 4, 3 * unit, []int{3}},
		{"ignored_frame_limit", 1, 3 * unit, []int{3}},
		{"ignored_byte_limit", 4, 1, []int{3}},
		{"new_segment", 4, 3 * unit, []int{2, 1}},
		{"oversize", 4, 3 * unit, []int{2, 2}},
		{"shared_failure", 4, 3 * unit, []int{3}},
		{"short_second_page", 4, 3 * unit, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := blockTestStore(t, StoreOptions{
				WALPageWait: time.Second, WALBufferBytes: unit,
				WALInflightGroups: 1, WALSyncBatches: tc.frames, WALSyncBytes: tc.bytes,
			})
			p := s.pipeline
			w := &p.writers[0]
			f := &stagedWALFile{writing: make(chan struct{}, 8), release: make(chan struct{})}
			release := sync.OnceFunc(func() { close(f.release) })
			defer release()
			var file walSyncFile = f
			var wantErr error
			switch tc.name {
			case "shared_failure":
				f.failure = errors.New("injected shared page sync failure")
				wantErr = f.failure
			case "short_second_page":
				file = shortSecondPageFile{f}
				wantErr = io.ErrShortWrite
			}
			seg := &walSegment{first: 1, number: 1}
			var slots []*walSlot
			for i, size := range []int{unit, 0, 0, unit} {
				if i == 3 {
					switch tc.name {
					case "new_segment":
						seg = &walSegment{first: 4, number: 2}
					case "oversize":
						// A 4097-byte frame needs two writes in its own sync.
						size++
					}
				}
				slots = append(slots, submitPageFrame(t, s, file, seg, uint64(i+1), size))
			}
			select {
			case <-f.writing:
			case <-time.After(time.Second):
				t.Fatal("writer did not start the first sealed page")
			}
			require.Len(t, p.sealed, 2)
			require.Equal(t, 3, p.count)
			require.Equal(t, slots[1].done, slots[2].done)
			require.True(t, slots[0].done != slots[1].done && slots[2].done != slots[3].done)
			release()
			for _, h := range slots {
				select {
				case <-h.done:
				case <-time.After(time.Second):
					t.Fatal("missing page completion")
				}
				require.ErrorIs(t, h.err, wantErr)
				require.Nil(t, h.buffer)
			}
			require.Equal(t, tc.writes, f.synced)
			if tc.name == "short_second_page" {
				// The third page follows the poisoned group. It must
				// fail without a Write or a Sync of its own.
				require.Equal(t, 2, f.frames)
				require.Empty(t, f.synced)
			}
			retireTestPages(t, p, slots...)
			account := s.budget.snapshot()[bufferStage]
			require.Zero(t, account.reserved)
			require.Equal(t, account.owned, len(w.free)*unit)
			if wantErr == nil {
				checkPageSyncHistogram(t, p.disk.metrics, len(tc.writes), 3)
			} else {
				checkPageSyncHistogram(t, p.disk.metrics, 0, 0)
				require.EqualValues(t, len(slots), testutil.ToFloat64(p.disk.metrics.walFailures.WithLabelValues("0")))
				require.Zero(t, testutil.ToFloat64(p.disk.metrics.writerFrames.WithLabelValues("0")))
			}
		})
	}
}

// The writer drains two sealed pages without waiting for a third, open
// page. The latter becomes eligible only when its own deadline elapses.
func TestWALPageSharedSyncSkipsOpenTail(t *testing.T) {
	const unit = 4096
	o, err := (StoreOptions{
		MemoryBytes: 256 << 20, WALPageWait: 3 * time.Millisecond, WALBufferBytes: unit,
	}).resolve(detectLimits())
	require.NoError(t, err)
	synctest.Test(t, func(t *testing.T) {
		budget := newLedger(o)
		p := newWALPipeline(&disk{storeID: 1}, o)
		s := &Store{opts: o, budget: budget, pipeline: p}
		defer closeTestPages(p)
		f := &stagedWALFile{writing: make(chan struct{}, 3), release: make(chan struct{})}
		release := sync.OnceFunc(func() { close(f.release) })
		defer release()
		seg := &walSegment{first: 1, number: 1}
		start := time.Now()
		a := submitPageFrame(t, s, f, seg, 1, unit)
		b := submitPageFrame(t, s, f, seg, 2, unit)
		tail := submitPageFrame(t, s, f, seg, 3, 0)
		synctest.Wait()
		require.Len(t, p.sealed, 1)
		require.False(t, tail.prepared.IsZero())
		release()
		synctest.Wait()
		for _, h := range []*walSlot{a, b} {
			select {
			case <-h.done:
				require.NoError(t, h.err)
				require.Equal(t, start, h.completed)
			default:
				t.Fatal("sealed page blocked behind an open tail")
			}
		}
		select {
		case <-tail.done:
			t.Fatal("unsealed tail shared a preceding sync")
		default:
		}
		time.Sleep(o.WALPageWait)
		synctest.Wait()
		select {
		case <-tail.done:
		default:
			t.Fatal("tail missed its own deadline")
		}
		require.Equal(t, []int{2, 1}, f.synced)
		require.Equal(t, o.WALPageWait, tail.completed.Sub(start))
		require.NoError(t, tail.err)
		retireTestPages(t, p, a, b, tail)
	})
}
