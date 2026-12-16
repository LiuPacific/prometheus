// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPartDescriptorBlocks(t *testing.T) {
	s := &Store{opts: StoreOptions{ParallelParts: true, InputFragmentBytes: 1 << 20, WALBufferBytes: 1 << 20, GroupWait: time.Hour}}
	g := newCommitGroup(4096)
	g.initPartBlocks(false)
	n := g.itemLimit
	require.Positive(t, n)
	items, rows := &g.items[:n][0], &g.fresh[:n][0]
	batch := &writeBatch{queued: time.Now()}
	add := func(start, count int) {
		for i := range count {
			s.input.push(&item{record: testPoint("a", int64(start+i), 4), batch: batch})
		}
	}
	add(0, 2*n+1)
	for _, size := range []int{n, n, 1} {
		more, _ := s.takeAvailable(&g)
		require.False(t, more)
		s.stage(&g, 0)
		require.Len(t, g.items, size)
		require.Len(t, g.fresh, size)
		require.Same(t, items, &g.items[0])
		require.Same(t, rows, &g.fresh[0])
		g.reset()
		require.Nil(t, *items)
		require.Zero(t, *rows)
	}
	// A second admission cannot grow an already staged WAL prefix,
	// even when more items fit in the physical page.
	s.pipeline = &walPipeline{rows: walRowCache{limit: 1 << 20}}
	g = newCommitGroup(4096)
	g.initPartBlocks(true)
	add(0, 1)
	s.takeAvailable(&g)
	s.stage(&g, 0)
	rows = &g.fresh[0]
	add(1, 2)
	more, _ := s.takeAvailable(&g)
	require.False(t, more)
	require.Equal(t, "descriptors", g.plan.trigger)
	require.Same(t, rows, &g.fresh[0])
	require.Equal(t, 2, s.input.count)
}

func TestPartIndexBlockRetirement(t *testing.T) {
	o, err := parallelOptions("wal").resolve(detectLimits())
	require.NoError(t, err)
	b := newLedger(o)
	initial := b.total
	const count = 17
	part := func(n int) *memoryPart {
		p := &memoryPart{rows: make([]memoryPartRow, n), byLSN: make([]int, n)}
		for i := range p.rows {
			p.rows[i] = memoryPartRow{page: &memoryPage{}, index: &seriesIndex{}, crs: "source", sequence: uint64(i + 1)}
		}
		return p
	}
	old := part(count)
	b.saveIndex(old)
	b.saveIndex(part(count + len(b.indexes.free)))
	b.commit(partStage)
	charge := partBlockSize(count) + partBlockSize(count+len(b.indexes.free))
	require.Equal(t, initial+charge, b.total)
	require.Equal(t, charge, b.indexes.bytes)
	var newer memoryPart
	b.takeIndex(&newer, count-1)
	require.Nil(t, newer.rows)
	b.takeIndex(&newer, count)
	b.commit(partStage)
	require.Equal(t, initial+charge-partBlockSize(count), b.total)
	require.Same(t, &old.rows[0], &newer.rows[0])
	require.Same(t, &old.byLSN[0], &newer.byLSN[0])
	for _, row := range newer.rows {
		require.Equal(t, memoryPartRow{}, row)
	}
	b.saveIndex(&newer)
	b.commit(partStage)
	require.Equal(t, uint64(1), b.indexes.reuse)
	b.dropScratch()
	require.Zero(t, b.indexes.bytes)
	require.Equal(t, initial, b.total)
	// The cap counts both arrays and the list entries. A traffic change
	// can never create more nodes by cycling through distinct lengths.
	for n := range 256 {
		b.saveIndex(part(n + 1))
	}
	b.commit(partStage)
	require.LessOrEqual(t, b.indexes.bytes, b.goal(partStage)/8)
	require.Equal(t, b.total-initial, b.indexes.bytes)
	b.dropIndexes()
	require.Equal(t, initial, b.total)
}

func TestPartIndexBlockClasses(t *testing.T) {
	for n := 1; n <= 8193; n++ {
		slots := partIndexCapacity(n)
		require.GreaterOrEqual(t, slots, n)
		require.Equal(t, slots, partIndexCapacity(slots))
		require.Less(t, (slots-n)*8, n)
		require.GreaterOrEqual(t, slots, partIndexCapacity(n-1))
	}
	o, err := parallelOptions("wal").resolve(detectLimits())
	require.NoError(t, err)
	b := newLedger(o)
	initial := b.total
	p := &memoryPart{rows: make([]memoryPartRow, 124, 128), byLSN: make([]int, 124, 128)}
	p.rows[123].crs = "source"
	p.measureIndex()
	require.Equal(t, partIndexSize(128, 0, 0), p.indexBytes+memoryPartStateBytes)
	b.saveIndex(p)
	b.commit(partStage)
	require.Equal(t, initial+partBlockSize(128), b.total)
	var next memoryPart
	b.takeIndex(&next, 121)
	b.commit(partStage)
	require.Len(t, next.rows, 121)
	require.Same(t, &p.rows[0], &next.rows[0])
	require.Len(t, next.byLSN, 121)
	require.Zero(t, next.rows[:128][123])
	require.Equal(t, initial, b.total)
}

func TestParallelBatchDefaults(t *testing.T) {
	host := hostLimits{memory: 8 << 30, files: 4096}
	for _, tc := range []struct{ t, p, explicit, bytes, inputs, workers int }{
		{512, 224, 0, 48, 8, 2},
		{1024, 128, 0, 48, 8, 2},
		{1024, 384, 0, 96, 16, 3},
		{4096, 1024, 3, 3, 3, 1},
	} {
		o := StoreOptions{Durability: "wal", ParallelParts: true, MemoryBytes: tc.t << 20, MemoryPartsBytes: tc.p << 20, FlushBatchBytes: tc.explicit << 20, MemoryMergeMaxInputs: tc.explicit}
		if tc.explicit > 0 {
			o.BackgroundConcurrency = 1
		}
		got, err := o.resolve(host)
		require.NoError(t, err)
		require.Equal(t, tc.workers, got.BackgroundConcurrency)
		require.Equal(t, min(2, tc.workers), got.FlushConcurrency)
		require.Equal(t, tc.bytes<<20, got.FlushBatchBytes)
		require.Equal(t, tc.inputs, got.MemoryMergeMaxInputs)
	}
}

func TestPartCoalesceDeadline(t *testing.T) {
	s := &Store{budget: &ledger{}}
	s.opts.GroupWait = time.Millisecond
	for _, count := range []int{0, 1, 4, 15} {
		s.budget.receipts = count
		require.Zero(t, s.coalesceWait())
	}
	s.budget.queuedDecoders.Store(1)
	require.Equal(t, 500*time.Microsecond, s.coalesceWait())
	s.budget.queuedDecoders.Store(0)
	s.coalesceUntil = time.Now().Add(-time.Millisecond)
	require.Zero(t, s.coalesceWait())
	s.budget.receipts = 500
	require.Equal(t, 500*time.Microsecond, s.coalesceWait())
	s.opts.MemoryPartsTargetCount = 64
	s.pendingParts = 32
	require.Equal(t, time.Millisecond, s.coalesceWait())
	s.opts.GroupWait = 3 * time.Millisecond
	require.Equal(t, 1250*time.Microsecond, s.coalesceWait())
	s.pendingParts = 31
	require.Equal(t, 500*time.Microsecond, s.coalesceWait())
	s.opts.GroupWait = 80 * time.Microsecond
	require.Equal(t, s.opts.GroupWait, s.coalesceWait())
	s.opts.GroupWait = 0
	require.Zero(t, s.coalesceWait())
	s.pipeline = &walPipeline{}
	require.Zero(t, s.coalesceWait())
	s.opts.WALPageWait = 300 * time.Microsecond
	require.Equal(t, 100*time.Microsecond, s.coalesceWait())
}

func TestPartFrameTarget(t *testing.T) {
	const capacity = 1 << 20
	p := &walPipeline{}
	s := &Store{pipeline: p, opts: StoreOptions{WALBufferBytes: capacity, MemoryPartsTargetCount: 8}}
	p.observeFrameSize(capacity, capacity/16, capacity)
	require.Equal(t, capacity, s.frameTarget())
	p.encoding = make(chan *walPage, 1)
	p.observeFrameSize(capacity, capacity/16, capacity)
	require.Equal(t, 7*capacity/16, s.frameTarget())
	// Neither an oversized row nor a small tail should change the target.
	p.observeFrameSize(capacity+1, capacity, capacity)
	p.observeFrameSize(1024, 1024, capacity)
	p.observeFrameSize(capacity, 3*capacity/16, capacity)
	require.Equal(t, 7*capacity/16, s.frameTarget())
	s.pendingParts = 8
	require.Equal(t, capacity, s.frameTarget())
	s.pendingParts = 0
	p.observeFrameSize(capacity/2, capacity/4, capacity)
	require.Equal(t, capacity, s.frameTarget())
}
