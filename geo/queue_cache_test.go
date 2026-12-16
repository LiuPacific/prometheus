// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestQueuePageHandoffAndIdleCharge(t *testing.T) {
	for _, mode := range []string{"wal", "memory"} {
		t.Run(mode, func(t *testing.T) {
			cfg := testOptions(mode)
			s, err := Open(t.TempDir(), cfg)
			require.NoError(t, err)
			defer s.Close()
			const n = 48
			b := s.budget
			page := func() *queueBlock {
				s.mu.Lock()
				defer s.mu.Unlock()
				b.mu.Lock()
				defer b.mu.Unlock()
				require.Equal(t, idleBlockBytes(n), b.blocks.bytes)
				require.Equal(t, b.blocks.bytes, b.accounts[queueStage].used())
				blk := b.blocks.slots[n]
				require.NotNil(t, blk)
				require.Nil(t, blk.next)
				require.Equal(t, sharing{}, blk.share)
				for i := range blk.items {
					require.Equal(t, item{}, blk.items[i])
				}
				return blk
			}
			rows := make([]Record, n)
			for i := range rows {
				rows[i] = testPoint("x", int64(i), float64(i))
			}
			require.NoError(t, s.Write(t.Context(), rows))
			first := page()
			for i := range rows {
				rows[i].Time += n
			}
			require.NoError(t, s.Write(t.Context(), rows))
			require.Same(t, first, page())
			require.NoError(t, s.Drain(t.Context()))
			require.Zero(t, b.snapshot()[queueStage].used())
			got, err := s.Snapshot().Range(t.Context(), "x", 0, 2*n)
			require.NoError(t, err)
			require.Len(t, got, 2*n)
			for i, r := range got {
				require.Equal(t, int64(i), r.Time)
				require.Equal(t, float64(i%n), r.native.memberAt(0, nil).x)
			}
		})
	}
}

func TestQueueCacheWaitsForFinalReference(t *testing.T) {
	b := newLedger(testOptions("wal"))
	const n = 40
	block := &queueBlock{items: make([]item, n), bytes: blockBytes + n*queueRowBytes}
	pg := &memoryPage{bytes: 64}
	items := make([]*item, n)
	for j := range items {
		i := &block.items[j]
		i.record.page = pg
		i.block = block
		items[j] = i
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	pg.share.add(b, queueStage, pg.bytes, n)
	block.share.add(b, queueStage, block.bytes, n)
	b.moveInput(items[:n/2], queueStage, inflightStage)
	b.moveInput(items[n/2:], queueStage, noStage)
	require.Zero(t, b.blocks.bytes)
	require.Equal(t, block.bytes+pg.bytes, b.accounts[inflightStage].owned)
	b.moveInput(items[:n/2], inflightStage, noStage)
	b.commit(queueStage, inflightStage)
	require.Zero(t, b.accounts[inflightStage].used())
	require.Equal(t, idleBlockBytes(n), b.blocks.bytes)
	require.Same(t, block, b.blocks.slots[n])
	b.dropScratch()
	require.Zero(t, b.accounts[queueStage].used())
	require.Nil(t, b.blocks.slots[n])
}

// Input pages, returned frame suffixes and resumed definitions use the
// same links. Removing an independent row must not reorder its neighbors
// or retain another request via a completed descriptor.
func TestInputQueueHandoff(t *testing.T) {
	var q, rest itemQueue
	var rows [6]item
	for j := range rows {
		rows[j].record.Time = int64(j)
		if j < 2 {
			q.push(&rows[j])
		} else {
			rest.push(&rows[j])
		}
	}
	rest.unlink(&rows[2], &rows[3])
	require.Nil(t, rows[3].next)
	rest.unlink(&rows[4], &rows[5])
	require.Same(t, &rows[4], rest.last)
	q.join(rest)
	q.push(&rows[5])
	q.join(itemQueue{})
	require.Equal(t, 5, q.count)
	for j, i := range takeInputRows(&q, 5) {
		require.Same(t, &rows[[]int{0, 1, 2, 4, 5}[j]], i)
		require.Nil(t, i.next)
	}
	require.Empty(t, q)
	require.Zero(t, testing.AllocsPerRun(100, func() {
		for j := range rows {
			q.push(&rows[j])
		}
		for q.first != nil {
			q.unlink(nil, q.first)
		}
	}))
}
