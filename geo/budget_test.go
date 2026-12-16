// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestOneAllocationAcrossStages(t *testing.T) {
	o := testOptions("wal")
	o.QueryCacheBytes = 1 << 20
	b := newLedger(o)
	base := b.total
	p := &memoryPage{bytes: 64 << 10}
	add := func(s stage) { p.share.add(b, s, p.bytes, 1); b.commit(s) }
	drop := func(s stage) { p.share.drop(b, s, p.bytes, 1); b.commit(s) }
	for _, s := range []stage{queueStage, inflightStage, activeStage, frozenStage} {
		add(s)
		add(s)
		require.Equal(t, base+p.bytes, b.total)
		require.Equal(t, p.bytes, b.accounts[s].held)
		require.Equal(t, p.bytes, b.accounts[s].owned)
	}
	p.claimPart(b)
	p.claimPart(b)
	require.Equal(t, p.bytes, b.accounts[partStage].held)
	require.Zero(t, b.accounts[partStage].owned)
	add(partStage)
	p.unclaimPart(b)
	p.unclaimPart(b)
	add(cacheStage)
	add(retiredStage)
	add(retiredStage)
	require.Zero(t, b.accounts[retiredStage].owned)
	require.Equal(t, b.directoryBytes(), b.accounts[cacheStage].owned)
	require.Equal(t, p.bytes, b.accounts[partStage].owned)
	for _, s := range []stage{partStage, frozenStage, activeStage, queueStage, inflightStage} {
		drop(s)
		if s != partStage {
			drop(s)
		}
		require.Equal(t, base+p.bytes, b.total)
	}
	require.Equal(t, b.directoryBytes()+p.bytes, b.accounts[cacheStage].owned)
	require.Zero(t, b.accounts[retiredStage].owned)
	drop(cacheStage)
	require.Equal(t, p.bytes, b.accounts[retiredStage].owned)
	require.Zero(t, b.released)
	drop(retiredStage)
	drop(retiredStage)
	require.Equal(t, base, b.total)
	require.Equal(t, uint64(p.bytes), b.released)
	for _, s := range []stage{partStage, frozenStage, activeStage, queueStage, inflightStage, retiredStage} {
		require.Zero(t, b.accounts[s].used())
	}
}

func TestGlobalCeilingAndReservedWorkspace(t *testing.T) {
	o := testOptions("wal")
	b := newLedger(o)
	free := b.free()
	for _, s := range []stage{decodeStage, queueStage, activeStage, partStage} {
		size := b.room(s)
		require.True(t, b.take(s, size))
	}
	require.Zero(t, b.free())
	// Even with no discretionary bytes, the other stages can still use
	// their floors and cannot take a single byte more.
	for _, s := range []stage{inflightStage, retiredStage} {
		require.True(t, b.take(s, b.floor[s]))
		require.False(t, b.take(s, 1))
		require.True(t, b.take(s, -b.floor[s]))
	}
	require.True(t, b.acquireWork(o.FlushWorkBytes, true))
	require.False(t, b.acquireWork(o.FlushWorkBytes, true))
	b.releaseWork(o.FlushWorkBytes)
	require.Zero(t, b.free())
	require.Less(t, b.peak, b.limit)
	for _, s := range []stage{decodeStage, queueStage, activeStage, partStage} {
		require.True(t, b.take(s, -b.accounts[s].owned))
	}
	require.Equal(t, free, b.free())
}

func TestDecodeBuffersChargedEvictedAndBounded(t *testing.T) {
	o := testOptions("memory")
	o.DecodeBytes = 1 << 20
	b := newLedger(o)
	d := &decodeLease{b: b}
	require.NoError(t, d.grow(33000))
	data := d.buffer(33000)
	require.Equal(t, 65536, cap(data))
	d.recycle(data)
	d.release()
	require.Equal(t, 65536, b.wires.bytes)
	require.Equal(t, b.wires.bytes, b.accounts[decodeStage].held)
	require.NoError(t, d.grow(33001))
	next := d.buffer(33001)
	require.Same(t, &data[0], &next[0])
	require.Zero(t, b.wires.bytes)
	d.recycle(next)
	d.release()
	require.NoError(t, d.grow(o.DecodeBytes))
	require.Zero(t, b.wires.bytes)
	d.release()
	require.Zero(t, b.accounts[decodeStage].held)
}

func TestPointPagesIndependentOfPlanningBudget(t *testing.T) {
	o := testOptions("wal")
	rows := make([]Record, 170)
	for j := range rows {
		rows[j] = testPoint(fmt.Sprint("s", j), 10, 2)
	}
	require.NoError(t, packPointRows(rows, o, nil))
	page := rows[0].pointStorage()
	require.NotNil(t, page)
	o.ActiveHeadBytes = page.bytes + headBaseBytes + headRowBytes
	o.ActiveBufferBytes = 1
	o.FrozenHeadBytes = 1
	o.MemoryPartsBytes = 1
	o.FlushBatchBytes = 1
	o.WALBufferBytes = 64
	require.True(t, o.fitsPointPage(page, len(page.x)))
	require.NoError(t, packPointRows(rows, o, nil))
	require.Same(t, page, rows[0].pointStorage())
	o.WriteQueueBytes = 4096
	require.NoError(t, packPointRows(rows, o, nil))
	require.NotSame(t, page, rows[0].pointStorage())
}

func TestDecodeAdmissionWakesOnReleaseAfterHandoff(t *testing.T) {
	opts := DefaultReceiverOptions()
	o := testOptions("wal")
	o.DecodeBytes = 4096
	o.DecodeWait = time.Second
	r := testReceiver(nil)
	r.limits = o
	r.budget = newLedger(o)
	require.NoError(t, r.ApplyOptions(opts))
	require.True(t, r.budget.take(decodeStage, 4096))
	result := make(chan error, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	go func() { _, _, err := r.acquire(ctx, 100); result <- err }()
	require.Eventually(t, func() bool { r.mu.Lock(); defer r.mu.Unlock(); return r.waiters == 1 }, time.Second, time.Millisecond)
	// No decoder is running. Releasing the already decoded request must
	// wake the next producer without a slot notification or a polling tick.
	require.True(t, r.budget.take(decodeStage, -4096))
	require.NoError(t, awaitWrite(t, result))
	require.Equal(t, 100, r.budget.snapshot()[decodeStage].held)
}

func TestPartFlowPredictionRequiresObservations(t *testing.T) {
	o := testOptions("memory")
	var f partFlow
	now := time.Unix(1000, 0)
	for i := range 10 {
		f.install(now.Add(time.Duration(i)*time.Second), 4<<20)
		require.False(t, f.predict(now.Add(time.Duration(i)*time.Second), o, 1))
	}
	for range 7 {
		f.release(2 * time.Second)
	}
	later := now.Add(10 * time.Second)
	require.False(t, f.predict(later, o, 1))
	f.release(2 * time.Second)
	require.True(t, f.predict(later, o, o.MemoryPartTargetBytes+(6<<20)))
	require.False(t, f.predict(later, o, o.MemoryPartTargetBytes+(9<<20)))
	require.False(t, f.predict(later.Add(time.Minute), o, 1))
}

func TestDecodeHintCanBeUsedUnderPressure(t *testing.T) {
	r := testReceiver(nil)
	o := testOptions("memory")
	o.DecodeBytes = 1 << 20
	r.limits = o
	b := newLedger(o)
	r.budget = b
	require.NoError(t, r.ApplyOptions(DefaultReceiverOptions()))
	base := b.snapshot()
	_, l, err := r.acquire(t.Context(), 16<<10)
	require.NoError(t, err)
	require.Positive(t, l.promised)
	require.Equal(t, l.promised, b.snapshot()[decodeStage].reserved)
	left := b.snapshot()[decodeStage].left()
	require.True(t, b.take(decodeStage, left))
	promised := l.promised
	require.NoError(t, l.grow(promised))
	require.ErrorIs(t, l.grow(1), ErrBusy)
	require.Zero(t, b.snapshot()[decodeStage].reserved)
	l.release()
	require.True(t, b.take(decodeStage, -left))
	require.Equal(t, base[metadataStage].used(), b.snapshot()[metadataStage].used())
	require.Zero(t, b.snapshot()[decodeStage].used())
}

func TestDecodePartialReadRollsBackHintAndReceipt(t *testing.T) {
	r := testReceiver(nil)
	o := testOptions("memory")
	r.limits = o
	r.budget = newLedger(o)
	require.NoError(t, r.ApplyOptions(DefaultReceiverOptions()))
	base := r.budget.charge()
	_, l, err := r.acquire(t.Context(), 8192)
	require.NoError(t, err)
	require.Positive(t, l.promised)
	l.release()
	require.Equal(t, base, r.budget.charge())
	require.Zero(t, r.budget.snapshot()[decodeStage].reserved)
}

func TestLedgerLaterWaiterPartialRelease(t *testing.T) {
	for _, s := range []stage{activeStage, decodeStage, metadataStage} {
		t.Run(stageNames[s], func(t *testing.T) {
			b := newLedger(testOptions("wal"))
			// Releasing an allocation below the floor never increases global
			// headroom. Start at the floor so the first byte is fungible.
			require.True(t, b.take(s, b.gap(s)))
			// A request blocked by a different limit subscribed earlier.
			b.mu.Lock()
			first := b.spaceAvailable()
			b.mu.Unlock()
			require.True(t, b.take(s, 2))
			b.mu.Lock()
			second := b.spaceAvailable()
			b.mu.Unlock()
			require.Equal(t, first, second)
			select {
			case <-second:
				t.Fatal("a decrease must not wake waiters")
			default:
			}
			// For D and J, keep global headroom below both subscriptions.
			if s != activeStage {
				require.True(t, b.take(activeStage, 2))
			}
			require.True(t, b.take(s, -1))
			select {
			case <-second:
			default:
				t.Fatal("later waiter missed a one-byte release")
			}
		})
	}
}

func TestLedgerIndependentByteBoundaries(t *testing.T) {
	for _, mode := range []string{"wal", "memory"} {
		o := testOptions(mode)
		o.QueryCacheBytes = 1 << 20
		for s := cacheStage; s < stageCount; s++ {
			t.Run(mode+"/"+stageNames[s], func(t *testing.T) {
				b := newLedger(o)
				base := b.snapshot()
				n := min(base[s].left(), b.free())
				free := b.free()
				require.True(t, b.take(s, n))
				at := b.snapshot()
				require.Equal(t, base[s].owned+n, at[s].owned)
				require.Zero(t, min(at[s].left(), b.free()))
				require.False(t, b.take(s, 1))
				require.Equal(t, at, b.snapshot())
				for idx, a := range at {
					if stage(idx) != s {
						require.Equal(t, base[idx], a)
					}
				}
				require.True(t, b.take(s, -n))
				back := b.snapshot()[s]
				require.Equal(t, base[s].owned, back.owned)
				require.Equal(t, base[s].used(), back.used())
				require.Equal(t, free, b.free())
			})
		}
	}
}

// Validate the two distinct gates without relying on the speed of the worker.
func TestPartDirectoryPreflight(t *testing.T) {
	for _, mode := range []string{"wal", "memory"} {
		t.Run(mode, func(t *testing.T) {
			o := testOptions(mode)
			b := newLedger(o)
			// This test exercises H independently of target sizing.
			b.goals[partStage] = b.accounts[partStage].limit
			s := &Store{budget: b}
			base := b.snapshot()
			free := b.free()
			const index = 65536
			pg := &memoryPage{bytes: o.MemoryPartsBytes - index + 1}
			j := &maintenanceJob{kind: buildHead, index: index, work: index + 8192}
			called := false
			prepare := func() {
				called = true
				st := b.snapshot()
				require.Equal(t, index, st[partStage].reserved)
				require.Equal(t, base[workStage].used()+j.work, st[workStage].used())
				j.pages = []*memoryPage{pg}
			}
			// A failed size check must leave no temporary page list.
			for _, k := range []stage{workStage, partStage} {
				want := j.work
				if k == partStage {
					want = index
				}
				b.accounts[k].limit = base[k].used() + want - 1
				expect := installWorkLimit
				if k == partStage {
					expect = installPartLimit
				}
				require.Equal(t, expect, s.reserveInstall(j, prepare))
				require.False(t, called)
				require.Nil(t, j.pages)
				b.accounts[k].limit = base[k].limit
			}
			// After the installation guard is in use, even one new index byte
			// cannot displace the final progress reserve.
			b.limit -= free + b.install
			require.Equal(t, installGlobalLimit, s.reserveInstall(j, prepare))
			b.limit += free + b.install
			require.False(t, called)
			// A shared page over the Part limit by one byte is discovered
			// after the index reservation. Both claims must be rolled back.
			require.Equal(t, installPartLimit, s.reserveInstall(j, prepare))
			require.True(t, called)
			require.Zero(t, pg.share.installing)
			require.Zero(t, b.overlap)
			require.Zero(t, s.pendingParts)
			require.Equal(t, free, b.free())
			require.Equal(t, base[workStage].used(), b.snapshot()[workStage].used())
			require.Equal(t, base[partStage].used(), b.snapshot()[partStage].used())
			pg.bytes--
			require.Equal(t, installOK, s.reserveInstall(j, prepare))
			require.Equal(t, 1, s.pendingParts)
			require.Zero(t, b.snapshot()[partStage].left())
			b.mu.Lock()
			s.unreserveInstall(j)
			b.commit(partStage, workStage)
			b.mu.Unlock()
			require.Zero(t, pg.share.installing)
			require.Zero(t, b.overlap)
			require.Equal(t, free, b.free())
		})
	}
}

// J and R both fit their independent ceilings. Their combined long-lived
// cost must still leave one request viable, even after R becomes the payer.
func TestRetainedDataPreservesInput(t *testing.T) {
	for _, mode := range []string{"wal", "memory"} {
		t.Run(mode, func(t *testing.T) {
			o := testOptions(mode)
			o.MetadataBytes = 120 << 20
			b := newLedger(o)
			const size = 1024
			require.True(t, b.take(retiredStage, b.floor[retiredStage]))
			left := b.longRoom(metadataStage) - size
			require.True(t, b.take(metadataStage, left))
			p := &memoryPage{bytes: size}
			p.share.add(b, activeStage, size, 1)
			b.commit(activeStage)
			require.Equal(t, size, b.free())
			for range 2 {
				require.True(t, b.pinReadPage(p))
				require.Zero(t, b.retentionRoom())
				require.Zero(t, b.free())
			}
			p.share.drop(b, activeStage, size, 1)
			b.commit(activeStage, retiredStage)
			require.False(t, b.take(metadataStage, 1))
			require.False(t, b.take(retiredStage, 1))
			require.True(t, b.tryReceipt())
			require.False(t, b.tryReceipt())
			b.releaseReceipt()
			r := testReceiver(nil)
			r.limits, r.budget = o, b
			require.NoError(t, r.ApplyOptions(DefaultReceiverOptions()))
			_, l, err := r.acquire(t.Context(), 100)
			require.NoError(t, err)
			require.NoError(t, l.grow(b.floor[decodeStage]-100))
			require.ErrorIs(t, l.grow(1), ErrBusy)
			l.release()
			p.share.drop(b, retiredStage, size, 1)
			b.commit(retiredStage)
			require.Zero(t, b.retentionRoom())
			p.share.drop(b, retiredStage, size, 1)
			b.commit(retiredStage)
			require.Equal(t, size, b.retentionRoom())
			require.True(t, b.take(retiredStage, size))
			require.Zero(t, b.retentionRoom())
			require.True(t, b.take(retiredStage, -size-b.floor[retiredStage]))
			require.True(t, b.take(metadataStage, -left))
			require.Zero(t, b.receipts)
			require.Equal(t, 0, b.guardPeak)
		})
	}
}

// A history lookup or a deferred dependency may resume between two rows
// of the same input page. Admission must count a page once even when the
// first occurrence was a duplicate, or a preceding group still holds it.
func TestInterleavedPublicationPlan(t *testing.T) {
	for _, name := range []string{"wal", "wal_page", "memory"} {
		t.Run(name, func(t *testing.T) {
			cfg := StoreOptions{MemoryBytes: 128 << 20, Durability: name}
			descriptor := groupDescriptorBytes
			if name == "wal_page" {
				cfg.Durability, cfg.WALPageWait = "wal", time.Millisecond
				descriptor += walPageFrameBytes
			}
			o, err := cfg.resolve(detectLimits())
			require.NoError(t, err)
			mode := o.Durability
			if name == "wal_page" {
				// The worst case dispatches each queued row independently.
				require.GreaterOrEqual(t, o.queueReservationBytes(), headBaseBytes+headRowBytes+descriptor+walFreshBytes+walItemBytes)
				required := o.quotaMinimums()
				require.GreaterOrEqual(t, required[queueStage], required[inflightStage])
			} else {
				require.Equal(t, queuePlanBytes, o.queueReservationBytes())
			}
			const payload = 4096
			const block = 1024
			s := &Store{opts: o}
			if mode == "wal" {
				s.pipeline = &walPipeline{}
			}
			makeBlock := func() *queueBlock {
				b := &queueBlock{bytes: block, items: make([]item, 3)}
				page := &memoryPage{bytes: payload}
				for i := range b.items {
					b.items[i] = item{record: Record{Time: 123, page: page}, block: b, fresh: true}
				}
				return b
			}
			for _, duplicate := range []bool{false, true} {
				a, b := makeBlock(), makeBlock()
				g := &commitGroup{items: []*item{&a.items[0], &b.items[0], &a.items[1], &b.items[1]}}
				g.items[0].fresh = !duplicate
				n := len(g.items)
				if duplicate {
					n--
				}
				index := headBaseBytes + n*headRowBytes
				private := descriptor + n*walFreshBytes + len(g.items)*walItemBytes
				s.opts.ActiveHeadBytes = 2*payload + index
				s.opts.WALInflightBytes = s.opts.ActiveHeadBytes + 2*block + private
				s.budget = newLedger(s.opts)
				for _, partial := range []bool{false, true} {
					if partial {
						page := g.items[0].record.page
						if mode == "wal" {
							a.share.add(s.budget, inflightStage, block, 1)
							page.share.add(s.budget, inflightStage, payload, 1)
						} else {
							page.share.add(s.budget, activeStage, payload, 1)
						}
					}
					// An early return on the last index byte must also undo
					// the plan before attempting the same selection again.
					s.opts.ActiveHeadBytes--
					if mode == "memory" {
						s.budget.accounts[activeStage].limit--
					}
					_, cut, _ := s.planPublication(g)
					require.Equal(t, len(g.items)-1, cut)
					s.opts.ActiveHeadBytes++
					if mode == "memory" {
						s.budget.accounts[activeStage].limit++
					}
					before := s.budget.snapshot()
					for range 2 {
						plan, cut, rows := s.planPublication(g)
						require.Equal(t, len(g.items), cut)
						require.Equal(t, n, rows)
						require.Equal(t, index, plan.index)
						require.Equal(t, before, s.budget.snapshot())
						if mode == "wal" {
							retained := 2 * (block + payload)
							if partial {
								retained /= 2
							}
							require.Equal(t, retained, plan.retained)
							require.Equal(t, private, plan.private)
						}
					}
				}
			}
		})
	}
}

// One logical WAL frame containing contiguous Point pages, independent
// scans or delayed Point rows from several pages in an interleaved order.
func BenchmarkPublicationPlan(b *testing.B) {
	for _, tc := range []struct {
		name                 string
		pages, rows, payload int
		interleave           bool
	}{{"points", 128, 50, 2048, false}, {"scans", 320, 1, 4096, false}, {"resumed", 64, 16, 256, true}} {
		b.Run(tc.name, func(b *testing.B) {
			opts := testOptions("wal")
			// Measure the complete frame. The initial adaptive target for a
			// 128 MiB store admits only a prefix of the 6,400-point fixture.
			opts.goals[inflightStage] = opts.WALInflightBytes
			s := &Store{opts: opts, budget: newLedger(opts), pipeline: &walPipeline{}}
			g := &commitGroup{items: make([]*item, tc.pages*tc.rows)}
			for i := range tc.pages {
				page := &memoryPage{bytes: tc.payload}
				block := &queueBlock{bytes: blockBytes + tc.rows*queueRowBytes, items: make([]item, tc.rows)}
				for j := range tc.rows {
					k := i*tc.rows + j
					if tc.interleave {
						k = j*tc.pages + i
					}
					it := &block.items[j]
					*it = item{record: Record{Time: int64(k), page: page}, fresh: true, block: block}
					g.items[k] = it
				}
			}
			b.ReportAllocs()
			for b.Loop() {
				_, cut, n := s.planPublication(g)
				if cut != len(g.items) || n != cut {
					b.Fatalf("admitted %d, %d of %d", cut, n, len(g.items))
				}
			}
		})
	}
}
