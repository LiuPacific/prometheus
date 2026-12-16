// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"
	"unsafe"

	"github.com/stretchr/testify/require"
)

// Reconstruct the protected total independently, including guarantees that
// have not become allocations yet, and deferred output indexes in W.
func checkQuotaLedger(t *testing.T, b *ledger) {
	t.Helper()
	b.mu.Lock()
	defer b.mu.Unlock()
	total := 0
	targets := b.progress + b.install
	for s := stage(1); s < stageCount; s++ {
		a := b.accounts[s]
		require.LessOrEqual(t, a.used(), a.limit, stageNames[s])
		n, m := a.owned+a.reserved, b.movable[s]
		switch s {
		case partStage:
			n -= b.overlap
		case workStage:
			m += b.overlap
		case queueStage:
			m += a.reserved
		}
		require.GreaterOrEqual(t, m, 0)
		require.LessOrEqual(t, m, n, stageNames[s])
		total += max(n, b.floor[s]+m)
		if !b.recovering {
			require.LessOrEqual(t, b.floor[s], b.goals[s], stageNames[s])
			require.LessOrEqual(t, b.goals[s], a.limit, stageNames[s])
			q := b.samples[s].blocks
			if q.size != 0 {
				require.Equal(t, q.base+q.count*q.size, b.goals[s], stageNames[s])
				require.LessOrEqual(t, q.minimum, q.count)
				require.LessOrEqual(t, q.count+b.samples[s].pendingBlocks, q.maximum)
				require.GreaterOrEqual(t, q.count-b.samples[s].trialBlocks, q.minimum)
			}
			targets += b.goals[s] + b.samples[s].pendingBytes()
		}
	}
	require.Equal(t, total, b.charge())
	require.LessOrEqual(t, targets, b.limit)
	if !b.recovering {
		require.Equal(t, b.limit-targets, b.targetRoom())
	}
	require.Equal(t, b.limit, total+b.progress-b.progressUsed+b.install-b.installUsed+max(0, b.free()))
}

func TestQuotaSimultaneousGuarantees(t *testing.T) {
	for _, mode := range []string{"wal", "memory"} {
		for _, cache := range []int{0, 10} {
			t.Run(fmt.Sprintf("%s/cache%d", mode, cache), func(t *testing.T) {
				o := StoreOptions{MemoryBytes: 256 << 20, Durability: mode, QueryCachePercent: cache}
				o, err := o.resolve(detectLimits())
				require.NoError(t, err)
				b := newLedger(o)
				baseline := b.charge()
				start := b.free()
				// Charge real ledger allocations up to the two hard ceilings
				// without touching another stage's guarantee.
				for _, s := range []stage{decodeStage, queueStage} {
					require.True(t, b.take(s, b.room(s)))
				}
				require.Zero(t, b.free())
				var wg sync.WaitGroup
				var got [stageCount]bool
				for s := stage(1); s < recoveryStage; s++ {
					n := b.gap(s)
					wg.Go(func() { got[s] = b.takeNew(s, n) })
				}
				wg.Wait()
				for s := stage(1); s < recoveryStage; s++ {
					require.True(t, got[s], stageNames[s])
					require.Zero(t, b.gap(s))
					require.False(t, b.take(s, 1), stageNames[s])
				}
				require.Zero(t, b.progressUsed+b.installUsed)
				checkQuotaLedger(t, b)
				for s := stage(1); s < recoveryStage; s++ {
					n := b.accounts[s].owned
					switch s {
					case bufferStage:
						continue
					case metadataStage:
						n -= o.controlBytes() - requestBytes
					case cacheStage:
						n -= b.directoryBytes()
					}
					require.True(t, b.take(s, -n))
				}
				require.Equal(t, start, b.free())
				require.Equal(t, baseline, b.charge())
				t.Logf("T=%d online=%d elastic=%d, simultaneous floors paid, guards untouched", b.limit, baseline+b.progress+b.install, start)
			})
		}
	}
}

func TestQuotaHandoffNoUnfundedTransfer(t *testing.T) {
	b := newLedger(testOptions("wal"))
	combinations, missed := 0, 0
	for f := 1; f <= 8; f++ {
		for g := 1; g <= 8; g++ {
			b.floor[activeStage], b.floor[frozenStage] = f, g
			for x := 0; x <= 8; x++ {
				for y := 0; y <= 8; y++ {
					for d := 0; d <= x; d++ {
						for carry := 0; carry <= d; carry++ {
							b.accounts[activeStage].owned = x
							b.accounts[frozenStage].owned = y
							b.movable[activeStage] = d
							b.movable[frozenStage] = 0
							before := b.gap(activeStage) + b.gap(frozenStage)
							b.accounts[activeStage].owned -= d
							b.accounts[frozenStage].owned += d
							b.movable[activeStage] = 0
							b.movable[frozenStage] = carry
							after := b.gap(activeStage) + b.gap(frozenStage)
							if after > before {
								t.Fatalf("unfunded %d %d %d %d %d %d", f, g, x, y, d, carry)
							}
							if after > max(0, f-x)+max(0, g-y) {
								missed++
							}
							combinations++
						}
					}
				}
			}
		}
	}
	require.Equal(t, 95040, combinations)
	require.Equal(t, 57900, missed)
	t.Logf("checked %d, ignoring transfer would underfund %d", combinations, missed)
}

func TestQuotaControllerBoundaries(t *testing.T) {
	const mb = 1 << 20
	o, err := (StoreOptions{MemoryBytes: 256 * mb}).resolve(detectLimits())
	require.NoError(t, err)
	t.Run("slot", func(t *testing.T) {
		b := newLedger(o)
		b.setBlockCount(workStage, b.samples[workStage].blocks.minimum, false)
		require.True(t, b.acquireWork(o.FlushWorkBytes, true))
		for i := range 3 {
			for range 10 {
				require.False(t, b.acquireWork(o.FlushWorkBytes, true))
			}
			b.adjust(b.lastTick.Add(quotaPeriod), 0, false, false)
			checkQuotaLedger(t, b)
			t.Logf("window=%d goal=%d pending=%d held=%d", i+1, b.goal(workStage), b.samples[workStage].pendingBytes(), b.accounts[workStage].used())
			if i < 2 {
				require.Equal(t, b.minimumWork, b.goal(workStage))
			}
			if i == 1 {
				require.Equal(t, 8*mb, b.samples[workStage].pendingBytes())
				require.Equal(t, 128, b.samples[workStage].pendingBlocks)
			}
		}
		require.True(t, b.acquireWork(o.FlushWorkBytes, true))
		require.Zero(t, b.samples[workStage].pendingBytes())
		b.releaseWork(2 * o.FlushWorkBytes)
		checkQuotaLedger(t, b)
	})
	t.Run("union", func(t *testing.T) {
		b := newLedger(o)
		a := &b.samples[decodeStage]
		b.beginWait(decodeStage, b.lastTick.Add(100*time.Millisecond))
		b.beginWait(decodeStage, b.lastTick.Add(120*time.Millisecond))
		b.adjust(b.lastTick.Add(quotaPeriod), 0, false, false)
		a.split(b.lastTick.Add(50 * time.Millisecond))
		a.waiters--
		a.split(b.lastTick.Add(110 * time.Millisecond))
		a.waiters--
		require.Equal(t, 260*time.Millisecond, a.waitTotal)
		require.Equal(t, 110*time.Millisecond, a.busy)
	})
	t.Run("no_memory_cause", func(t *testing.T) {
		b := newLedger(o)
		// Stop all releases from I. A larger Q cannot resolve the stall.
		require.True(t, b.take(inflightStage, mb))
		initial := b.goals
		for range 12 {
			for range 20 {
				require.False(t, b.permit(queueStage, b.goal(queueStage)+mb, false))
				require.False(t, b.permit(inflightStage, b.goal(inflightStage), false))
				require.False(t, b.permit(decodeStage, o.DecodeBytes+1, false))
			}
			b.adjust(b.lastTick.Add(quotaPeriod), 0, false, false)
			require.Equal(t, initial[queueStage], b.goal(queueStage))
			require.Equal(t, initial[inflightStage], b.goal(inflightStage))
			require.Zero(t, b.samples[decodeStage].grown)
			checkQuotaLedger(t, b)
		}
		require.True(t, b.take(inflightStage, -mb))
		b.adjust(b.lastTick.Add(quotaPeriod*3), 0, false, false)
		require.Zero(t, b.samples[queueStage].hot)
	})
	t.Run("rollback", func(t *testing.T) {
		b := newLedger(o)
		start := b.goal(queueStage)
		for i := range 13 {
			for range 16 {
				require.False(t, b.permit(queueStage, b.goal(queueStage)+mb, false))
			}
			b.adjust(b.lastTick.Add(quotaPeriod), 0, false, false)
			if i == 0 || i >= 5 {
				require.Equal(t, start, b.goal(queueStage))
			}
			if i >= 1 && i < 5 {
				require.Equal(t, start+mb, b.goal(queueStage))
			}
			checkQuotaLedger(t, b)
		}
		require.Equal(t, uint64(mb), b.samples[queueStage].grown)
		require.Equal(t, uint64(mb), b.samples[queueStage].rolled)
	})
}

// Use the real selector and allocator to measure what one additional MiB
// of build workspace buys. No filesystem timings enter this measurement.
func quotaBuildRows(t *testing.T, b *ledger, o StoreOptions, keys []seriesIndex) int {
	t.Helper()
	s := &Store{budget: b, opts: o, maintenance: make(chan maintenanceResult, 1)}
	s.opts.MemoryPartTargetBytes = 8 << 20
	s.opts.MemoryPartMaxBytes = 12 << 20
	s.opts.autoPartTarget = false
	// The input exceeds both work limits. Sorted series avoid conflating
	// sorting speed with the selection boundary.
	before := b.charge()
	var pages []*headPage
	for i := range 256 {
		p := &memoryPage{x: make([]float64, locationRows), y: make([]float64, locationRows)}
		p.bytes = locationRows*16 + int(unsafe.Sizeof(*p))
		h := &headPage{rows: make([]headRow, locationRows), stage: frozenStage, first: uint64(i*locationRows + 1), born: b.lastTick, readyAt: b.lastTick, charge: headBaseBytes + locationRows*headRowBytes, payload: p.bytes}
		for j := range h.rows {
			id := i*locationRows + j
			h.rows[j].value = memoryPartRow{page: p, index: &keys[id*len(keys)/(256*locationRows)], time: int64(id), sequence: uint64(id + 1), slot: uint32(j)}
		}
		p.share.add(b, frozenStage, p.bytes, 1)
		b.private(frozenStage, h.charge)
		s.ready.add(h)
		s.readyRows += len(h.rows)
		s.readyBytes += p.bytes + h.charge
		pages = append(pages, h)
	}
	b.commit(frozenStage)
	require.Equal(t, installOK, s.startHeadBuild())
	r := <-s.maintenance
	require.NoError(t, r.err)
	require.LessOrEqual(t, r.job.work, b.buildLimit)
	require.LessOrEqual(t, r.part.indexBytes+memoryPartStateBytes, r.job.index)
	checkQuotaLedger(t, b)
	// Cancel after construction and release the input. No page or bridge
	// survives into the next simulated interval.
	s.unreserveInstall(r.job)
	for _, h := range pages {
		h.reference(b, noStage, frozenStage)
		b.private(frozenStage, -h.charge)
	}
	b.commit(frozenStage, partStage, workStage)
	require.Equal(t, before, b.charge())
	checkQuotaLedger(t, b)
	return len(r.part.rows)
}

// A deterministic 20-second clock gives both policies identical input,
// service times and completions. The ledger, target decisions, input
// reservations and build selector are production paths. These timings
// measure only admission stalls, never database throughput.
func TestQuotaPressureTransfer(t *testing.T) {
	const mb = 1 << 20
	type outcome struct {
		wait                                time.Duration
		queued, after, peak, rows, accepted int
	}
	run := func(policy string) outcome {
		o, err := (StoreOptions{MemoryBytes: 256 * mb, MemoryPolicy: policy}).resolve(detectLimits())
		require.NoError(t, err)
		b := newLedger(o)
		keys := make([]seriesIndex, 1000)
		for i := range keys {
			name := fmt.Sprintf("station-%04d", i)
			keys[i] = seriesIndex{name: name, id: uint64(i + 1), order: uint64(i + 1)}
			require.True(t, b.takeNew(metadataStage, definitionBytes(name)))
		}
		require.Equal(t, 8*mb, b.goal(queueStage))
		out := outcome{}
		// Every burst is five complete 2 MiB units. The consumer releases
		// the first one at 40 ms, and finishes all five by 200 ms. Both
		// policies therefore admit and release exactly 10 MiB per cycle.
		for tick := range 80 {
			frozen := time.Duration(0)
			switch {
			case tick >= 8 && tick < 32:
				for i := range 5 {
					if !b.permit(queueStage, 2*mb, false) {
						require.Equal(t, 4, i)
						b.beginWait(queueStage, b.lastTick)
						b.promise(queueStage, -2*mb)
						b.commit(queueStage)
						a := &b.samples[queueStage]
						a.split(b.lastTick.Add(40 * time.Millisecond))
						a.waiters--
						require.True(t, b.permit(queueStage, 2*mb, false))
					}
					b.promise(queueStage, 2*mb)
					b.commit(queueStage)
					out.accepted += 2 * mb
					out.peak = max(out.peak, b.accounts[queueStage].used())
				}
				b.promise(queueStage, -b.accounts[queueStage].reserved)
				b.commit(queueStage)
			case tick >= 32 && tick < 56:
				// Move pressure to Part admission, with spare flush slots.
				// The same ten admissions are retried at each boundary.
				for range 10 {
					// A second burst arrives only after Q has been idle
					// for two seconds. A satisfied P alone should not trigger
					// idle shrink while there is no other demand.
					b.permit(partStage, (34+4*((tick-32)/8))*mb, false)
				}
				if tick < 34 {
					frozen = time.Duration(tick-31) * 25 * time.Millisecond
					for range 8 {
						quotaBuildRows(t, b, o, keys)
					}
					require.Equal(t, 8, b.truncated)
				}
			}
			b.adjust(b.lastTick.Add(quotaPeriod), frozen, false, true)
			checkQuotaLedger(t, b)
			if tick == 39 {
				require.Equal(t, out.queued, b.goal(queueStage))
			}
			if tick == 31 {
				out.queued = b.goal(queueStage)
			}
			if tick == 33 {
				out.rows = quotaBuildRows(t, b, o, keys)
				t.Logf("policy=%s build_workspace=%d selected_rows=%d", policy, b.buildLimit, out.rows)
			}
			if tick == 55 {
				out.after = b.goal(queueStage)
			}
			if tick == 7 || tick == 9 || tick == 31 || tick == 39 || tick == 55 || tick == 79 {
				t.Logf("policy=%s elapsed=%s Q=%d P=%d Q_wait=%s Q_actual=%d free=%d", policy, time.Duration(tick+1)*quotaPeriod, b.goal(queueStage), b.goal(partStage), b.samples[queueStage].waitTotal, b.accounts[queueStage].used(), b.free())
			}
		}
		out.wait = b.samples[queueStage].waitTotal
		require.Zero(t, b.accounts[queueStage].used())
		require.Zero(t, b.overlap)
		require.Zero(t, b.installUsed+b.progressUsed)
		return out
	}
	fixed, adaptive := run("fixed"), run("adaptive")
	require.Equal(t, 240*mb, fixed.accepted)
	require.Equal(t, fixed.accepted, adaptive.accepted)
	require.Equal(t, 960*time.Millisecond, fixed.wait)
	require.Less(t, adaptive.wait, fixed.wait*9/10)
	require.Greater(t, adaptive.peak, fixed.peak)
	require.Greater(t, adaptive.queued, fixed.queued)
	require.Less(t, adaptive.after, adaptive.queued)
	require.Greater(t, adaptive.rows, fixed.rows)
	t.Logf("per policy accepted=%d MiB, peak Q=%d -> %d MiB, waits %v -> %v, selected rows %d -> %d", fixed.accepted/mb, fixed.peak/mb, adaptive.peak/mb, fixed.wait, adaptive.wait, fixed.rows, adaptive.rows)
}

// Consume all elastic bytes through unrelated stages, with the stage under
// test still entirely cold. H is used here to model pre-approved work.
func saturateOtherStages(t *testing.T, b *ledger, avoid stage) {
	t.Helper()
	for _, s := range []stage{decodeStage, queueStage, partStage, activeStage, frozenStage} {
		if s != avoid && b.free() > 0 {
			require.True(t, b.take(s, b.room(s)))
			checkQuotaLedger(t, b)
		}
	}
	require.Zero(t, b.free())
}

func TestQuotaEachFloorUnderPressure(t *testing.T) {
	o, err := (StoreOptions{
		MemoryBytes: 256 << 20, QueryCachePercent: 10,
		StageQuotas: map[string]StageQuota{"query-cache": {MinBytes: 2 << 20}},
	}).resolve(detectLimits())
	require.NoError(t, err)
	for st := stage(1); st < recoveryStage; st++ {
		t.Run(stageNames[st], func(t *testing.T) {
			b := newLedger(o)
			saturateOtherStages(t, b, st)
			prepaid := b.accounts[st].used()
			gap := b.gap(st)
			before := b.charge()
			if st == workStage {
				require.True(t, b.acquireWork(gap, false))
			} else {
				require.True(t, b.takeNew(st, gap))
			}
			require.Equal(t, b.floor[st], b.accounts[st].used())
			require.Zero(t, b.gap(st))
			require.Equal(t, before, b.charge())
			require.False(t, b.takeNew(st, 1))
			require.Zero(t, b.progressUsed+b.installUsed)
			checkQuotaLedger(t, b)
			t.Logf("floor=%d prepaid=%d granted=%d extra_byte=refused", b.floor[st], prepaid, gap)
			if st == workStage {
				b.releaseWork(gap)
			} else {
				require.True(t, b.take(st, -gap))
			}
			require.Equal(t, gap, b.gap(st))
			checkQuotaLedger(t, b)
		})
	}
}

func TestQuotaInstallDebtAndReader(t *testing.T) {
	o, err := (StoreOptions{MemoryBytes: 256 << 20}).resolve(detectLimits())
	require.NoError(t, err)
	b := newLedger(o)
	s := Store{budget: b}
	p := &memoryPage{bytes: 1024}
	p.share.add(b, activeStage, p.bytes, 1)
	b.commit(activeStage)
	saturateOtherStages(t, b, partStage)
	j := maintenanceJob{kind: buildHead, work: 72 << 10, index: 64 << 10}
	k := j
	require.Equal(t, installOK, s.reserveInstall(&j, func() {}))
	require.Equal(t, j.index, b.installUsed)
	require.False(t, b.pinReadPage(p))
	require.Equal(t, installGlobalLimit, s.reserveInstall(&k, func() { t.Fatal("second job acquired borrowed capacity") }))
	require.Equal(t, j.index, b.overlap)
	checkQuotaLedger(t, b)
	s.unreserveInstall(&j)
	b.commit(workStage, partStage)
	require.Zero(t, b.overlap+b.installUsed+b.progressUsed)
	// Just one page of free space covers the new obligation to R.
	require.True(t, b.take(decodeStage, -p.bytes))
	require.True(t, b.pinReadPage(p))
	checkQuotaLedger(t, b)
	p.share.drop(b, activeStage, p.bytes, 1)
	b.commit(activeStage, retiredStage)
	require.Equal(t, p.bytes, b.accounts[retiredStage].owned)
	checkQuotaLedger(t, b)
	s.unpinReadPage(p)
	require.Zero(t, b.accounts[retiredStage].owned)
	checkQuotaLedger(t, b)
}

func TestQuotaShrinkReleasesIdleDecode(t *testing.T) {
	o, err := (StoreOptions{MemoryBytes: 256 << 20}).resolve(detectLimits())
	require.NoError(t, err)
	b := newLedger(o)
	g := b.goal(decodeStage)
	const size = 64 << 10
	held := g / 16 / size * size
	require.True(t, b.takeNew(decodeStage, held))
	lease := decodeLease{b: b, bytes: held}
	var bufs [][]byte
	for range held / size {
		bufs = append(bufs, lease.buffer(size))
	}
	for _, buf := range bufs {
		lease.recycle(buf)
	}
	require.Zero(t, lease.bytes)
	require.Equal(t, held, b.wires.bytes)
	released := b.released
	for step := 1; step <= 8; step++ {
		if step >= 7 {
			for range 10 {
				require.False(t, b.permit(queueStage, 9<<20, false))
			}
		}
		b.adjust(b.lastTick.Add(quotaPeriod), 0, false, false)
		if step < 8 {
			require.Equal(t, g, b.goal(decodeStage))
			require.Equal(t, held, b.wires.bytes)
		}
		checkQuotaLedger(t, b)
	}
	require.Equal(t, g-g/8, b.goal(decodeStage))
	require.Zero(t, b.wires.bytes)
	require.Zero(t, b.accounts[decodeStage].owned)
	require.Equal(t, uint64(held), b.released-released)
	require.Equal(t, 9<<20, b.goal(queueStage))
	t.Logf("D target=%d -> %d, idle released=%d, Q target=%d", g, b.goal(decodeStage), held, b.goal(queueStage))
}

func TestQuotaContestedTargets(t *testing.T) {
	const mb = 1 << 20
	o, err := (StoreOptions{MemoryBytes: 256 * mb}).resolve(detectLimits())
	require.NoError(t, err)
	b := newLedger(o)
	start := b.goals
	// Three different candidates can all fit eventually, but the first
	// two use the entire 8 MiB distribution budget in the first round.
	for i := range 3 {
		// One short reader exits each window. A permanently pinned
		// reader alone would not be a candidate for extra credit.
		require.True(t, b.takeNew(retiredStage, 1024))
		require.True(t, b.take(retiredStage, -1024))
		for _, s := range []stage{partStage, metadataStage, retiredStage} {
			missing := map[stage]int{partStage: 7 * mb, metadataStage: mb, retiredStage: mb / 4}[s]
			for range 10 {
				b.permit(s, start[s]+missing-b.accounts[s].used(), false)
			}
		}
		b.adjust(b.lastTick.Add(quotaPeriod), 0, false, false)
		checkQuotaLedger(t, b)
		switch i {
		case 0:
			require.Equal(t, start, b.goals)
		case 1:
			require.Equal(t, start[partStage]+7*mb, b.goal(partStage))
			require.Equal(t, start[metadataStage]+mb, b.goal(metadataStage))
			require.Equal(t, start[retiredStage], b.goal(retiredStage))
		case 2:
			require.Equal(t, start[retiredStage]+mb/4, b.goal(retiredStage))
		}
	}
}

func TestQuotaStalledWALHead(t *testing.T) {
	const mb = 1 << 20
	o, err := (StoreOptions{MemoryBytes: 256 * mb}).resolve(detectLimits())
	require.NoError(t, err)
	b := newLedger(o)
	p := &walPipeline{ring: make([]walSlot, 2), count: 2, head: 1}
	p.ring[1].dispatched = b.lastTick
	s := Store{budget: b, pipeline: p}
	start := b.goal(queueStage)
	for tick := range 12 {
		// A later lane still frees buffers. The oldest slot is blocked.
		require.True(t, b.take(inflightStage, mb))
		require.True(t, b.take(inflightStage, -mb))
		for range 10 {
			require.False(t, b.permit(queueStage, start+mb, false))
		}
		if tick == 10 {
			p.count = 0
		}
		s.adjustQuotas(b.lastTick.Add(quotaPeriod))
		if tick < 10 {
			require.Equal(t, start, b.goal(queueStage))
		}
		checkQuotaLedger(t, b)
		if b.goal(queueStage) > start {
			break
		}
	}
	require.Equal(t, start+mb, b.goal(queueStage))
	require.True(t, b.takeNew(queueStage, start+mb))
	require.True(t, b.take(queueStage, -start-mb))
	checkQuotaLedger(t, b)
}

func TestQuotaIndivisibleDefinitions(t *testing.T) {
	for _, mode := range []string{"memory", "wal"} {
		for _, mib := range []int{160, 256} {
			o, err := (StoreOptions{MemoryBytes: mib << 20, Durability: mode}).resolve(detectLimits())
			require.NoError(t, err)
			b := newLedger(o)
			s := &Store{budget: b, opts: o, definitions: make(map[string]*definition), summaries: make(map[string]*seriesSummary), labels: &labelCache{budget: b}}
			start, g := b.accounts[metadataStage].used(), b.goal(metadataStage)
			unit := definitionBytes("key-00000") + claimBytes + pendingDefinitionBytes
			rows := make([]Record, (g-start)/unit+50)
			for i := range rows {
				rows[i] = testPoint(fmt.Sprintf("key-%05d", i), 1, float64(i))
			}
			require.NoError(t, packPointRows(rows, o, nil))
			require.NoError(t, s.prepareInput(rows, nil))
			for tick := range 2 {
				batch, err := s.beginRequest(rows, nil)
				require.NoError(t, err)
				require.Equal(t, start+len(rows)*unit, b.accounts[metadataStage].used())
				require.Positive(t, b.samples[metadataStage].bypass)
				checkQuotaLedger(t, b)
				// The exception is exclusive. A second claim cannot
				// piggyback on the same definition set above target.
				_, err = s.beginRequest(rows, nil)
				require.ErrorIs(t, err, ErrBusy)
				s.finishRequest(batch)
				require.Empty(t, s.definitions)
				require.Equal(t, start, b.accounts[metadataStage].used())
				b.adjust(b.lastTick.Add(quotaPeriod), 0, false, false)
				if tick == 0 {
					require.Equal(t, g, b.goal(metadataStage))
				}
				checkQuotaLedger(t, b)
			}
			require.GreaterOrEqual(t, b.goal(metadataStage), start+len(rows)*unit)
			t.Logf("%s T=%d MiB definitions=%d J=%d -> %d actual=%d", mode, mib, len(rows), g, b.goal(metadataStage), start+len(rows)*unit)
		}
	}
}

// Detach the same prefix that the coordinator takes in production.
func takeInputRows(q *itemQueue, n int) []*item {
	out := make([]*item, n)
	for j := range out {
		out[j] = q.first
		q.unlink(nil, q.first)
	}
	return out
}

func TestQuotaGuardNoExtension(t *testing.T) {
	for _, mode := range []string{"memory", "wal"} {
		o, err := (StoreOptions{MemoryBytes: 256 << 20, Durability: mode, DecodeWait: 10 * time.Millisecond}).resolve(detectLimits())
		require.NoError(t, err)
		b := newLedger(o)
		s := &Store{budget: b, opts: o, definitions: make(map[string]*definition), summaries: make(map[string]*seriesSummary), labels: &labelCache{budget: b}}
		p := &memoryPage{bytes: 128 << 10}
		p.share.add(b, activeStage, p.bytes, 1)
		b.commit(activeStage)
		require.True(t, b.pinReadPage(p))
		first := []Record{testPoint("station", 1, 1)}
		next := []Record{testPoint("station", 1, 1)}
		require.NoError(t, s.prepareInput(first, nil))
		require.NoError(t, s.prepareInput(next, nil))
		b1, err := s.beginRequest(first, nil)
		require.NoError(t, err)
		b2, err := s.beginRequest(next, nil)
		require.NoError(t, err)
		_, err = s.transferFragment(t.Context(), b1, first, nil)
		require.NoError(t, err)
		for _, st := range []stage{decodeStage, partStage, frozenStage} {
			require.True(t, b.take(st, b.room(st)))
		}
		require.Zero(t, b.free())
		_, err = s.transferFragment(t.Context(), b2, next, nil)
		require.ErrorIs(t, err, ErrBusy)
		require.Zero(t, b.progressUsed)
		s.complete(takeInputRows(&s.input, s.input.count), ErrBusy)
		require.Empty(t, s.input)
		s.finishRequest(b1)
		b.dropScratch()
		require.True(t, b.take(frozenStage, b.free()))
		_, err = s.transferFragment(t.Context(), b2, next, nil)
		require.NoError(t, err)
		require.Positive(t, b.progressUsed)
		require.False(t, b.pinReadPage(p))
		checkQuotaLedger(t, b)
		s.unpinReadPage(p)
		require.Zero(t, b.progressUsed)
		s.complete(takeInputRows(&s.input, s.input.count), ErrBusy)
		s.finishRequest(b2)
		checkQuotaLedger(t, b)
	}
}

// Exercise complete Point pages, not just byte reservations. The consumer
// clock below replaces disk I/O and publication. Completion latency therefore
// checks the fixture's equal service schedule, not production response time.
func TestQuotaEqualPointBursts(t *testing.T) {
	const (
		mb           = 1 << 20
		burstWindows = 24
		width        = memoryPointPageRows
	)
	type result struct {
		points, peak              int
		wait, oldest, p99, finish time.Duration
	}
	run := func(policy string) result {
		o, err := (StoreOptions{MemoryBytes: 256 * mb, MemoryPolicy: policy}).resolve(detectLimits())
		require.NoError(t, err)
		b := newLedger(o)
		s := &Store{budget: b, opts: o, definitions: make(map[string]*definition), summaries: make(map[string]*seriesSummary)}
		names := make([]string, 1000)
		for i := range names {
			name := fmt.Sprintf("station-%04d", i)
			names[i] = name
			s.summaries[name] = &seriesSummary{seriesIndex: seriesIndex{name: name}}
			require.True(t, b.takeNew(metadataStage, definitionBytes(name)))
		}
		page := func(first int) []Record {
			rows := make([]Record, width)
			for i := range rows {
				id := first + i
				rows[i] = testPoint(names[id%len(names)], int64(id), float64(id%90))
			}
			require.NoError(t, packPointRows(rows, o, nil))
			require.NoError(t, s.prepareInput(rows, nil))
			require.Len(t, rows[0].pointStorage().x, width)
			return rows
		}
		n, size, _ := s.fragment(page(0))
		require.Equal(t, width, n)
		unit := size + n*queuePlanBytes
		pages := 1 + 8*mb/unit
		require.Greater(t, pages, 1)
		base := b.charge()
		var out result
		var latencies []time.Duration
		for tick := range 80 {
			if tick >= 8 && tick < 8+burstWindows {
				var batches []*writeBatch
				finished := 0
				consume := func() {
					service := 40*time.Millisecond + time.Duration(finished)*4*time.Millisecond
					require.Less(t, service, quotaPeriod)
					oldest := takeInputRows(&s.input, width)
					require.Same(t, batches[finished], oldest[0].batch)

					s.complete(oldest, nil)
					require.NoError(t, <-batches[finished].done)
					finished++
					out.oldest = max(out.oldest, service)
					out.points += width
					out.finish = time.Duration(tick)*quotaPeriod + service
					latencies = append(latencies, service)
					checkQuotaLedger(t, b)
				}
				for j := range pages {
					rows := page(((tick-8)*pages + j) * width)
					batch, err := s.beginRequest(rows, nil)
					require.NoError(t, err)
					batches = append(batches, batch)
					if b.accounts[queueStage].used()+unit > b.goal(queueStage) {
						require.Equal(t, pages-1, j)
						require.False(t, b.permit(queueStage, unit, false))
						b.beginWait(queueStage, b.lastTick)
						consume()
						a := &b.samples[queueStage]
						a.split(b.lastTick.Add(40 * time.Millisecond))
						a.waiters--
						b.dropBlocks()
					}
					accepted, err := s.transferFragment(t.Context(), batch, rows, nil)
					require.NoError(t, err)
					require.Equal(t, width, accepted)
					s.endInput(batch, nil)
					out.peak = max(out.peak, b.accounts[queueStage].used())
					checkQuotaLedger(t, b)
				}
				for finished < pages {
					consume()
				}
				b.dropBlocks()
				require.Empty(t, s.input)
				require.Equal(t, base, b.charge())
			}
			b.adjust(b.lastTick.Add(quotaPeriod), 0, false, false)
			checkQuotaLedger(t, b)
		}
		slices.Sort(latencies)
		out.p99 = latencies[(99*len(latencies)+99)/100-1]
		out.wait = b.samples[queueStage].waitTotal
		require.Equal(t, pages*width*burstWindows, out.points)
		require.Zero(t, b.receipts+b.progressUsed+b.installUsed)
		t.Logf("policy=%s page=%d bytes burst=%d pages points=%d peak=%d wait=%s wait_per_10k_ms=%.4f oldest=%s simulated_p99=%s finished_at=%s",
			policy, unit, pages, out.points, out.peak, out.wait, float64(out.wait)*10000/float64(time.Millisecond)/float64(out.points), out.oldest, out.p99, out.finish)
		return out
	}
	fixed, adaptive := run("fixed"), run("adaptive")
	require.Equal(t, fixed.points, adaptive.points)
	require.Equal(t, fixed.oldest, adaptive.oldest)
	require.Equal(t, fixed.p99, adaptive.p99)
	require.Equal(t, fixed.finish, adaptive.finish)
	require.Positive(t, fixed.wait)
	require.Less(t, adaptive.wait, fixed.wait*9/10)
	require.Greater(t, adaptive.peak, fixed.peak)
}

func TestQuotaNonMemoryBottlenecks(t *testing.T) {
	o, err := (StoreOptions{MemoryBytes: 256 << 20, DecodeWait: 3 * time.Second}).resolve(detectLimits())
	require.NoError(t, err)
	t.Run("decoder slots and mutex", func(t *testing.T) {
		b := newLedger(o)
		h := testReceiver(nil)
		h.budget, h.limits = b, o
		opts := DefaultReceiverOptions()
		opts.DecodeConcurrency = 1
		require.NoError(t, h.ApplyOptions(opts))
		_, held, err := h.acquire(t.Context(), 100)
		require.NoError(t, err)
		release := func(l *decodeLease) {
			l.release()
			h.mu.Lock()
			h.inflight--
			h.wakeAdmissions()
			h.mu.Unlock()
		}
		entered := make(chan struct{})
		done := make(chan error, 1)
		h.mu.Lock()
		go func() {
			close(entered)
			_, next, err := h.acquire(t.Context(), 100)
			if err == nil {
				release(&next)
			}
			done <- err
		}()
		<-entered
		step := func() {
			b.mu.Lock()
			for range 12 {
				b.adjust(b.lastTick.Add(quotaPeriod), 0, false, false)
			}
			b.mu.Unlock()
		}
		step()
		h.mu.Unlock()
		require.Eventually(t, func() bool {
			h.mu.Lock()
			defer h.mu.Unlock()
			return h.waiters == 1
		}, time.Second, time.Millisecond)
		step()
		release(&held)
		require.NoError(t, awaitWrite(t, done))
		require.Zero(t, b.samples[decodeStage].grown)
		require.Zero(t, b.samples[decodeStage].waitTotal)
		require.Zero(t, b.receipts)
		checkQuotaLedger(t, b)
	})
	t.Run("unreleased worker", func(t *testing.T) {
		b := newLedger(o)
		require.True(t, b.acquireWork(o.FlushWorkBytes, true))
		start := b.goal(partStage)
		for range 12 {
			for range 10 {
				require.False(t, b.permit(partStage, start+(1<<20), false))
			}
			b.adjust(b.lastTick.Add(quotaPeriod), 0, false, false)
			require.Zero(t, b.samples[partStage].grown)
			checkQuotaLedger(t, b)
		}
		b.releaseWork(o.FlushWorkBytes)
		for range 10 {
			require.False(t, b.permit(partStage, start+(1<<20), false))
		}
		b.adjust(b.lastTick.Add(quotaPeriod), 0, false, false)
		require.Greater(t, b.goal(partStage), start)
		checkQuotaLedger(t, b)
	})
	t.Run("pinned reader", func(t *testing.T) {
		b := newLedger(o)
		s := Store{budget: b}
		p, q := &memoryPage{bytes: b.goal(retiredStage)}, &memoryPage{bytes: 64 << 10}
		for _, page := range []*memoryPage{p, q} {
			page.share.add(b, activeStage, page.bytes, 1)
		}
		b.commit(activeStage)
		require.True(t, b.pinReadPage(p))
		for range 12 {
			for range 10 {
				require.False(t, b.pinReadPage(q))
			}
			b.adjust(b.lastTick.Add(quotaPeriod), 0, false, false)
			require.Zero(t, b.samples[retiredStage].grown)
			checkQuotaLedger(t, b)
		}
		s.unpinReadPage(p)
		require.True(t, b.pinReadPage(q))
		s.unpinReadPage(q)
		checkQuotaLedger(t, b)
	})
}

// Rounded pairs of Frozen/Part ages (ms) from the 2,000-Point service
// workload, one value per second. Interpolate only the age input. The
// 64 KiB target pressure below is synthetic, with real Part releases.
func TestQuotaGrowingPartBacklog(t *testing.T) {
	o, err := (StoreOptions{MemoryBytes: 5153960755, DecodeBytes: 256 << 20, WriteQueueBytes: 256 << 20, QueryCachePercent: 10}).resolve(detectLimits())
	require.NoError(t, err)
	b := newLedger(o)
	c := &headPage{}
	p := &memoryPart{}
	s := Store{budget: b, parts: []*memoryPartState{{part: p}}}
	s.ready.add(c)
	start := b.goals
	ages := [][2]int{
		{1095, 1764},
		{1476, 1959},
		{1564, 2181},
		{1956, 2506},
		{2249, 2768},
		{2356, 3008},
		{2445, 3378},
		{2736, 3560},
		{3156, 3779},
		{3309, 4101},
		{3828, 4340},
		{4160, 4587},
		{4518, 4909},
		{5223, 5266},
		{5495, 5680},
		{5928, 5967},
		{6253, 6315},
		{6552, 6625},
		{6822, 6864},
		{6994, 7017},
		{7182, 7211},
		{7349, 7369},
		{7412, 7552},
	}
	for i, pair := range ages[1:] {
		for j := 1; j <= 4; j++ {
			now := b.lastTick.Add(quotaPeriod)
			age := func(k int) time.Duration { return time.Duration((4-j)*ages[i][k]+j*pair[k]) * time.Millisecond / 4 }
			c.readyAt = now.Add(-age(0))
			p.oldest = now.Add(-age(1))
			require.True(t, b.take(partStage, 64<<10))
			require.True(t, b.take(partStage, -64<<10))
			for range 16 {
				require.False(t, b.permit(frozenStage, b.goal(frozenStage)+(64<<10), false))
			}
			s.adjustQuotas(now)
			checkQuotaLedger(t, b)
		}
	}
	t.Logf("88 windows: Frozen grown=%d rolled=%d, D=%d P=%d", b.samples[frozenStage].grown, b.samples[frozenStage].rolled, b.goal(decodeStage), b.goal(partStage))
	require.Zero(t, b.samples[frozenStage].grown)
	require.Equal(t, start, b.goals)
	s.parts = nil
	for range 2 {
		for range 16 {
			require.False(t, b.permit(frozenStage, b.goal(frozenStage)+(64<<10), false))
		}
		s.adjustQuotas(b.lastTick.Add(quotaPeriod))
	}
	require.Greater(t, b.goal(frozenStage), start[frozenStage])
	checkQuotaLedger(t, b)
}

func TestQuotaFailedTrialDoesNotOscillate(t *testing.T) {
	o, err := (StoreOptions{MemoryBytes: 256 << 20}).resolve(detectLimits())
	require.NoError(t, err)
	b := newLedger(o)
	press := func() {
		for range 12 {
			require.False(t, b.permit(queueStage, b.goal(queueStage)+(1<<20), false))
		}
		b.adjust(b.lastTick.Add(quotaPeriod), 0, false, false)
		checkQuotaLedger(t, b)
	}
	for range 48 {
		press()
	}
	t.Logf("48 windows: Q grown=%d rolled=%d D=%d", b.samples[queueStage].grown, b.samples[queueStage].rolled, b.goal(decodeStage))
	require.Equal(t, uint64(1<<20), b.samples[queueStage].rolled)
	require.Equal(t, 12<<20, b.goal(decodeStage))
	for range 4 {
		b.adjust(b.lastTick.Add(quotaPeriod), 0, false, false)
	}
	press()
	press()
	require.Equal(t, uint64(2<<20), b.samples[queueStage].grown)
}

// Force only the target check of one stage to fail while there is ample
// global space. Re-run the identical admission after the grant, then allow
// another eligible stage to claim capacity. This is a ledger/controller
// contract test, not a simulation of each producer's workload.
func TestQuotaEachElasticStage(t *testing.T) {
	o, err := (StoreOptions{
		MemoryBytes: 1 << 30, DecodeBytes: 256 << 20, WriteQueueBytes: 256 << 20, QueryCachePercent: 10,
	}).resolve(detectLimits())
	require.NoError(t, err)
	for st := stage(1); st < recoveryStage; st++ {
		t.Run(stageNames[st], func(t *testing.T) {
			b := newLedger(o)
			tick := func() {
				b.adjust(b.lastTick.Add(quotaPeriod), 0, false, false)
				checkQuotaLedger(t, b)
			}
			if st == bufferStage {
				// Only the physical WAL pool may add or retire encoders.
				require.Equal(t, b.floor[st], b.goal(st))
				for range 15 {
					require.False(t, b.takeNew(st, 1))
					tick()
				}
				require.Zero(t, b.samples[st].grown+b.samples[st].shrunk)
				return
			}
			add := 64 << 10
			if st == workStage {
				b.setBlockCount(st, b.samples[st].blocks.minimum, false)
				add = o.FlushWorkBytes
				require.True(t, b.acquireWork(add, true))
			}
			start := b.goal(st)
			require.LessOrEqual(t, start+add, b.accounts[st].limit)
			n := start + add - b.accounts[st].used()
			acquire := func() bool {
				if st == workStage {
					return b.acquireWork(n, false)
				}
				return b.takeNew(st, n)
			}
			for i := range 2 {
				if st == retiredStage {
					require.True(t, b.takeNew(st, 1024))
					require.True(t, b.take(st, -1024))
				}
				for range 40 {
					require.False(t, acquire())
				}
				tick()
				if i == 0 {
					require.Equal(t, start, b.goal(st))
				}
			}
			granted := b.goal(st)
			require.Equal(t, start+add, granted)
			require.Equal(t, add/b.blockSize(st), b.samples[st].trialBlocks)
			require.True(t, acquire())
			require.Equal(t, granted, b.accounts[st].used())
			checkQuotaLedger(t, b)
			if st == workStage {
				b.releaseWork(2 * add)
			} else {
				require.True(t, b.take(st, -n))
			}
			for range 12 {
				tick()
			}
			require.Equal(t, granted, b.goal(st))
			other := queueStage
			if other == st {
				other = partStage
			}
			for range 2 {
				for range 12 {
					require.False(t, b.permit(other, b.goal(other)+(64<<10), false))
				}
				tick()
			}
			require.Less(t, b.goal(st), granted)
			require.GreaterOrEqual(t, b.goal(st), b.floor[st])
			require.Positive(t, b.samples[other].grown)
			require.Zero(t, b.samples[st].rolled)
			t.Logf("stage=%s minimum=%d initial=%d expanded=%d returned_to=%d", stageNames[st], b.floor[st], start, granted, b.goal(st))
		})
	}
}

// A queue trial makes the same requests fit. The WAL is healthy, but a
// slower durable publication farther downstream can erase that local gain.
func TestQuotaTrialTracksFlushBacklog(t *testing.T) {
	for _, tc := range []struct {
		name     string
		initial  time.Duration
		ages     [4]time.Duration
		rollback bool
	}{
		{"stall", 0, [4]time.Duration{40, 120, 210, 300}, true},
		{"stable", 290, [4]time.Duration{260, 270, 280, 300}, false},
		{"spike", 0, [4]time.Duration{20, 10, 5, 300}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o, err := (StoreOptions{MemoryBytes: 256 << 20, Durability: "wal"}).resolve(detectLimits())
			require.NoError(t, err)
			b := newLedger(o)
			s := Store{budget: b}
			batch := &flushBatch{}
			s.flush.queue = []*flushBatch{batch}
			start := b.goal(queueStage)
			window := func(age time.Duration, fits bool) {
				now := b.lastTick.Add(quotaPeriod)
				batch.started = now.Add(-age * time.Millisecond)
				for range 16 {
					require.Equal(t, fits, b.permit(queueStage, start+(1<<20), false))
				}
				s.adjustQuotas(now)
				checkQuotaLedger(t, b)
			}
			window(tc.initial, false)
			window(tc.initial, false)
			require.Equal(t, start+(1<<20), b.goal(queueStage))
			for _, age := range tc.ages {
				window(age, true)
			}
			want := start + (1 << 20)
			if tc.rollback {
				want = start
			}
			t.Logf("queue target %d -> %d -> %d, rolled back %d", start, start+(1<<20), b.goal(queueStage), b.samples[queueStage].rolled)
			require.Equal(t, want, b.goal(queueStage))
		})
	}
}

func TestQuotaFlushBetweenTicks(t *testing.T) {
	b := newLedger(testOptions("wal"))
	s := Store{budget: b, storage: &chunkDisk{}}
	group := []*flushBatch{{started: time.Now().Add(-90 * time.Millisecond)}}
	s.flush.queue = slices.Clone(group)
	s.finishFlush(maintenanceResult{job: &maintenanceJob{kind: publishParts, group: group}})
	require.Empty(t, s.flush.queue)
	s.adjustQuotas(b.lastTick.Add(quotaPeriod))
	require.GreaterOrEqual(t, b.samples[workStage].lastAge, 90*time.Millisecond)
	s.adjustQuotas(b.lastTick.Add(quotaPeriod))
	require.Zero(t, b.samples[workStage].lastAge)
	checkQuotaLedger(t, b)
}

func TestQuotaFragmentFitsCompletePages(t *testing.T) {
	o, err := (StoreOptions{MemoryBytes: 256 << 20, InputFragmentBytes: 1 << 20}).resolve(detectLimits())
	require.NoError(t, err)
	const width = memoryPointPageRows
	for _, limiting := range []string{"queue", "global"} {
		t.Run(limiting, func(t *testing.T) {
			b := newLedger(o)
			s := &Store{budget: b, opts: o, definitions: make(map[string]*definition), summaries: make(map[string]*seriesSummary)}
			s.summaries["s"] = &seriesSummary{seriesIndex: seriesIndex{name: "s"}}
			rows := make([]Record, 4*width)
			for i := range rows {
				rows[i] = testPoint("s", int64(i), 1)
			}
			require.NoError(t, packPointRows(rows, o, nil))
			require.NoError(t, s.prepareInput(rows, nil))
			total, _, _ := s.fragment(rows)
			require.Equal(t, len(rows), total)
			batch, err := s.beginRequest(rows, nil)
			require.NoError(t, err)
			_, three, _ := s.fragment(rows[:3*width])
			room := three + 3*width*queuePlanBytes - 1
			var held int
			if limiting == "queue" {
				held = b.goal(queueStage) - room
				require.True(t, b.take(queueStage, held))
			} else {
				// The queue already owns its floor in this transaction.
				held = b.floor[queueStage]
				require.True(t, b.take(queueStage, held))
				for _, stage := range []stage{decodeStage, activeStage, partStage, metadataStage} {
					n := min(b.room(stage), b.free()-room+b.gap(stage))
					require.True(t, b.take(stage, n))
				}
				require.Equal(t, room, b.free())
			}
			got, err := s.transferFragment(t.Context(), batch, rows, nil)
			require.NoError(t, err)
			t.Logf("with one byte short of three pages, admitted %d of %d rows", got, len(rows))
			require.Equal(t, 2*width, got)
			checkQuotaLedger(t, b)
			s.endInput(batch, nil)
			s.complete(takeInputRows(&s.input, s.input.count), nil)
			require.NoError(t, <-batch.done)
			b.dropBlocks()
			require.Equal(t, held, b.accounts[queueStage].used())
			checkQuotaLedger(t, b)
		})
	}
}

func TestQuotaWholeBlocks(t *testing.T) {
	// All three limits have different remainders. At no point may a
	// partial block cross the floor, the cap, or the ordinary free budget.
	const (
		mb    = 1 << 20
		start = 8 * (mb + 37)
		floor = 2*mb + 33333
		limit = start + 2*quotaBlockBytes + quotaBlockBytes/2
	)
	o, err := (StoreOptions{
		MemoryBytes:     256 * (mb + 37),
		WriteQueueBytes: limit,
		StageQuotas:     map[string]StageQuota{"write-queue": {MinBytes: floor}},
	}).resolve(detectLimits())
	require.NoError(t, err)
	for _, policy := range []string{"adaptive", "fixed"} {
		t.Run(policy, func(t *testing.T) {
			cfg := o
			cfg.MemoryPolicy = policy
			b := newLedger(cfg)
			const st = queueStage
			u, base, initial := b.blockSize(st), b.blockBase(st), b.blockCount(st)
			require.Equal(t, quotaBlockBytes, u)
			require.Equal(t, start%u, base)
			require.Equal(t, start, b.goal(st))
			tick := func() {
				b.adjust(b.lastTick.Add(quotaPeriod), 0, false, false)
				require.Equal(t, u, b.blockSize(st))
				require.Equal(t, base, b.blockBase(st))
				checkQuotaLedger(t, b)
			}
			for range 2 {
				for range 16 {
					require.False(t, b.permit(st, start+u+1, false))
				}
				tick()
			}
			add := 2
			if policy == "fixed" {
				add = 0
			}
			require.Equal(t, initial+add, b.blockCount(st))
			require.Equal(t, start+add*u, b.goal(st))
			for range 4 {
				for range 16 {
					require.Equal(t, policy == "adaptive", b.permit(st, start+u+1, false))
				}
				tick()
			}
			// Half a block remains below H in the adaptive case.
			for range 3 {
				for range 16 {
					require.False(t, b.permit(st, limit, false))
				}
				tick()
			}
			require.Equal(t, initial+add, b.blockCount(st))
			for range idleReturnWindows - 1 {
				tick()
			}
			require.Equal(t, initial+add, b.blockCount(st))
			tick()
			require.Equal(t, initial, b.blockCount(st))
			// A competing stage may ask for every unused block. Keep
			// the last block spanning the non-aligned minimum.
			if policy == "adaptive" {
				for range 64 {
					b.reclaimTarget(st, start)
					tick()
					require.GreaterOrEqual(t, b.goal(st), floor)
				}
				require.Less(t, b.goal(st), floor+u)
			}
			t.Logf("size=%d base=%d floor=%d initial=%d peak=%d idle=%d after_lending=%d", u, base, floor, initial, initial+add, initial, b.blockCount(st))
		})
	}
}

func TestQuotaBlockRollbackKeepsOwner(t *testing.T) {
	o, err := (StoreOptions{MemoryBytes: 256 << 20}).resolve(detectLimits())
	require.NoError(t, err)
	b := newLedger(o)
	const st = queueStage
	start := b.goal(st)
	u := b.blockSize(st)
	press := func(n int) {
		for range 16 {
			require.False(t, b.permit(st, n, false))
		}
		b.adjust(b.lastTick.Add(quotaPeriod), 0, false, false)
		checkQuotaLedger(t, b)
	}
	for range 2 {
		press(start + 1)
	}
	require.Equal(t, start+u, b.goal(st))
	require.True(t, b.takeNew(st, start+u))
	before := b.charge()
	for range 4 {
		press(1)
	}
	require.Equal(t, start, b.goal(st))
	require.Equal(t, start+u, b.accounts[st].used())
	require.Equal(t, before, b.charge())
	require.EqualValues(t, u, b.samples[st].rolled)
	require.False(t, b.permit(st, 1, false))
	require.True(t, b.take(st, -start-u))
	checkQuotaLedger(t, b)
}

func TestQuotaBlockPhysicalHeadroom(t *testing.T) {
	o, err := (StoreOptions{MemoryBytes: 256 << 20}).resolve(detectLimits())
	require.NoError(t, err)
	b := newLedger(o)
	const st = queueStage
	saturateOtherStages(t, b, st)
	start := b.goal(st)
	u := b.blockSize(st)
	require.True(t, b.take(decodeStage, -(u-1)))
	require.Equal(t, u-1, b.free())
	press := func() {
		for range 16 {
			require.False(t, b.permit(st, start+1, false))
		}
		b.adjust(b.lastTick.Add(quotaPeriod), 0, false, false)
		checkQuotaLedger(t, b)
	}
	press()
	press()
	require.Equal(t, start, b.goal(st))
	require.Zero(t, b.samples[st].pendingBlocks)
	require.True(t, b.take(decodeStage, -1))
	press()
	require.Equal(t, start+u, b.goal(st))
}

func TestQuotaBuildReturnsBlocks(t *testing.T) {
	o, err := (StoreOptions{MemoryBytes: 256 << 20}).resolve(detectLimits())
	require.NoError(t, err)
	b := newLedger(o)
	initial := b.buildBlocks
	for i := range 2 {
		b.buildCount, b.truncated = 8, 8
		b.adjust(b.lastTick.Add(quotaPeriod), time.Duration(i+1)*time.Second, false, true)
	}
	require.Equal(t, initial+16, b.buildBlocks)
	require.Equal(t, b.buildBlocks*quotaBlockBytes, b.buildLimit)
	for range 4 + idleReturnWindows {
		b.adjust(b.lastTick.Add(quotaPeriod), 0, false, true)
		checkQuotaLedger(t, b)
	}
	require.Equal(t, initial, b.buildBlocks)
	require.Equal(t, o.BuildWorkBytes, b.buildLimit)
}

func TestQuotaRescaledFlushBlockAlignment(t *testing.T) {
	o, err := (StoreOptions{MemoryBytes: 64 << 20}).resolve(detectLimits())
	require.NoError(t, err)
	second := o.minWork() + o.FlushWorkBytes
	for _, recovering := range []bool{false, true} {
		b := newRecoveryLedger(o)
		if recovering {
			// A restored dictionary consumes part of the initial goals.
			b.private(metadataStage, 2<<20)
			b.commit(metadataStage)
		}
		b.online()
		if !recovering {
			require.Equal(t, o.StageBudgets()["background"].Initial, b.goal(workStage))
		}
		g := b.goal(workStage)
		require.Less(t, g, second)
		require.Zero(t, (second-g)%b.blockSize(workStage))
		require.True(t, b.acquireWork(o.FlushWorkBytes, true))
		for range 80 {
			for range 10 {
				require.False(t, b.acquireWork(o.FlushWorkBytes, true))
			}
			b.adjust(b.lastTick.Add(quotaPeriod), 0, false, false)
			checkQuotaLedger(t, b)
			if b.goal(workStage) == second {
				break
			}
		}
		t.Logf("recovery=%t initial=%d expanded=%d complete=%d", recovering, g, b.goal(workStage), second)
		require.True(t, b.acquireWork(o.FlushWorkBytes, true))
		b.releaseWork(2 * o.FlushWorkBytes)
	}
}

// A smaller allowance limits how many pages can be resident. It must not
// independently change either a new buffer's seal size or the build trigger.
func TestQuotaBlockCountKeepsPageTargets(t *testing.T) {
	o, err := (StoreOptions{MemoryBytes: 256 << 20}).resolve(detectLimits())
	require.NoError(t, err)
	now := time.Now()
	b := newLedger(o)
	s := &Store{opts: o, budget: b, locations: make(map[uint64]*headPage)}
	for _, st := range []stage{activeStage, partStage} {
		q := b.samples[st].blocks
		require.Greater(t, q.initial/2, q.minimum)
		b.setBlockCount(st, q.initial/2, false)
	}
	rows := []Record{testPoint("single", 1, 0)}
	require.NoError(t, packPointRows(rows, o, nil))
	page := preparePages(1, rows, []*item{{fresh: true, summary: &seriesSummary{}}})[0]
	s.attachPage(page, now, rows)
	require.Equal(t, o.ActiveBufferBytes, s.currentBuffer.target)
	s.ready.add(&headPage{born: now})
	s.readySince, s.readyBytes = now, o.MemoryPartTargetBytes-1
	require.False(t, s.wantHeadBuild(false, now))
	s.readyBytes++
	require.True(t, s.wantHeadBuild(false, now))
	t.Logf("at half the startup block grants, active seal=%d part target=%d", s.currentBuffer.target, s.readyBytes)
}
