// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"time"
	"unsafe"
)

const (
	quotaPeriod       = 250 * time.Millisecond
	quotaBlockBytes   = 64 << 10
	idleReturnWindows = 16
)

// Only the coordinator changes targets. Observations and a complete version
// of all target changes share the ledger lock with admission.
type quotaController struct {
	goals                                                 [stageCount]int
	samples                                               [stageCount]quotaSample
	fixed, reclaiming, walStalled                         bool
	definitionPressure                                    bool
	healthy                                               int
	lastTick                                              time.Time
	version, window                                       uint64
	installCap, replayFloor, flushSlot                    int
	buildLimit, buildTrialBlocks, buildAge, buildCooldown int
	buildBlocks, initialBuildBlocks, buildIdle            int
	buildCount, truncated, buildHot                       int
	lastFrozen, buildBaseline                             time.Duration
}

type quotaSample struct {
	attempts, blocked, global, hard                         uint64
	grown, shrunk, rolled, bypass                           uint64
	waitTotal                                               time.Duration
	denied, tried, missing, peak, last, releases            int
	waiters                                                 int
	since, oldest                                           time.Time
	busy                                                    time.Duration
	age, lastAge                                            time.Duration
	downAge                                                 [stageCount]time.Duration
	hot, idle, rising, noProgress, cooldown, quiet, starved int
	recent                                                  [4]int
	blocks                                                  quotaBlocks
	pendingBlocks, trialBlocks, observed, retryQuiet        int
	prev, baseline, result                                  quotaWindow
}

type quotaWindow struct {
	attempts, denied int
	wait, age        time.Duration
}

func (w quotaWindow) plus(v quotaWindow) quotaWindow {
	return quotaWindow{w.attempts + v.attempts, w.denied + v.denied, w.wait + v.wait, max(w.age, v.age)}
}

func (b *ledger) configure(o StoreOptions) {
	b.goals = o.goals
	b.fixed = o.MemoryPolicy == "fixed"
	b.installCap = o.InstallReserveBytes
	b.flushSlot = o.FlushWorkBytes
	b.replayFloor = o.floors[recoveryStage]
	b.buildLimit = o.BuildWorkBytes
	b.initialBuildBlocks = o.BuildWorkBytes / quotaBlockBytes
	b.buildBlocks = b.initialBuildBlocks
	b.lastTick = time.Now()
}

// Include non-evictable definitions reconstructed at open in the initial
// allocation. Only surplus over each stage's minimum may be redistributed.
func (b *ledger) rebalanceInitial() {
	remaining := b.limit - b.progress - b.install
	b.goals[recoveryStage] = 0
	var base [stageCount]int
	var wants int
	for s := stage(1); s < stageCount; s++ {
		base[s] = max(b.floor[s], b.accounts[s].used())
		remaining -= base[s]
		b.goals[s] = max(base[s], b.goals[s])
		wants += b.goals[s] - base[s]
	}
	if remaining < 0 {
		panic("insufficient Geo memory after preflight")
	}
	if wants > remaining {
		for s := stage(1); s < stageCount; s++ {
			b.goals[s] = base[s] + targetShare(b.goals[s]-base[s], remaining, wants)
		}
		b.goals[workStage] = alignFlushGoal(b.goals[workStage], base[workStage], min(b.accounts[workStage].limit, b.minimumWork+b.flushSlot))
	}
	b.initQuotaBlocks()
	b.lastTick = time.Now()
}

func (b *ledger) goal(s stage) int {
	if b.recovering {
		return b.accounts[s].limit
	}
	return b.goals[s]
}

func (b *ledger) observeUse(s stage, n int) {
	a := &b.samples[s]
	a.peak = max(a.peak, n)
	if a.last > n {
		a.releases++
	}
	a.last = n
}

// Compare ordinary demand with its soft target. A spatial index already
// has a separate cap and is charged to the physical metadata balance.
// Counting it against this target as well can stall the second receipt
// and evict the incoming label dictionary on every batch. Hard limits,
// replay room, and receipt guarantees always use the full balance.
func (b *ledger) targetExcess(s stage, used int) int {
	if s == metadataStage {
		used -= b.spatialBytes
	}
	return used - b.goal(s)
}

// Check only the local target when the global effect is determined by a
// compound transaction (a transfer or a new reader). Never change a hard
// limit, even for the first indivisible item.
func (b *ledger) allow(s stage, used, n int, solo bool) bool {
	a := &b.samples[s]
	a.attempts++
	a.tried++
	if n > b.accounts[s].limit-used {
		a.hard++
		return false
	}
	if need := b.targetExcess(s, used+n); need > 0 {
		if solo && b.progressUsed+b.installUsed == 0 {
			a.bypass++
			return true
		}
		a.denied++
		a.blocked++
		a.missing = max(a.missing, need)
		return false
	}
	return true
}

func (b *ledger) permit(s stage, n int, solo bool) bool {
	return b.allow(s, b.accounts[s].used(), n, solo)
}

func (b *ledger) canGrow(s stage, n int) bool {
	if n > b.room(s) && n <= b.accounts[s].left() {
		b.samples[s].global++
		return false
	}
	return b.permit(s, n, false)
}

// Enter only for a target-byte wait, never for concurrency or I/O. The
// interval union is measured even if waiters overlap or cross a tick.
func (b *ledger) beginWait(s stage, now time.Time) {
	a := &b.samples[s]
	if a.waiters == 0 {
		a.since = now
		a.oldest = now
	}
	a.waiters++
}

func (a *quotaSample) split(now time.Time) {
	if a.waiters > 0 {
		d := max(0, now.Sub(a.since))
		a.busy += d
		a.waitTotal += d
		a.since = now
		a.age = max(a.age, now.Sub(a.oldest))
	}
}

func (b *ledger) endWait(s stage) {
	if s == noStage {
		return
	}
	b.mu.Lock()
	a := &b.samples[s]
	a.split(time.Now())
	a.waiters--
	b.mu.Unlock()
}

func (s *Store) adjustQuotas(now time.Time) {
	b := s.budget
	if now.Sub(b.lastTick) < quotaPeriod {
		return
	}
	var frozen time.Duration
	if c := s.ready.first; c != nil {
		frozen = now.Sub(c.readyAt)
	}
	// The coordinator owns these queues. Include parts which are
	// already dispatched but not yet durably published. A release of
	// newer work cannot establish progress on an aging backlog.
	var partAge, flushAge time.Duration
	if s.ready.first != nil || len(s.flush.queue) > 0 {
		for _, p := range s.parts {
			partAge = max(partAge, now.Sub(p.part.oldest))
		}
	}
	for _, batch := range s.flush.queue {
		flushAge = max(flushAge, now.Sub(batch.started))
	}
	b.mu.Lock()
	b.samples[partStage].age = partAge
	// A whole flush may start and finish between two adjustment ticks.
	b.samples[workStage].age = max(b.samples[workStage].age, flushAge)
	// A full first WAL slot without a publication cannot be cured by
	// buffering more writes, even when another lane has completed work.
	b.walStalled = false
	if p := s.pipeline; p != nil && p.count > 0 {
		b.walStalled = now.Sub(p.at(0).dispatched) >= 2*quotaPeriod
	}
	changed := b.adjust(now, frozen, s.draining || s.maintenanceFailed, s.opts.autoBuildWork)
	b.mu.Unlock()
	s.trimWALBlocks(now)
	if changed {
		s.mu.Lock()
		s.wakeAdmission()
		s.mu.Unlock()
	}
}

func (a *quotaSample) reset(used int) {
	a.peak = used
	a.tried, a.denied, a.releases = 0, 0, 0
	if a.waiters == 0 {
		a.missing = 0
	}
	a.busy, a.age = 0, 0
}

// Admission and age are both normalized to complete windows. A rise in
// downstream age suppresses growth even when the producer is starved.
var downstream = [stageCount]stage{
	decodeStage: queueStage, queueStage: inflightStage, inflightStage: activeStage,
	activeStage: frozenStage, frozenStage: partStage, partStage: workStage,
}

func (b *ledger) successor(s stage) stage {
	if s == queueStage && b.accounts[inflightStage].limit == 0 {
		return activeStage
	}
	return downstream[s]
}

func (b *ledger) downstreamOK(s stage) bool {
	if s == decodeStage || s == queueStage || s == inflightStage {
		if b.walStalled || b.samples[inflightStage].noProgress >= 2 {
			return false
		}
	}
	for d := b.successor(s); d != noStage; d = b.successor(d) {
		a := &b.samples[d]
		if a.rising >= 2 || a.hot >= 2 || a.noProgress >= 1 && (d == inflightStage || d == queueStage || d == workStage || d == partStage && a.age > 0) {
			return false
		}
	}
	return true
}

// Compare each stage with its own pre-trial age. A healthy WAL can hide
// a stalled publication, and the normal ages of the two differ widely.
func (b *ledger) downstreamWorse(s stage) bool {
	for d := b.successor(s); d != noStage; d = b.successor(d) {
		a := &b.samples[d]
		if a.rising >= 2 && a.age-b.samples[s].downAge[d] >= quotaPeriod {
			return true
		}
	}
	return false
}

// Publish the byte projection of a block allocation to the admission
// ledger. Only the block controllers (including the WAL pool) call this.
func (b *ledger) setGoal(s stage, n int, rollback bool) {
	a := &b.samples[s]
	v := b.goals[s]
	n = max(b.floor[s], min(n, b.accounts[s].limit))
	if v == n {
		return
	}
	switch {
	case v < n:
		a.grown += uint64(n - v)
	case rollback:
		a.rolled += uint64(v - n)
	default:
		a.shrunk += uint64(v - n)
	}
	b.goals[s] = n
	b.version++
}

func (a *quotaSample) monitor(w quotaWindow) bool {
	if a.trialBlocks == 0 {
		return false
	}
	a.observed++
	if a.observed > 2 {
		a.result = a.result.plus(w)
	}
	if a.observed < 4 {
		return false
	}
	before, after := a.baseline, a.result
	if before.attempts > 0 && 5*absDiff(before.attempts, after.attempts) > before.attempts {
		a.cooldown = 8
		return false
	}
	// Non-sleeping stages (such as cache bypasses and truncated WAL
	// prefixes) must reduce the fraction of affected admissions.
	if before.wait == 0 && before.age == 0 && before.denied > 0 {
		return float64(after.denied)/float64(max(1, after.attempts)) > .9*float64(before.denied)/float64(max(1, before.attempts))
	}
	return !(before.wait > 0 && float64(after.wait)/float64(max(1, after.attempts)) <= .9*float64(before.wait)/float64(max(1, before.attempts)) ||
		before.age > 0 && float64(after.age) <= .9*float64(before.age))
}

func absDiff(x, y int) int { return max(x-y, y-x) }

// Limit state to fixed arrays, including in the no-load/clock-gap path.
func (b *ledger) adjust(now time.Time, frozen time.Duration, stopping, autoBuild bool) bool {
	elapsed := now.Sub(b.lastTick)
	if elapsed < quotaPeriod {
		return false
	}
	b.lastTick = now
	old := b.version
	free := b.free()
	emergency := free < 0 || b.pressureWaiters > 0
	switch {
	case emergency || free < b.limit/10:
		b.reclaiming = true
		b.healthy = 0
	case free > b.limit/5:
		b.healthy++
		if b.healthy >= 4 {
			b.reclaiming = false
		}
	default:
		b.healthy = 0
	}
	if emergency {
		b.dropScratch()
		if !b.fixed {
			b.setBlockCount(cacheStage, b.samples[cacheStage].blocks.minimum, false)
			b.samples[cacheStage].trialBlocks = 0
		}
		b.reclaimRecent(b.limit)
	}
	var frames [stageCount]quotaWindow
	var wants [stageCount]bool
	b.samples[frozenStage].age = max(frozen, b.samples[frozenStage].age)
	gap := elapsed > 2*quotaPeriod
	writing := false
	for s := stage(1); s < stageCount; s++ {
		a := &b.samples[s]
		a.split(now)
		frames[s] = quotaWindow{a.tried, a.denied, a.busy, a.age}
		a.recent[b.window%4] = a.peak
		a.quiet = max(0, a.quiet-1)
		a.cooldown = max(0, a.cooldown-1)
		if a.age > a.lastAge {
			a.rising++
		} else {
			a.rising = 0
		}
		if a.releases == 0 && a.last > b.baselineUse(s) {
			a.noProgress++
		} else {
			a.noProgress = 0
		}
		if a.denied == 0 && a.waiters == 0 && a.peak < b.goal(s)/2 {
			a.idle++
		} else {
			a.idle = 0
		}
		if s != cacheStage && (a.denied != 0 || a.waiters != 0) {
			writing = true
		}
		hot := a.missing > 0 && (a.busy >= elapsed/10 || a.tried >= 8 && a.denied*20 >= a.tried)
		if s == cacheStage {
			hot = a.denied >= 32
		}
		// An atomic set of definitions can fail even when thousands
		// of individual keys fit. Count that pressure once per window.
		if s == metadataStage && b.definitionPressure {
			hot = true
			b.definitionPressure = false
		}
		// Do not retry a rejected trial on the same unbroken burst.
		// Require two quiet windows as well as the time cooldown.
		if a.retryQuiet > 0 {
			if hot || gap {
				a.retryQuiet = 2
			} else {
				a.retryQuiet--
			}
		}
		if hot && !gap {
			a.hot++
		} else {
			a.hot = 0
		}
		if gap {
			a.idle = 0
			a.rising = 0
			a.noProgress = 0
			a.observed = 0
			a.result = quotaWindow{}
		}
		wants[s] = a.hot >= 2 && a.cooldown == 0 && a.retryQuiet == 0 && (s != retiredStage || a.releases > 0) && a.trialBlocks == 0 && a.blocks.count < a.blocks.maximum
	}
	b.window++
	if !b.fixed && !stopping && !gap {
		for s := stage(1); s < recoveryStage; s++ {
			a := &b.samples[s]
			if a.trialBlocks != 0 {
				if a.monitor(frames[s]) || a.observed >= 4 && b.downstreamWorse(s) {
					b.setBlockCount(s, a.blocks.count-a.trialBlocks, true)
					a.cooldown = 8
					a.retryQuiet = 2
				}
				if a.observed >= 4 {
					a.trialBlocks = 0
				}
			}
			if !wants[s] || !b.downstreamOK(s) || emergency || s == cacheStage && (writing || b.reclaiming) {
				wants[s] = false
				a.pendingBlocks = 0
				a.starved = 0
			}
		}
		if !emergency {
			b.distribute(wants, frames)
		}
		if autoBuild {
			b.adjustBuild(frozen, emergency || b.samples[partStage].rising >= 2 || b.samples[workStage].rising >= 2)
		}
	}
	for s := stage(1); s < stageCount; s++ {
		a := &b.samples[s]
		a.prev = frames[s]
		a.lastAge = a.age
		a.reset(b.accounts[s].used())
		if gap || stopping {
			a.pendingBlocks = 0
		}
	}
	b.lastFrozen = frozen
	b.truncated, b.buildCount = 0, 0
	b.trimColumnBlocks()
	if b.indexes.bytes > b.goal(partStage)/8 || b.window-b.indexes.window >= 4 {
		b.dropIndexes()
	}
	if b.wires.bytes > b.goal(decodeStage)/16 || b.blocks.bytes > b.goal(queueStage)/16 {
		b.dropScratch()
	}
	if old != b.version && b.space != nil {
		close(b.space)
		b.space = nil
	}
	return old != b.version
}

func (b *ledger) baselineUse(s stage) int {
	if s == workStage {
		return b.minimumWork - b.flushSlot
	}
	if s == queueStage {
		return b.blocks.bytes
	}
	if s == partStage {
		return b.indexes.bytes
	}
	return 0
}

// Count control records in the fixed metadata budget.
const _ = uint(quotaControlBytes - int(unsafe.Sizeof(quotaController{})))

// Allocate downstream first. Pending units consume only target headroom,
// never physical credit. Recheck the whole amount when an item can start.
func (b *ledger) distribute(wants [stageCount]bool, frames [stageCount]quotaWindow) {
	available := b.targetRoom()
	physical := max(0, b.free())
	step := min(64<<20, b.limit/32)
	order := [...]stage{workStage, partStage, frozenStage, activeStage, inflightStage, queueStage, decodeStage, metadataStage, retiredStage, cacheStage}
	donors := [...]stage{cacheStage, decodeStage, queueStage, inflightStage, activeStage, frozenStage, partStage, workStage, retiredStage, metadataStage}
	granted := false
	// Promote feasible candidates that have waited four full windows.
	for _, aged := range [...]bool{true, false} {
		for _, s := range order {
			a := &b.samples[s]
			if !wants[s] || (a.starved >= 4) != aged {
				continue
			}
			wants[s] = false
			q := a.blocks
			need := min(q.maximum-q.count, q.cover(a.missing))
			stepBlocks := min(max(1, q.count/4), (32<<20)/q.size)
			if s == workStage && a.missing <= b.flushSlot {
				// Accumulate enough whole blocks to start this flush.
				stepBlocks = need
			}
			delta := min(max(0, need-a.pendingBlocks), stepBlocks, step/q.size, physical/q.size)
			if delta*q.size > available {
				for _, d := range donors {
					available += b.reclaimTarget(d, delta*q.size-available)
					if available >= delta*q.size {
						break
					}
				}
			}
			delta = max(0, min(delta, available/q.size))
			step -= delta * q.size
			available -= delta * q.size
			a.pendingBlocks = min(need, a.pendingBlocks+delta)
			if a.pendingBlocks == 0 || a.pendingBytes() > physical || a.pendingBlocks < need && (s == workStage || a.last == 0) {
				a.starved++
				continue
			}
			physical -= a.pendingBytes()
			a.trialBlocks = a.pendingBlocks
			a.baseline = a.prev.plus(frames[s])
			for d := b.successor(s); d != noStage; d = b.successor(d) {
				a.downAge[d] = b.samples[d].age
			}
			a.result = quotaWindow{}
			a.pendingBlocks, a.observed, a.starved = 0, 0, 0
			b.setBlockCount(s, q.count+a.trialBlocks, false)
			granted = granted || s != cacheStage
		}
	}
	// A denied or cooling candidate is not a recipient. In particular,
	// do not shrink idle producers every tick for a stalled downstream.
	for _, s := range donors {
		a := &b.samples[s]
		if b.reclaiming || granted {
			b.reclaimTarget(s, b.goal(s))
		} else if a.idle >= idleReturnWindows && a.blocks.count > a.blocks.initial {
			// A burst ended without a competing request. Return only
			// the extra blocks, keeping the startup allocation warm.
			b.reclaimTarget(s, (a.blocks.count-a.blocks.initial)*a.blocks.size)
		}
	}
}

func (b *ledger) adjustBuild(frozen time.Duration, emergency bool) {
	if b.buildCooldown > 0 {
		b.buildCooldown--
	}
	if b.buildTrialBlocks > 0 {
		b.buildAge++
		if b.buildAge >= 4 {
			if frozen > b.buildBaseline-b.buildBaseline/10 || emergency {
				b.setBuildBlocks(b.buildBlocks - b.buildTrialBlocks)
				b.buildCooldown = 8
				b.version++
			}
			b.buildTrialBlocks = 0
		}
		return
	}
	if !emergency && b.buildCount >= 8 && b.truncated*2 >= b.buildCount && frozen > b.lastFrozen {
		b.buildHot++
	} else {
		b.buildHot = 0
	}
	if b.buildCount == 0 && frozen == 0 {
		b.buildIdle++
	} else {
		b.buildIdle = 0
	}
	const group = (1 << 20) / quotaBlockBytes
	if b.buildIdle >= idleReturnWindows && b.buildBlocks > b.initialBuildBlocks && b.buildCooldown == 0 {
		b.setBuildBlocks(max(b.initialBuildBlocks, b.buildBlocks-group))
		b.buildCooldown = 4
		b.version++
	}
	if b.buildHot < 2 || b.buildCooldown > 0 {
		return
	}
	inc := min(group, (b.flushSlot-b.buildLimit)/quotaBlockBytes, (b.goal(workStage)-b.accounts[workStage].used()-b.buildLimit)/quotaBlockBytes)
	if inc <= 0 {
		return
	}
	b.buildAge, b.buildHot = 0, 0
	b.buildBaseline = frozen
	b.buildTrialBlocks = inc
	b.setBuildBlocks(b.buildBlocks + inc)
	b.version++
}

// Only automatic build workspaces can change. Their startup size is
// aligned, and every selection is capped by the number of blocks granted.
func (b *ledger) setBuildBlocks(count int) {
	b.buildBlocks = count
	b.buildLimit = count * quotaBlockBytes
}
