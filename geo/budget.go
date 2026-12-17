// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"fmt"
	"sync"
	"time"

	"go.uber.org/atomic"
)

type stage uint8

const (
	noStage stage = iota
	// Immutable query columns have no writable owners.
	cacheStage
	decodeStage
	queueStage
	bufferStage
	inflightStage
	activeStage
	frozenStage
	partStage
	workStage
	retiredStage
	metadataStage
	recoveryStage
	stageCount
)

var stageNames = [stageCount]string{"", "query_cache", "decode", "write_queue", "wal_buffer", "wal_inflight", "active", "frozen", "memory_parts", "background", "retired", "metadata", "recovery"}

// owned has one payer per allocation. held is the union used by this stage,
// even for a page paid for elsewhere. reserved is additional storage promised
// before allocation. A future holder of an existing page claims held only.
type account struct {
	limit, owned, held, reserved, high, peak int
}

func (a account) used() int { return a.held + a.reserved }
func (a account) left() int { return a.limit - a.used() }

// The ledger lock is always innermost. Transfers update both stages as one
// transaction. No I/O, callbacks, waiting or index operations under this lock.
type ledger struct {
	quotaController
	walBlockSize              int
	floor, movable            [stageCount]int
	onlineFloor               [stageCount]int
	onlineMin, recoveryMin    int
	recovering                bool
	progressUsed, installUsed int
	recoveryPeak              int
	recoveryLimit             int
	replay                    replayTracker

	recent                         recentPages
	guardStart                     time.Time
	guardElapsed                   time.Duration
	guardEvents                    uint64
	guardPeak                      int
	wires                          wireCache
	pointRequested, pointReused    uint64
	scanRequested, scanReused      uint64
	blocks                         queueCache
	indexes                        partIndexCache
	mu                             sync.Mutex
	accounts                       [stageCount]account
	total, limit, peak             int
	pressureWaiters                int
	wake                           chan<- struct{}
	lastOwned, receipts            int
	spatialBytes                   int // Optional portion of metadata; all configured metrics combined.
	queuedDecoders                 atomic.Int64
	released                       uint64
	minimumWork, progress, install int
	base                           int
	// Output promises backed by the same allocation in a worker's workspace.
	overlap int
	// Allocated only when a waiter needs a memory release event.
	space                                       chan struct{}
	watchedFree, watchedDecode, watchedMetadata int
}

func newLedger(o StoreOptions) *ledger {
	b := newRecoveryLedger(o)
	b.online()
	return b
}

func newRecoveryLedger(o StoreOptions) *ledger {
	b := &ledger{
		base: o.memoryBase, limit: o.MemoryBytes, minimumWork: o.minWork(), recovering: true, walBlockSize: o.WALBufferBytes,
		onlineFloor: o.floors, onlineMin: o.onlineMinimum(), recoveryMin: o.RecoveryMinimumBytes(), recoveryLimit: o.RecoveryBytes,
	}
	b.onlineFloor[recoveryStage] = 0
	b.configure(o)
	limits := [stageCount]int{0, o.QueryCacheBytes, o.DecodeBytes, o.WriteQueueBytes, max(o.WALBuffers, o.WALMaxBuffers) * o.WALBufferBytes, o.WALInflightBytes, o.ActiveHeadBytes, o.FrozenHeadBytes, o.MemoryPartsBytes, o.BackgroundBytes, o.RetiredBytes, o.MetadataBytes, o.RecoveryBytes}
	for i, n := range limits {
		b.accounts[i].limit = n
		b.onlineFloor[i] = min(b.onlineFloor[i], n)
		b.goals[i] = min(b.goals[i], n)
	}
	for _, s := range [...]stage{bufferStage, metadataStage, workStage, recoveryStage} {
		b.floor[s] = o.floors[s]
	}
	b.promise(workStage, historyBytes+o.FlushMetadataBytes)
	b.private(bufferStage, o.WALBuffers*o.WALBufferBytes)
	b.private(metadataStage, o.controlBytes()-requestBytes)
	b.promise(metadataStage, requestBytes)
	b.commit(bufferStage, metadataStage, workStage)
	return b
}

// Online admission starts only after the last recovery allocation is gone.
// No goroutine can observe half of this transition.
func (b *ledger) online() {
	b.floor = b.onlineFloor
	b.recovering = false
	b.progress = progressBytes
	b.install = b.installCap
	b.initRecent()
	b.rebalanceInitial()
	b.commit(cacheStage, metadataStage)
}

// The full overlap belongs to W during construction. Its future owner P
// holds local credit but cannot also use it to satisfy P's floor.
func (b *ledger) exposure(s stage) (x, m int) {
	a := &b.accounts[s]
	x, m = a.owned+a.reserved, b.movable[s]
	switch s {
	case queueStage:
		m += a.reserved
	case workStage:
		m += b.overlap
	case partStage:
		x -= b.overlap
	}
	return x, m
}

func (b *ledger) gap(s stage) int {
	x, m := b.exposure(s)
	return max(0, b.floor[s]-x+m)
}

func (b *ledger) charge() int {
	n := b.total - b.overlap
	for s := stage(1); s < stageCount; s++ {
		n += b.gap(s)
	}
	return n
}

// Negative free denotes outstanding guard loans. A pre-paid floor can
// still be used without increasing that debt.
func (b *ledger) free() int { return b.limit - b.charge() - b.progress - b.install }

func (b *ledger) room(s stage) int {
	return min(b.accounts[s].left(), b.gap(s)+max(0, b.free()))
}

// Retention must fit both the drained online layout and a subsequent replay.
// A reader consumes its local R claim even while a writer pays for the page.
func (b *ledger) longRoom(s stage) int {
	j := b.accounts[metadataStage].used() - max(0, b.receipts-1)*requestBytes
	r := b.accounts[retiredStage].held
	fj, fr := b.onlineFloor[metadataStage], b.onlineFloor[retiredStage]
	spare := b.limit - b.onlineMin - max(0, j-fj) - max(0, r-fr)
	if s == retiredStage {
		return spare + max(0, fr-r)
	}
	return min(spare+max(0, fj-j), b.limit-b.recoveryMin+fj-j-max(0, b.recoveryPeak-b.replayFloor))
}

func (b *ledger) retentionRoom() int {
	return min(b.longRoom(metadataStage), b.longRoom(retiredStage))
}

// These primitives require mu. On failure the caller reverses exactly the
// changes it made. Record high water marks only after a successful transfer.
func (b *ledger) private(s stage, n int) {
	a := &b.accounts[s]
	a.owned += n
	a.held += n
	b.total += n
}

func (b *ledger) promise(s stage, n int) {
	b.accounts[s].reserved += n
	b.total += n
}

func (b *ledger) commit(stages ...stage) {
	for _, s := range stages {
		a := &b.accounts[s]
		if a.owned < 0 || a.held < a.owned || a.reserved < 0 || a.left() < 0 {
			panic(fmt.Sprintf("invalid Geo %s balance %+v", stageNames[s], *a))
		}
		a.high = max(a.high, a.owned)
		a.peak = max(a.peak, a.used())
		b.observeUse(s, a.used())
	}
	charged := b.charge()
	if charged > b.limit || b.total < 0 || b.overlap < 0 {
		panic("invalid Geo memory balance")
	}
	// Only the net reduction in actual owners at the end of this
	// transaction is a release. Transfers and cancelled promises add zero.
	owned := 0
	for i := stage(1); i < stageCount; i++ {
		owned += b.accounts[i].owned
	}
	if owned < b.lastOwned {
		b.released += uint64(b.lastOwned - owned)
	}
	b.lastOwned = owned
	b.peak = max(b.peak, charged)
	free := b.limit - charged - b.progress - b.install
	// Repay the progress loan first. No capacity is returned to ordinary
	// applicants until both guards are whole again.
	b.installUsed = min(b.installUsed, max(0, -free))
	b.progressUsed = max(0, -free-b.installUsed)
	if b.progressUsed > b.progress || b.installUsed > b.install {
		panic("invalid Geo guard loan")
	}
	if used := -free; used > 0 {
		b.guardPeak = max(b.guardPeak, used)
		if b.guardStart.IsZero() {
			b.guardEvents++
			b.guardStart = time.Now()
		}
	} else if !b.guardStart.IsZero() {
		b.guardElapsed += time.Since(b.guardStart)
		b.guardStart = time.Time{}
	}
	if b.space != nil && (free > b.watchedFree || b.accounts[decodeStage].left() > b.watchedDecode || b.accounts[metadataStage].left() > b.watchedMetadata) {
		close(b.space)
		b.space = nil
	}
}

// The first receipt is protected even when the permanent dictionary
// fills J. Additional requests compete for normal J and global space.
// No particular client owns the protected slot. Any completion may
// reduce the number of additional receipts.
func (b *ledger) receiptCost() int {
	if b.receipts == 0 {
		return 0
	}
	return requestBytes
}

// The caller holds mu and has checked receiptCost alongside any D charge.
func (b *ledger) claimReceipt() {
	if b.receipts == 0 {
		b.promise(metadataStage, -requestBytes)
	}
	b.receipts++
	b.private(metadataStage, requestBytes)
}

func (b *ledger) tryReceipt() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if extra := b.receiptCost(); extra != 0 {
		if extra > b.room(metadataStage) {
			b.reclaimRecent(extra)
			b.dropScratch()
		}
		if !b.canGrow(metadataStage, extra) {
			return false
		}
	}
	b.claimReceipt()
	b.commit(metadataStage)
	return true
}

func (b *ledger) releaseReceipt() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.receipts == 0 {
		panic("unbalanced Geo write receipt")
	}
	b.receipts--
	b.private(metadataStage, -requestBytes)
	if b.receipts == 0 {
		b.promise(metadataStage, requestBytes)
		// Changing an owned slot back to a promise leaves both the total
		// and J balances unchanged. Wake decoders waiting on this slot.
		if b.space != nil {
			close(b.space)
			b.space = nil
		}
	}
	b.commit(metadataStage)
}

// Feed *global* capacity stalls to the coordinator even when the last
// write left a partially filled buffer and there is no new input. A local
// decoder/queue limit alone never puts pressure on storage. The caller
// balances the subscription on wake, timeout and cancellation.
func (b *ledger) waitForCapacity(delta int) {
	b.mu.Lock()
	b.pressureWaiters += delta
	notify := delta > 0 && b.pressureWaiters == 1
	b.mu.Unlock()
	if notify {
		select {
		case b.wake <- struct{}{}:
		default:
		}
	}
}

// Call with mu held, in the same transaction as the failed admission.
func (b *ledger) spaceAvailable() <-chan struct{} {
	if b.space == nil {
		b.space = make(chan struct{})
		b.watchedFree = b.free()
		b.watchedDecode = b.accounts[decodeStage].left()
		b.watchedMetadata = b.accounts[metadataStage].left()
	} else {
		// Queue and decode admissions share this event. A later subscriber
		// may need only a partial recovery from a lower balance. The first
		// owner of the channel can also have cancelled in the meantime.
		b.watchedFree = min(b.watchedFree, b.free())
		b.watchedDecode = min(b.watchedDecode, b.accounts[decodeStage].left())
		b.watchedMetadata = min(b.watchedMetadata, b.accounts[metadataStage].left())
	}
	return b.space
}

// Materialize bytes within an existing workspace promise. The global
// reservation and the worker's admission union are unchanged.
func (b *ledger) useWork(n int) {
	b.promise(workStage, -n)
	b.private(workStage, n)
}

// Take is the hard gate for releases and pre-authorized work. Newly
// arriving work must also pass the policy gate.
func (b *ledger) take(s stage, n int) bool    { return b.allocate(s, n, false) }
func (b *ledger) takeNew(s stage, n int) bool { return b.allocate(s, n, true) }

func (b *ledger) allocate(s stage, n int, ordinary bool) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if n > 0 {
		if (s == retiredStage || s == metadataStage) && n > b.longRoom(s) {
			return false
		}
		if n > b.room(s) || b.targetExcess(s, b.accounts[s].used()+n) > 0 {
			b.reclaimRecent(n)
			b.dropScratch()
		}
		if ordinary && !b.canGrow(s, n) || !ordinary && n > b.room(s) {
			return false
		}
	}
	b.private(s, n)
	b.commit(s)
	return true
}

func (b *ledger) snapshot() [stageCount]account {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.accounts
}

// A shared allocation stores reference counts inline, avoiding maps, per-row
// locks and retained capacity after a page has gone. Every stage sees the
// whole allocation from its first reference to the last. The furthest active
// consumer pays. A query only becomes the payer after all producers retire.
type sharing struct {
	refs       [retiredStage + 1]uint32
	payer      stage
	others     uint8
	installing uint32
}

// A shared page may change payer when a borrower keeps it alive. Count
// its whole capacity exactly once until the last other holder is gone.
// Input pages may always be handed on, even before the first reader.
func (r *sharing) risk(b *ledger, n int) {
	if r.payer != noStage && (r.payer == queueStage || r.payer == inflightStage || r.others != 0 || r.installing != 0) {
		b.movable[r.payer] += n
	}
}

func (r *sharing) add(b *ledger, s stage, size, n int) {
	if r.refs[s] == 0 {
		r.risk(b, -size)
		if r.payer != noStage {
			r.others++
		}
		if s != partStage || r.installing == 0 {
			b.accounts[s].held += size
		}
		if r.payer == noStage || r.payer == retiredStage || s > r.payer && s != retiredStage {
			if r.payer != noStage {
				b.accounts[r.payer].owned -= size
			} else {
				b.total += size
			}
			r.payer = s
			b.accounts[s].owned += size
		}
		r.risk(b, size)
	}
	r.refs[s] += uint32(n)
}

func (r *sharing) drop(b *ledger, s stage, size, n int) {
	if r.refs[s] < uint32(n) {
		panic("unbalanced Geo allocation release")
	}
	r.refs[s] -= uint32(n)
	if r.refs[s] != 0 {
		return
	}
	if s != partStage || r.installing == 0 {
		b.accounts[s].held -= size
	}
	r.risk(b, -size)
	if r.others > 0 {
		r.others--
	}
	if r.payer != s {
		r.risk(b, size)
		return
	}
	b.accounts[s].owned -= size
	for i := partStage; i > noStage; i-- {
		if r.refs[i] != 0 {
			r.payer = i
			b.accounts[i].owned += size
			r.risk(b, size)
			return
		}
	}
	if r.refs[retiredStage] != 0 {
		r.payer = retiredStage
		b.accounts[retiredStage].owned += size
		r.risk(b, size)
		return
	}
	r.payer = noStage
	b.total -= size
}

func (p *memoryPage) claimPart(b *ledger) {
	if p.share.installing == 0 && p.share.refs[partStage] == 0 {
		b.accounts[partStage].held += p.bytes
	}
	p.share.risk(b, -p.bytes)
	p.share.installing++
	p.share.risk(b, p.bytes)
}

func (p *memoryPage) unclaimPart(b *ledger) {
	if p.share.installing == 0 {
		panic("missing Geo part reservation")
	}
	p.share.risk(b, -p.bytes)
	p.share.installing--
	p.share.risk(b, p.bytes)
	if p.share.installing == 0 && p.share.refs[partStage] == 0 {
		b.accounts[partStage].held -= p.bytes
	}
}

func (b *ledger) acquireWork(n int, essential bool) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if n > b.room(workStage) {
		b.reclaimRecent(n)
		b.dropScratch()
	}
	if !b.canGrow(workStage, n) {
		// Preserve a complete draining slot even after a target reduction.
		if !essential || n > b.room(workStage) || b.accounts[workStage].used()+n > b.minimumWork {
			return false
		}
	}
	b.promise(workStage, n)
	b.commit(workStage)
	return true
}

func (b *ledger) releaseWork(n int) {
	b.mu.Lock()
	b.promise(workStage, -n)
	b.commit(workStage)
	b.mu.Unlock()
}
