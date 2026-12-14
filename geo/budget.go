// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"fmt"
	"sync"
	"time"
)

type stage uint8

const (
	noStage stage = iota
	// A reusable query page pays only after all writable owners retire.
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
	recent                         recentPages
	guardStart                     time.Time
	guardElapsed                   time.Duration
	guardEvents                    uint64
	guardPeak                      int
	wires                          wireCache
	blocks                         queueCache
	mu                             sync.Mutex
	accounts                       [stageCount]account
	total, limit, peak             int
	pressureWaiters                int
	wake                           chan<- struct{}
	lastOwned, receipts            int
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
	b := &ledger{base: o.memoryBase, limit: o.MemoryBytes, minimumWork: o.minWork(), progress: progressBytes, install: o.InstallReserveBytes}
	limits := [stageCount]int{0, o.QueryCacheBytes, o.DecodeBytes, o.WriteQueueBytes, o.WALBuffers * o.WALBufferBytes, o.WALInflightBytes, o.ActiveHeadBytes, o.FrozenHeadBytes, o.MemoryPartsBytes, o.BackgroundBytes, o.RetiredBytes, o.MetadataBytes, o.MemoryBytes}
	for i, n := range limits {
		b.accounts[i].limit = n
	}
	b.promise(workStage, historyBytes+o.FlushMetadataBytes)
	b.private(bufferStage, limits[bufferStage])
	b.private(metadataStage, o.controlBytes()-requestBytes)
	b.promise(metadataStage, requestBytes)
	b.initRecent()
	b.commit(bufferStage, metadataStage, workStage, cacheStage)
	return b
}

func (b *ledger) charge() int {
	return b.total - b.overlap + max(0, b.minimumWork-b.accounts[workStage].used())
}

func (b *ledger) free() int { return b.limit - b.charge() - b.progress - b.install }

// Space that can still become long-lived after all writable stages
// drain. Count R's whole union, even while a writer is the payer. All
// additional receipts are temporary. A first receipt is already in J.
// This is a feasibility check only, not a second global charge.
func (b *ledger) retentionRoom() int {
	j := b.accounts[metadataStage].used() - max(0, b.receipts-1)*requestBytes
	return b.limit - b.minimumWork - b.progress - b.install - minimumInputBytes - b.directoryBytes() - b.accounts[bufferStage].used() - j - b.accounts[retiredStage].held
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
	}
	if b.charge() > b.limit || b.total < 0 || b.overlap < 0 {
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
	b.peak = max(b.peak, b.charge())
	if used := -b.free(); used > 0 {
		b.guardPeak = max(b.guardPeak, used)
		if b.guardStart.IsZero() {
			b.guardEvents++
			b.guardStart = time.Now()
		}
	} else if !b.guardStart.IsZero() {
		b.guardElapsed += time.Since(b.guardStart)
		b.guardStart = time.Time{}
	}
	if b.space != nil && (b.free() > b.watchedFree || b.accounts[decodeStage].left() > b.watchedDecode || b.accounts[metadataStage].left() > b.watchedMetadata) {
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
		if extra > b.free() {
			b.reclaimRecent(extra)
			b.dropScratch()
		}
		if extra > b.free() || extra > b.accounts[metadataStage].left() {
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

func (b *ledger) take(s stage, n int) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if n > 0 && (s == retiredStage || s == metadataStage) && n > b.retentionRoom() {
		return false
	}
	if n > 0 && (n > b.accounts[s].left() || n > b.free()) {
		if s == decodeStage || n > b.free() {
			b.reclaimRecent(n)
			b.dropScratch()
		}
		if n > b.accounts[s].left() || n > b.free() {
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
	installing uint32
}

func (r *sharing) add(b *ledger, s stage, size, n int) {
	if r.refs[s] == 0 {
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
	if r.payer != s {
		return
	}
	b.accounts[s].owned -= size
	for i := partStage; i > noStage; i-- {
		if r.refs[i] != 0 {
			r.payer = i
			b.accounts[i].owned += size
			return
		}
	}
	if r.refs[retiredStage] != 0 {
		r.payer = retiredStage
		b.accounts[retiredStage].owned += size
		return
	}
	r.payer = noStage
	b.total -= size
}

func (p *memoryPage) claimPart(b *ledger) {
	if p.share.installing == 0 && p.share.refs[partStage] == 0 {
		b.accounts[partStage].held += p.bytes
	}
	p.share.installing++
}

func (p *memoryPage) unclaimPart(b *ledger) {
	if p.share.installing == 0 {
		panic("missing Geo part reservation")
	}
	p.share.installing--
	if p.share.installing == 0 && p.share.refs[partStage] == 0 {
		b.accounts[partStage].held -= p.bytes
	}
}

func (b *ledger) acquireWork(n int, essential bool) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if n > b.accounts[workStage].left() {
		return false
	}
	need := n
	if essential {
		need = max(0, need-max(0, b.minimumWork-b.accounts[workStage].used()))
	}
	if need > 0 && need > b.free() {
		b.reclaimRecent(need)
		b.dropScratch()
		if need > b.free() {
			return false
		}
	}
	b.promise(workStage, n)
	if b.charge() > b.limit {
		b.promise(workStage, -n)
		return false
	}
	b.commit(workStage)
	return true
}

func (b *ledger) releaseWork(n int) {
	b.mu.Lock()
	b.promise(workStage, -n)
	b.commit(workStage)
	b.mu.Unlock()
}
