// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"
	"unsafe"

	"go.uber.org/atomic"
)

// One notification per request, including a request split into many fragments.
// The producer keeps a reference until it has handed off its last fragment.
type writeBatch struct {
	canceled             atomic.Bool
	done                 chan error
	remaining            int
	queued               time.Time
	err                  error
	claims               *definitionClaim
	replayExtra          int
	replaySegment        uint64
	prevWait, nextWait   *writeBatch
	queuePrev, queueNext *writeBatch
	inQueue              int
	wake                 chan struct{}
}

type definitionClaim struct {
	*definition
	next *definitionClaim
}

type definition struct {
	last uint64
	name string
	refs int
}

// Item storage is independent of the immutable geometry. Splitting a page
// between groups must keep its original item backing array charged until the
// last user lets go, even after an earlier prefix becomes visible.
type queueBlock struct {
	inputs *decodeArray[nativeObservation]
	items  []item
	next   *queueBlock
	share  sharing
	bytes  int
}

const (
	requestBytes           = 384
	claimBytes             = int(unsafe.Sizeof(definitionClaim{}))
	pendingDefinitionBytes = int(unsafe.Sizeof(definition{})) + 96
	queueRowBytes          = int(unsafe.Sizeof(item{})) + 32
	// Includes speculative group and history tables, the candidate slice, and
	// enough room to replace one row by its private publication index.
	queuePlanBytes = headBaseBytes + headRowBytes + 384
	blockBytes     = int(unsafe.Sizeof(queueBlock{}))
)

// A queued row may be dispatched as a frame on its own. The handoff
// cannot rely on extra global credit for a page-mode frame descriptor.
func (o *StoreOptions) queueReservationBytes() int {
	if o.ParallelParts {
		need := partBuildBytes(1, 1, 1)
		if o.Durability == "wal" {
			need += o.walDescriptorBytes() + walItemBytes + walFreshBytes
		}
		return max(need, queuePlanBytes)
	}
	if o.WALPageWait > 0 {
		return max(queuePlanBytes, headBaseBytes+headRowBytes+o.walDescriptorBytes()+walItemBytes+walFreshBytes)
	}
	return queuePlanBytes
}

func definitionBytes(name string) int {
	// Immutable label, parsed identity, ID dictionary and map growth slack.
	return 2*len(name) + int(unsafe.Sizeof(seriesSummary{})) + 256
}

// The queue lock serializes admission. A repeated key therefore needs only
// one claim for this request, even if its rows occupy multiple fragments.
func (s *Store) claimDefinitions(rows []Record, batch *writeBatch) error {
	for len(rows) > 0 && rows[0].native.known != nil {
		rows = rows[1:]
	}
	if len(rows) == 0 {
		return nil
	}
	s.indexMu.RLock()
	defer s.indexMu.RUnlock()
	s.requestSeq++
	// One indivisible set of definitions may outgrow J's soft target.
	// Under Store.mu no other producer can begin a competing set. The
	// exception ends as soon as this batch's claims are released.
	solo := len(s.definitions) == 0 && s.firstWait == nil
	evicted := false
	for i := range rows {
		row := &rows[i]
		if row.native.known != nil {
			continue
		}
		if known := s.summaries[row.Series]; known != nil {
			row.native.known = known
			row.Series = known.name
			continue
		}
		d := s.definitions[row.Series]
		if d != nil && d.last == s.requestSeq {
			row.Series = d.name
			continue
		}
		amount := claimBytes
		if d == nil {
			amount += pendingDefinitionBytes + definitionBytes(row.Series)
		}
		if evicted || !s.budget.takeNew(metadataStage, amount) {
			if !evicted {
				s.labels.clear()
				s.postings.clear(s.budget)
				evicted = true
			}
			if !s.budget.claimDefinition(amount, solo) {
				short := amount > s.budget.snapshot()[metadataStage].left()
				s.releaseClaims(batch)
				if short {
					return ErrSeriesLimit
				}
				return ErrBusy
			}
		}
		if d == nil {
			// A cache entry may be evicted independently of the durable dictionary.
			d = &definition{name: strings.Clone(row.Series)}
			s.definitions[d.name] = d
		}
		row.Series = d.name
		d.refs++
		d.last = s.requestSeq
		batch.claims = &definitionClaim{definition: d, next: batch.claims}
	}
	return nil
}

// Called after dropping optional metadata. The hard, global and replay
// checks apply to every new key, even to the sole active definition set.
func (b *ledger) claimDefinition(n int, solo bool) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	const s = metadataStage
	if n > b.longRoom(s) || n > b.room(s) {
		return false
	}
	if need := b.targetExcess(s, b.accounts[s].used()+n); need > 0 {
		b.definitionPressure = true
		b.samples[s].missing = max(b.samples[s].missing, need)
	}
	if !b.permit(s, n, solo) {
		return false
	}
	b.private(s, n)
	b.commit(s)
	return true
}

// The caller holds mu and a read lock on the visible series dictionary.
func (s *Store) releaseClaims(batch *writeBatch) {
	released := 0
	for claim := batch.claims; claim != nil; claim = claim.next {
		d := claim.definition
		released += claimBytes
		d.refs--
		if d.refs == 0 {
			delete(s.definitions, d.name)
			released += pendingDefinitionBytes
			if s.summaries[d.name] == nil {
				released += definitionBytes(d.name)
			}
		}
	}
	batch.claims = nil
	if released > 0 {
		s.budget.take(metadataStage, -released)
	}
}

func (s *Store) finishRequest(batch *writeBatch) {
	s.budget.releaseReplay(batch)
	if batch.claims != nil {
		s.indexMu.RLock()
		s.releaseClaims(batch)
		s.indexMu.RUnlock()
	}
	s.budget.releaseReceipt()
	batch.done <- batch.err
}

// Write submits typed observations. The receiver uses writePrepared to
// transfer its validated immutable columns and the decoder's reservations.
func (s *Store) Write(ctx context.Context, records []Record) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	rows := slices.Clone(records)
	for i, r := range rows {
		if r.native == nil {
			return errors.New("missing Geo geometry")
		}
		// Records can come from a prior snapshot. Never overwrite ownership
		// counters on its page, including when retrying a single Point slot.
		rows[i] = ownedRecord(r, nil)
		rows[i].SeriesID = 0
	}
	if err := packPointRows(rows, s.opts, nil); err != nil {
		return err
	}
	return s.writePrepared(ctx, rows, nil)
}

func (s *Store) beginRequest(records []Record, d *decodeLease) (*writeBatch, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return nil, errClosed
	}
	if s.failure != nil {
		return nil, s.failure
	}
	// A failed first admission has already released the decoder's receipt.
	if d == nil || !d.receipt {
		if !s.budget.tryReceipt() {
			return nil, ErrBusy
		}
	} else {
		d.receipt = false
	}
	b := &writeBatch{done: make(chan error, 1), remaining: 1, queued: time.Now()}
	if err := s.claimReplay(records, b); err != nil {
		s.budget.releaseReceipt()
		return nil, err
	}
	if err := s.claimDefinitions(records, b); err != nil {
		s.budget.releaseReplay(b)
		s.budget.releaseReceipt()
		return nil, err
	}
	if d != nil {
		// All labels now refer to J. Drop transient decode storage only after
		// the last uncached key has been adopted or cloned.
		d.b.take(decodeStage, d.retained-d.bytes)
		d.bytes = d.retained
	}
	return b, nil
}

func (s *Store) endInput(b *writeBatch, err error) {
	s.mu.Lock()
	b.remaining--
	if err != nil {
		b.err = err
	}
	if b.remaining == 0 {
		s.finishRequest(b)
	}
	s.mu.Unlock()
}

func (s *Store) writePrepared(ctx context.Context, records []Record, d *decodeLease) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(records) == 0 {
		return nil
	}
	if err := s.prepareInput(records, d); err != nil {
		return err
	}
	batch, err := s.beginRequest(records, d)
	if errors.Is(err, ErrSeriesLimit) && s.spatial.Load() != nil {
		if err := s.yieldSpatial(ctx); err != nil {
			return err
		}
		batch, err = s.beginRequest(records, d)
	}
	if err != nil {
		return err
	}
	for len(records) > 0 {
		n, err := s.transferFragment(ctx, batch, records, d)
		if err != nil {
			s.endInput(batch, err)
			return err
		}
		clear(records[:n])
		records = records[n:]
	}
	if d != nil {
		d.releaseRecords()
		d.release()
	}
	s.endInput(batch, nil)
	select {
	case err := <-batch.done:
		return err
	case <-ctx.Done():
		// No caller retains the receipt now. A lookup still in progress
		// may be retired, but an already dispatched group is irrevocable.
		batch.canceled.Store(true)
		s.history.cancellations.Store(true)
		s.signal()
		return ctx.Err()
	}
}

func (s *Store) prepareInput(rows []Record, d *decodeLease) error {
	retained := cap(rows) * int(unsafe.Sizeof(Record{}))
	if d != nil && d.input != nil {
		retained = d.input.bytes()
	}
	names := 0
	for i := 0; i < len(rows); {
		r := &rows[i]
		if r.Series == "" || r.native == nil {
			return errors.New("missing Geo series or column data")
		}
		pg := r.pointStorage()
		n := 1
		if pg != nil {
			n = len(pg.x)
			if n == 0 || n > len(rows)-i {
				return errors.New("incomplete point column page")
			}
		} else {
			pg = r.page
			if pg == nil || pg.scan != r.native {
				pg = &memoryPage{scan: r.native}
			}
			pg.sourceBytes = r.nativeBytes()
			pg.bytes = int(unsafe.Sizeof(memoryPage{})) + pg.sourceBytes
		}
		for j := range n {
			row := &rows[i+j]
			if row.Series == "" || row.native == nil || n > 1 && (row.pointStorage() != pg || int(row.native.pointSlot) != j) {
				return errors.New("invalid point column sequence")
			}
			row.page = pg
			if row.native.known == nil {
				names += len(row.Series)
			}
			// The CRS is either an attribute in pg or a schema constant.
		}
		block := inputBlockBytes(r, n)
		retained += pg.bytes + block - n*queueRowBytes - blockBytes
		if !s.opts.fitsInput(pg.bytes, block, n) {
			return ErrTooLarge
		}
		i += n
	}
	if d != nil {
		if retained > d.bytes {
			if err := d.grow(retained - d.bytes); err != nil {
				return err
			}
		}
		// Discard the protobuf scratch before taking Store.mu. Keep
		// canonical keys in D until J has adopted or interned them.
		d.trim(min(d.bytes, retained+names))
		d.retained = retained
	}
	return nil
}

func inputBlockBytes(r *Record, n int) int {
	size := blockBytes + n*queueRowBytes
	if r.pointStorage() != nil {
		size += n * int(unsafe.Sizeof(nativeObservation{}))
		if r.pointStorage().inputs != nil {
			size += int(unsafe.Sizeof(*r.pointStorage().inputs))
		}
	}
	return size
}

// Keep whole column pages in the input queue. Later stages may split them
// without duplicating the payload or losing ownership of a backing array.
func (s *Store) fragment(rows []Record) (n, physical, transfer int) {
	return s.fitFragment(rows, s.opts.WriteQueueBytes, s.opts.WriteQueueBytes, 0)
}

// The first indivisible page always reaches the normal admission gate.
// Only later pages need to fit both budgets without a progress loan.
func (s *Store) fitFragment(rows []Record, queue, free, credit int) (n, physical, transfer int) {
	target := s.opts.InputFragmentBytes
	for n < len(rows) {
		r := &rows[n]
		k := 1
		if page := r.pointStorage(); page != nil {
			k = len(page.x)
		}
		block := inputBlockBytes(r, k)
		held := block + r.page.bytes
		charge := physical + held + (k+n)*s.opts.queueReservationBytes()
		moved := transfer + held - blockBytes - k*queueRowBytes
		if n != 0 && (physical+held > target || charge > queue || charge-min(moved, credit) > free) {
			break
		}
		transfer = moved
		n += k
		physical += held
	}
	return n, physical, transfer
}

// A blocked producer queues once. Only the first waiter competes for Q or
// the protected progress allowance. Cancellation removes a waiter in O(1).
// Yield after each fragment so large requests cannot monopolize admission.
func (s *Store) transferFragment(ctx context.Context, batch *writeBatch, rows []Record, d *decodeLease) (int, error) {
	full, bytes, moved := s.fragment(rows)
	reservation := s.opts.queueReservationBytes()
	if d == nil {
		moved = 0
	}
	var timer *time.Timer
	var stopped error
	for {
		s.mu.Lock()
		switch {
		case s.failure != nil:
			stopped = s.failure
		case s.closing:
			stopped = errClosed
		case stopped == nil:
			// Recheck on every transfer, including immediate space after a
			// previous fragment or a wake racing cancellation. The queue
			// keeps ownership of the already accepted prefix.
			stopped = ctx.Err()
		}
		front := s.firstWait == nil || s.firstWait == batch
		var space <-chan struct{}
		var waiting stage
		if stopped == nil && front {
			b := s.budget
			b.mu.Lock()
			// Retry the entire candidate after a wake. Space released by
			// a completed group may now admit several complete pages.
			n, size, transfer := full, bytes, moved
			charge := size + n*reservation
			// Q's block, payload and planning reservation may all have to
			// move on without a further allocation opportunity. A transfer
			// out of D can only fund that cost above D's own floor.
			cost := func() int { return charge - min(transfer, max(0, b.accounts[decodeStage].used()-b.floor[decodeStage])) }
			if cost() > b.free() {
				b.reclaimRecent(cost())
				b.dropScratch()
			} else if b.accounts[queueStage].used()+charge > b.goal(queueStage) {
				b.dropBlocks()
			}
			free := b.free()
			a := b.accounts[queueStage]
			room := b.goal(queueStage) - a.used()
			if n > 1 && (charge > room || cost() > free) {
				credit := min(transfer, max(0, b.accounts[decodeStage].used()-b.floor[decodeStage]))
				n, size, transfer = s.fitFragment(rows[:full], room, free, credit)
				if d == nil {
					transfer = 0
				}
				charge = size + n*reservation
			}
			// An older queued or dispatched item may still own the
			// predecessor for this key. Let it publish before lending K.
			first := a.used() == 0 && b.accounts[inflightStage].used() == 0
			ok := free >= 0 && (cost() <= free || first && cost() <= free+b.progress)
			if ok && b.permit(queueStage, charge, a.used() == 0) {
				if d != nil {
					d.bytes -= transfer
					b.private(decodeStage, -transfer)
				}
				b.promise(queueStage, n*reservation)
				cached := b.reuseBlocks(rows[:n])
				b.private(queueStage, size)
				b.movable[queueStage] += size
				b.commit(queueStage, decodeStage)
				b.mu.Unlock()
				s.enqueueRows(rows[:n], batch, cached)
				batch.remaining += n
				if timer != nil {
					s.removeWaiter(batch)
				}
				s.mu.Unlock()
				s.signal()
				return n, nil
			}
			if !ok {
				b.samples[queueStage].global++
				space = b.spaceAvailable()
			} else if charge <= a.left() {
				waiting = queueStage
				b.beginWait(waiting, time.Now())
			}
			b.mu.Unlock()
		}
		if stopped != nil {
			if timer != nil {
				s.removeWaiter(batch)
			}
			s.mu.Unlock()
			return 0, stopped
		}
		if timer == nil {
			timer = time.NewTimer(s.opts.DecodeWait)
			defer timer.Stop()
			if s.metrics != nil {
				defer s.metrics.observeWait("write_queue", time.Now())
			}
			if batch.wake == nil {
				batch.wake = make(chan struct{}, 1)
			}
			batch.prevWait = s.lastWait
			if s.lastWait != nil {
				s.lastWait.nextWait = batch
			} else {
				s.firstWait = batch
			}
			s.lastWait = batch
		}
		s.mu.Unlock()
		if space != nil {
			s.budget.waitForCapacity(1)
		}
		select {
		case <-ctx.Done():
			stopped = ctx.Err()
		case <-timer.C:
			stopped = ErrBusy
		case <-batch.wake:
		case <-space:
		}
		s.budget.endWait(waiting)
		if space != nil {
			s.budget.waitForCapacity(-1)
		}
	}
}

func (s *Store) removeWaiter(batch *writeBatch) {
	if prev := batch.prevWait; prev != nil {
		prev.nextWait = batch.nextWait
	} else {
		s.firstWait = batch.nextWait
	}
	if next := batch.nextWait; next != nil {
		next.prevWait = batch.prevWait
	} else {
		s.lastWait = batch.prevWait
	}
	if batch.prevWait == nil {
		s.wakeAdmission()
	}
	batch.prevWait, batch.nextWait = nil, nil
}

func (s *Store) wakeAdmission() {
	if s.firstWait != nil {
		select {
		case s.firstWait.wake <- struct{}{}:
		default:
		}
	}
}

// All allocations are covered by the successful transaction above. No other
// stage can reference a newly decoded page until it is in a visible queue.
func (s *Store) enqueueRows(rows []Record, batch *writeBatch, cached *queueBlock) {
	var points, scans int
	s.enqueueSeq += uint64(len(rows))
	if s.metrics != nil {
		s.trackQueue(batch, len(rows))
	}
	for len(rows) > 0 {
		n := 1
		if page := rows[0].pointStorage(); page != nil {
			n = len(page.x)
		}
		var block *queueBlock
		if cached != nil && len(cached.items) == n {
			block, cached = cached, cached.next
			block.next = nil
		} else {
			block = &queueBlock{items: make([]item, n)}
		}
		block.bytes = inputBlockBytes(&rows[0], n)
		block.inputs, rows[0].page.inputs = rows[0].page.inputs, nil
		block.share.payer = queueStage
		block.share.refs[queueStage] = uint32(n)
		rows[0].page.share = block.share
		items := block.items
		for j, r := range rows[:n] {
			i := &items[j]
			i.record, i.batch, i.block, i.stage = r, batch, block, queueStage
			i.summary, r.native.known = r.native.known, nil
			if s.metrics != nil {
				i.queuedBytes = r.size()
				if t := r.native.topology(); t != nil {
					i.geometry = &s.metrics.shapes[t.kind]
					i.geometry.queueBytes.Add(float64(i.queuedBytes))
				} else if r.native.scan {
					i.geometry = &s.metrics.scan
					scans += i.queuedBytes
				} else {
					i.geometry = &s.metrics.point
					points += i.queuedBytes
				}
			}
			s.input.push(i)
		}
		rows = rows[n:]
	}
	if points > 0 {
		s.metrics.point.queueBytes.Add(float64(points))
	}
	if scans > 0 {
		s.metrics.scan.queueBytes.Add(float64(scans))
	}
}

// Called under mu, alongside the transfer out of Q. Split groups can
// contain a prefix or suffix of a request, as well as delayed retries.
// Update gauge totals once, leaving the latency histograms per observation.
func (s *Store) leaveQueue(items []*item) {
	if s.metrics == nil {
		return
	}
	var points, scans int
	for len(items) > 0 {
		batch := items[0].batch
		n := 0
		for n < len(items) && items[n].batch == batch {
			i := items[n]
			switch i.geometry {
			case &s.metrics.point:
				points += i.queuedBytes
			case &s.metrics.scan:
				scans += i.queuedBytes
			default:
				i.geometry.queueBytes.Sub(float64(i.queuedBytes))
			}
			n++
		}
		s.trackQueue(batch, -n)
		items = items[n:]
	}
	if points > 0 {
		s.metrics.point.queueBytes.Sub(float64(points))
	}
	if scans > 0 {
		s.metrics.scan.queueBytes.Sub(float64(scans))
	}
}

// The coordinator owns a selected prefix. Group adjacent references to one
// allocation, including when a page is split across two pending WAL groups.
func (b *ledger) moveInput(items []*item, from, to stage) {
	for len(items) > 0 {
		head := items[0]
		n := 1
		for n < len(items) && items[n].block == head.block {
			n++
		}
		pg, block := head.record.page, head.block
		if to != noStage {
			pg.share.add(b, to, pg.bytes, n)
			block.share.add(b, to, block.bytes, n)
		}
		pg.share.drop(b, from, pg.bytes, n)
		block.share.drop(b, from, block.bytes, n)
		if to == noStage {
			if block.share.payer == noStage && block.inputs != nil {
				if b.wires.points.put(b, block.inputs) {
					clear(block.inputs.rows)
				}
				block.inputs = nil
			}
			b.cacheBlock(block)
		}
		items = items[n:]
	}
}

// Only the commit loop completes observations. No item is released while
// a writer or a history comparison may still read it.
func (s *Store) complete(items []*item, failure error) {
	if len(items) == 0 {
		return
	}
	if failure == nil {
		s.observeConfirmed(items)
	}
	from := items[0].stage
	s.mu.Lock()
	// Finish all descriptor reads before returning them to D.
	if len(s.history.keys) > 0 {
		for _, i := range items {
			s.history.release(i)
		}
	}
	if from == queueStage {
		s.leaveQueue(items)
	}
	b := s.budget
	b.mu.Lock()
	b.moveInput(items, from, noStage)
	if from == queueStage && !items[0].planned {
		b.promise(queueStage, -len(items)*s.opts.queueReservationBytes())
	}
	b.commit(from, queueStage, decodeStage)
	b.mu.Unlock()
	for _, i := range items {
		batch := i.batch
		if failure != nil {
			batch.err = failure
		} else if batch.err == nil {
			batch.err = i.err
		}
		batch.remaining--
		if batch.remaining == 0 {
			s.finishRequest(batch)
		}
		*i = item{}
	}
	s.wakeAdmission()
	s.mu.Unlock()
}
