// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"errors"
	"time"
	"unsafe"
)

const (
	groupDescriptorBytes = 128
	walPageFrameBytes    = (int(unsafe.Sizeof(walSlot{})) + 63) &^ 63
	walItemBytes         = int(unsafe.Sizeof((*item)(nil)))
	recordBytes          = int(unsafe.Sizeof(Record{}))
	walFreshBytes        = recordBytes + 64
)

// Page mode allocates frame descriptors on admission. Frame mode prepays
// the completion ring in the store's fixed metadata budget.
func (o *StoreOptions) walDescriptorBytes() int {
	if o.WALPageWait > 0 {
		return groupDescriptorBytes + walPageFrameBytes
	}
	return groupDescriptorBytes
}

type publication struct {
	build                    partReservation
	pages                    []*headPage
	index, private, retained int
	direct                   bool
	partSlotsFull            bool
	waiting                  stage
}

// The WAL admission calculation uses the *empty* Active limit. The current
// balance is relevant only at publication, or for the memory-only path.
// Existing item and geometry arrays move by reference, not by copying rows.
func (s *Store) planPublication(g *commitGroup) (publication, int, int) {
	if s.opts.ParallelParts {
		return s.planPart(g)
	}
	b := s.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	wal := s.pipeline != nil
	base := b.accounts[activeStage].used()
	if wal {
		base = 0
	}
	activeBudget := min(b.goal(activeStage), s.opts.ActiveHeadBytes, b.accounts[activeStage].limit) - base
	inflight := b.accounts[inflightStage]
	free := b.goal(inflightStage) - inflight.used()
	var needA, needI int
	defer func() {
		if needA > 0 {
			b.allow(activeStage, base, needA, base == 0 && needA > activeBudget && len(g.items) == 1)
		}
		if wal && needI > 0 {
			b.permit(inflightStage, needI, inflight.used() == 0 && needI > free && len(g.items) == 1)
		}
	}()
	first := s.assignedLSN() + 1
	// A queue block owns exactly one input page. History results and
	// deferred rows may interleave blocks. Use two distinct coordinator
	// marks: a page seen in I may not have contributed a new row to A yet.
	s.planGeneration += 2
	seen, fresh := s.planGeneration-1, s.planGeneration
	var window int64
	var plan publication
	var held, active, n int
	for j, it := range g.items {
		r := &it.record
		pg := r.page
		newPage := pg.selected != fresh
		index, extra := 0, 0
		if wal {
			extra = walItemBytes
			if j == 0 {
				extra += s.opts.walDescriptorBytes()
			}
			if newPage && pg.selected != seen {
				pg.selected = seen
				if it.block.share.refs[inflightStage] == 0 {
					held += it.block.bytes
				}
				if pg.share.refs[inflightStage] == 0 {
					held += pg.bytes
				}
			}
		}
		direct := false
		if it.fresh {
			if plan.direct {
				return plan, j, n
			}
			lsn := first + uint64(n)
			w := geoWindow(r.Time)
			index = headRowBytes
			if n == 0 || lsn%locationRows == 0 || w != window {
				index += headBaseBytes
			}
			window = w
			if newPage && (wal || pg.share.refs[activeStage] == 0) {
				pg.selected = fresh
				active += pg.bytes
			}
			direct = n == 0 && pg.bytes+index > s.opts.ActiveHeadBytes
			if direct {
				index = 0
			} else {
				needA = active + plan.index + index
				if needA > activeBudget && (j != 0 || base != 0) {
					if needA <= b.accounts[activeStage].left() {
						plan.waiting = activeStage
					}
					return plan, j, n
				}
			}
			if wal {
				extra += walFreshBytes
			}
		}
		if wal {
			needI = held + plan.private + plan.index + index + extra
			if needI > free && (j != 0 || inflight.used() != 0 || needI > inflight.left()) {
				if needI <= inflight.left() {
					plan.waiting = inflightStage
				}
				return plan, j, n
			}
		}
		if it.fresh {
			n++
			plan.direct = direct
		}
		plan.index += index
		plan.private += extra
		plan.retained = held
	}
	return plan, len(g.items), n
}

// A suffix may include a duplicate or conflict dependent on the first
// excluded observation. Its earlier tentative ID must never survive the cut.
func (s *Store) returnSuffix(g *commitGroup, cut, rows int) {
	tail := g.items[cut:]
	var next itemQueue
	for _, i := range tail {
		next.push(i)
		i.err = nil
		i.fresh = false
	}
	next.join(s.carry)
	s.carry = next
	clear(tail)
	g.items = g.items[:cut]
	clear(g.fresh[rows:])
	g.fresh = g.fresh[:rows]
}

func (s *Store) advanceWork() {
	if s.metrics != nil {
		s.observeBacklog()
	}
	s.startWork()
	select {
	case result := <-s.maintenance:
		s.finishWork(result)
	case res := <-s.history.results:
		s.receiveHistory(res)
	case <-s.wake:
	case <-s.pipeline.firstDone():
	case <-time.After(10 * time.Millisecond):
	}
}

// The coordinator can always progress an already dispatched group through
// the protected flush channel. The one-second deadline is for Q alone.
func (s *Store) reservePrefix(g *commitGroup) (publication, error) {
	var started time.Time
	var checked uint64
	for {
		if s.failure != nil {
			return publication{}, s.failure
		}
		plan, cut, n := s.planPublication(g)
		if cut > 0 {
			if cut < len(g.items) {
				s.returnSuffix(g, cut, n)
				if s.pipeline != nil && n != 0 {
					g.plan = walPlan{trigger: "admission", sealed: time.Now()}
					if err := g.plan.add(s.assignedLSN()+1, g.fresh); err != nil {
						return publication{}, err
					}
				}
			}
			if n == 0 {
				return plan, nil
			}
			if s.opts.ParallelParts {
				s.reservePart(&plan, g)
				return plan, nil
			}
			if s.pipeline == nil {
				if !plan.direct {
					plan.pages = preparePages(s.last+1, g.fresh, g.items)
				}
				if !s.takeActive(&plan, g.items) {
					return publication{}, errors.New("publishing in Geo memory exceeded planned size")
				}
				return plan, nil
			}
			b := s.budget
			b.mu.Lock()
			b.promise(queueStage, -len(g.items)*s.opts.queueReservationBytes())
			b.moveInput(g.items, queueStage, inflightStage)
			b.private(inflightStage, plan.index+plan.private)
			b.movable[inflightStage] += plan.index
			b.commit(queueStage, inflightStage)
			b.mu.Unlock()
			for _, i := range g.items {
				i.stage = inflightStage
			}
			if !plan.direct {
				plan.pages = preparePages(s.assignedLSN()+1, g.fresh, g.items)
			}
			s.mu.Lock()
			s.leaveQueue(g.items)
			s.wakeAdmission()
			s.mu.Unlock()
			return plan, nil
		}
		if started.IsZero() {
			started = time.Now()
			if m := s.metrics; m != nil {
				resource := "active"
				switch {
				case plan.partSlotsFull:
					resource = "part_slots"
				case plan.waiting == partStage:
					resource = "memory_parts"
				case s.pipeline != nil:
					resource = "wal_inflight"
				}
				defer m.observeWait(resource, started)
			}
		}
		if time.Since(g.items[0].waitStart(started)) >= time.Second {
			return publication{}, ErrBusy
		}
		if s.pipeline != nil {
			before := s.pipeline.count
			if before == 0 && plan.waiting != partStage {
				return publication{}, ErrTooLarge
			}
			if before > 0 {
				head := s.pipeline.at(0)
				s.pipeline.retireReady(s)
				if before > s.pipeline.count || head != s.pipeline.at(0) {
					continue
				}
			}
			if plan.waiting != partStage && !g.items[0].yielded && s.trySmallerGroup(g, &checked) {
				g.plan = walPlan{trigger: "admission", sealed: time.Now()}
				if err := g.plan.add(s.assignedLSN()+1, g.fresh); err != nil {
					return publication{}, err
				}
				continue
			}
		}
		// Count pressure is rechecked by the scheduler after draining
		// completed jobs. A stale pressure flag here could force a tiny
		// disk batch just after the previous one released many slots.
		if !plan.partSlotsFull && (s.pipeline == nil || plan.waiting == partStage) {
			s.pressure = true
		}
		// A count cap cannot be relieved by growing the byte target.
		// Record it separately and keep it out of quota feedback.
		if plan.waiting == noStage || plan.partSlotsFull {
			s.advanceWork()
		} else {
			s.budget.mu.Lock()
			s.budget.beginWait(plan.waiting, time.Now())
			s.budget.mu.Unlock()
			s.advanceWork()
			s.budget.endWait(plan.waiting)
		}
	}
}

// The private index is paid for before WAL dispatch. Transfer it and acquire
// the references to its input pages in one transaction. Only A can block it.
func (s *Store) takeActive(plan *publication, memory []*item) bool {
	b := s.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, c := range plan.pages {
		c.reference(b, activeStage, noStage)
	}
	if b.accounts[activeStage].left() < plan.index {
		for _, c := range plan.pages {
			c.reference(b, noStage, activeStage)
		}
		return false
	}
	if memory != nil {
		b.promise(queueStage, -len(memory)*s.opts.queueReservationBytes())
		memory[0].planned = true
	} else {
		b.movable[inflightStage] -= plan.index
		b.private(inflightStage, -plan.index)
	}
	b.private(activeStage, plan.index)
	b.commit(queueStage, inflightStage, activeStage)
	return true
}

func (s *Store) publishGroup(g *commitGroup) {
	if len(g.fresh) > 0 {
		plan, err := s.reservePrefix(g)
		if err == nil && len(g.fresh) > 0 {
			if job := plan.build.job; job != nil {
				job.items = g.items
			}
			err = s.publish(plan, g.fresh)
			if err != nil && plan.build.job != nil {
				s.discardPart(plan.build.job)
			}
		}
		if err != nil {
			if !errors.Is(err, ErrBusy) && !errors.Is(err, ErrTooLarge) {
				s.fail(err)
			}
			s.complete(g.items, err)
			return
		}
	}
	s.complete(g.items, nil)
}

// A direct publication is reserved for an indivisible observation larger
// than an empty A. It reaches the durable root before it can be acknowledged.
func (s *Store) publish(plan publication, rows []Record) error {
	if plan.build.job != nil {
		err := s.publishPart(plan.build.job, rows)
		if err == nil {
			s.wakeSpatial()
		}
		return err
	}
	started := time.Now()
	first := s.last + 1
	if plan.direct {
		if len(rows) != 1 {
			return errors.New("invalid Geo direct publication")
		}
		for !s.maintenanceFailed && (len(s.jobs) > 0 || len(s.flush.queue) > 0) {
			s.startPublication()
			if len(s.jobs) > 0 {
				s.finishWork(<-s.maintenance)
			}
		}
		if s.maintenanceFailed {
			return s.failure
		}
		if !s.budget.acquireWork(s.opts.FlushWorkBytes, true) {
			return errors.New("no workspace for Geo direct publication")
		}
		s.directPending = 1
		s.reportHead()
		current := geoWindow(rows[0].Time)
		if s.haveWindow {
			current = max(current, s.window)
		}
		err := s.storage.flushResident([]residentRow{{first, rows[0]}}, current)
		s.budget.releaseWork(s.opts.FlushWorkBytes)
		s.directPending = 0
		if m := s.metrics; m != nil {
			var cleanup walCleanupError
			if err == nil || errors.As(err, &cleanup) {
				m.directDurable.Set(1)
			}
		}
		if err != nil {
			s.reportHead()
			return err
		}
	}
	now := time.Now()
	s.indexMu.Lock()
	if plan.direct {
		r := rows[0]
		s.updateSummary(first, r)
		s.noteHistoricalCommit(r, first)
		w := geoWindow(r.Time)
		s.advanceWindow(w)
		s.sealed = s.storage.sealedLSN()
		if w < s.window {
			s.compact = true
		}
		s.last = first
	} else {
		for _, c := range plan.pages {
			s.attachPage(c, now, rows[c.first-first:])
		}
	}
	if m := s.metrics; m != nil {
		if plan.direct {
			m.directDurable.Set(0)
		}
		if s.pipeline != nil {
			m.syncedPending.Sub(float64(len(rows)))
		}
	}
	s.indexMu.Unlock()
	s.wakeSpatial()
	if m := s.metrics; m != nil {
		if plan.direct {
			m.flushed.Inc()
			m.persisted.WithLabelValues("direct").Inc()
		} else {
			m.unpublished.Add(float64(len(rows)))
		}
		if s.pipeline != nil {
			m.walPublish.Observe(time.Since(started).Seconds())
		}
	}
	s.lastWrite = now
	s.reportHead()
	return nil
}
