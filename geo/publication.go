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
	walItemBytes         = int(unsafe.Sizeof((*item)(nil)))
	recordBytes          = int(unsafe.Sizeof(Record{}))
	walFreshBytes        = recordBytes + 64
)

type publication struct {
	pages                    []*headPage
	index, private, retained int
	direct                   bool
}

// The WAL admission calculation uses the *empty* Active limit. The current
// balance is relevant only at publication, or for the memory-only path.
// Existing item and geometry arrays move by reference, not by copying rows.
func (s *Store) planPublication(g *commitGroup) (publication, int, int) {
	b := s.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	wal := s.pipeline != nil
	a := b.accounts[activeStage].left()
	if wal {
		a = s.opts.ActiveHeadBytes
	}
	free := b.accounts[inflightStage].left()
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
				extra += groupDescriptorBytes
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
			} else if active+plan.index+index > a {
				return plan, j, n
			}
			if wal {
				extra += walFreshBytes
			}
		}
		if wal && held+plan.private+plan.index+index+extra > free {
			return plan, j, n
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
	for _, i := range tail {
		i.err = nil
		i.fresh = false
	}
	next := make([]*item, 0, len(tail)+len(s.carry))
	s.carry = append(append(next, tail...), s.carry...)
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
			b.promise(queueStage, -len(g.items)*queuePlanBytes)
			b.moveInput(g.items, queueStage, inflightStage)
			b.private(inflightStage, plan.index+plan.private)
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
				if s.pipeline != nil {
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
			if before == 0 {
				return publication{}, ErrTooLarge
			}
			s.pipeline.retireReady(s)
			if before > s.pipeline.count {
				continue
			}
			if !g.items[0].yielded && s.trySmallerGroup(g, &checked) {
				g.plan = walPlan{trigger: "admission", sealed: time.Now()}
				if err := g.plan.add(s.assignedLSN()+1, g.fresh); err != nil {
					return publication{}, err
				}
				continue
			}
		} else {
			s.pressure = true
		}
		s.advanceWork()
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
		b.promise(queueStage, -len(memory)*queuePlanBytes)
		memory[0].planned = true
	} else {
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
			err = s.publish(plan, g.fresh)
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
