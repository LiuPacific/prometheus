// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"

	"go.uber.org/atomic"
)

// The writer owns the key table. A worker receives an immutable batch of
// waiters, checks each candidate, and returns only the published LSN and its
// individual decisions. The disk observation never moves into the commit loop.
type historyWork struct {
	key              observationID
	name             string
	through, lsn     uint64
	waiting          []*item
	current          *historyRead
	refs             int
	known, scheduled bool
}

// A read is also the generation token. A canceled read keeps its worker
// and input references until I/O returns, even if the key gets a new read.
type historyRead struct {
	work      *historyWork
	items     []*item
	slot      int
	firstLive int // advanced only by the commit loop
}

type historyResult struct {
	*historyRead
	scratch      *historyScratch
	through, lsn uint64
	equal        []bool
	err          error
}

const historyWorkers = 2

type historyQueue struct {
	keys          map[observationID]*historyWork
	pending       []*historyWork
	ready         itemQueue
	results       chan historyResult
	cancellations atomic.Bool
	reading       [historyWorkers]*historyRead
	idle          [historyWorkers]*historyScratch // Owned by the coordinator when idle.
}

func (h *historyQueue) schedule(w *historyWork) {
	if !w.scheduled && len(w.waiting) > 0 {
		w.scheduled = true
		h.pending = append(h.pending, w)
	}
}

func (h *historyQueue) wait(k observationID, i *item, through, lsn uint64) {
	if h.keys == nil {
		h.keys = make(map[observationID]*historyWork)
		h.results = make(chan historyResult, historyWorkers)
	}
	w := h.keys[k]
	if w == nil {
		w = &historyWork{key: k, name: i.record.Series, through: through, lsn: lsn}
		h.keys[k] = w
	}
	if i.history == nil {
		w.refs++
		i.history = w
	}
	w.waiting = append(w.waiting, i)
	h.schedule(w)
}

// Skip only canceled inputs. Another live request for this key keeps
// sharing the old lookup and must still win ahead of later retransmissions.
func (h *historyQueue) retireCanceled() {
	for _, r := range h.reading {
		if r == nil || r.work.current != r {
			continue
		}
		for r.firstLive < len(r.items) && r.items[r.firstLive].batch.canceled.Load() {
			r.firstLive++
		}
		if r.firstLive == len(r.items) {
			w := r.work
			w.current = nil
			w.scheduled = false
			h.schedule(w)
		}
	}
}

func (s *Store) startHistory() {
	h := &s.history
	for slot, r := range h.reading {
		if r != nil {
			continue
		}
		for len(h.pending) > 0 {
			w := h.pending[0]
			h.pending[0] = nil
			h.pending = h.pending[1:]
			items := w.waiting[:0]
			for _, i := range w.waiting {
				if i.batch.canceled.Load() {
					s.complete([]*item{i}, context.Canceled)
				} else {
					items = append(items, i)
				}
			}
			clear(w.waiting[len(items):])
			w.waiting = nil
			if len(items) == 0 {
				w.scheduled = false
				continue
			}
			w.current = &historyRead{work: w, items: items, slot: slot}
			h.reading[slot] = w.current
			result := historyResult{historyRead: w.current, lsn: w.lsn, through: w.through, scratch: h.idle[slot]}
			h.idle[slot] = nil
			if s.metrics != nil {
				s.metrics.historyScratch.Add(float64(historyScratchBytes))
			}
			go s.readHistory(result)
			break
		}
	}
}

// Only immutable keys and bodies are read by a worker. The coordinator
// applies individual decisions after checking that this ticket still owns
// the key. The result bitmap is covered by the queue's per-item plan.
func (s *Store) readHistory(res historyResult) {
	if res.lsn == 0 {
		w := res.work
		hits, err := s.log.sealedRange(context.Background(), w.name, w.key.time, w.key.time, res.through)
		res.err = err
		if len(hits) > 0 {
			res.lsn = hits[0]
		}
	}
	if res.err == nil && res.lsn != 0 {
		if res.scratch == nil {
			res.scratch = s.makeHistoryScratch()
		}
		res.equal = make([]bool, len(res.items))
		for j, i := range res.items {
			res.equal[j], res.err = s.log.equalColdRecord(res.lsn, i.record, res.scratch)
			if res.err != nil {
				break
			}
		}
	}
	s.history.results <- res
}

func (s *Store) receiveHistory(res historyResult) {
	h, w := &s.history, res.work
	h.reading[res.slot] = nil
	h.idle[res.slot] = res.scratch
	if s.metrics != nil {
		s.metrics.historyScratch.Sub(float64(historyScratchBytes))
	}
	if res.err != nil {
		s.fail(res.err)
	}
	if w.current != res.historyRead {
		// A retired miss must never overwrite a newer publication. Report
		// real storage failures even for a ticket whose caller has left.
		err := res.err
		if err == nil {
			err = context.Canceled
		}
		s.complete(res.items, err)
		return
	}
	w.current = nil
	w.scheduled = false
	if res.err != nil {
		s.complete(res.items, res.err)
		s.complete(w.waiting, res.err)
		w.waiting = nil
		return
	}
	w.known = true
	if w.lsn == 0 {
		w.lsn = res.lsn
	}
	if res.lsn != 0 && res.lsn == w.lsn {
		for j, i := range res.items {
			i.compared = true
			i.equal = res.equal[j]
		}
	}
	for _, i := range res.items {
		h.ready.push(i)
	}
	if w.lsn == 0 {
		// Everyone behind this ticket observes the same absence. The first
		// successful commit supplies its real LSN to any unfinished waiter.
		for _, i := range w.waiting {
			h.ready.push(i)
		}
		w.waiting = nil
	} else {
		h.schedule(w)
	}
}

func (h *historyQueue) release(i *item) {
	if w := i.history; w != nil {
		w.refs--
		if w.refs == 0 {
			delete(h.keys, w.key)
		}
	}
}

func (s *Store) noteHistoricalCommit(r Record, n uint64) {
	if w := s.history.keys[observationID{r.SeriesID, r.Time}]; w != nil {
		w.known, w.lsn = true, n
	}
}
