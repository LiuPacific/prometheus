// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import "context"

// The writer owns the key table. A worker receives an immutable batch of
// waiters, checks each candidate, and returns only the published LSN and its
// individual decisions. The disk observation never moves into the commit loop.
type historyWork struct {
	key              observationID
	name             string
	through, lsn     uint64
	waiting          []*item
	refs             int
	known, scheduled bool
}

type historyResult struct {
	work  *historyWork
	items []*item
	lsn   uint64
	err   error
}

const historyWorkers = 2

type historyQueue struct {
	keys         map[observationID]*historyWork
	pending      []*historyWork
	ready        []*item
	results      chan historyResult
	active       int
	scratchBytes int // Per-worker maximum heap buffer, reserved in the Head work budget.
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

func (s *Store) startHistory() {
	h := &s.history
	for len(h.pending) > 0 && h.active < historyWorkers {
		w := h.pending[0]
		h.pending[0] = nil
		h.pending = h.pending[1:]
		h.active++
		result := historyResult{work: w, items: w.waiting, lsn: w.lsn}
		w.waiting = nil
		if s.metrics != nil {
			s.metrics.historyScratch.Add(float64(h.scratchBytes))
		}
		go func() {
			if result.lsn == 0 {
				hits, err := s.log.sealedRange(context.Background(), w.name, w.key.time, w.key.time, w.through)
				result.err = err
				if len(hits) > 0 {
					result.lsn = hits[0]
				}
			}
			if result.err == nil && result.lsn != 0 {
				for _, i := range result.items {
					i.equal, result.err = s.log.equalColdRecord(result.lsn, i.record, h.scratchBytes)
					if result.err != nil {
						break
					}
					i.compared = true
				}
			}
			h.results <- result
		}()
	}
}

func (s *Store) receiveHistory(res historyResult) {
	h, w := &s.history, res.work
	h.active--
	w.scheduled = false
	if s.metrics != nil {
		s.metrics.historyScratch.Sub(float64(h.scratchBytes))
	}
	if res.err != nil {
		s.fail(res.err)
		s.complete(res.items, res.err)
		s.complete(w.waiting, res.err)
		w.waiting = nil
		return
	}
	w.known, w.lsn = true, res.lsn
	h.ready = append(h.ready, res.items...)
	if res.lsn == 0 {
		// Everyone behind this ticket observes the same absence. The first
		// successful commit supplies its real LSN to any unfinished waiter.
		h.ready = append(h.ready, w.waiting...)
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
