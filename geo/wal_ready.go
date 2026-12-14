// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"slices"
	"time"
)

// A second visit to a deferred row must not renew its admission deadline.
// Allocate this timestamp only for rows that really had to wait.
func (i *item) waitStart(now time.Time) time.Time {
	if i.blocked == nil {
		i.blocked = &now
	}
	return *i.blocked
}

// Called only for a zero-length prefix while earlier groups still occupy I.
// Try a single independent observation from the current finite snapshot. The
// large row becomes the next priority and cannot yield twice. No LSN or WAL
// definition has been assigned for this group yet.
func (s *Store) trySmallerGroup(g *commitGroup, checked *uint64) bool {
	spare := s.budget.snapshot()[inflightStage].left()
	if spare <= s.opts.walDescriptorBytes()+walItemBytes+walFreshBytes {
		return false
	}
	s.mu.Lock()
	if s.enqueueSeq == *checked {
		s.mu.Unlock()
		return false
	}
	*checked = s.enqueueSeq
	it := s.independentRow(g, spare)
	s.mu.Unlock()
	if it == nil {
		return false
	}
	g.items[0].yielded = true
	s.returnSuffix(g, 0, 0)
	g.reset()
	it.fresh, it.err = false, nil
	g.items, g.oldest = append(g.items, it), it.batch.queued
	s.stage(g, 0)
	if s.metrics != nil {
		s.metrics.inflightYields.Inc()
	}
	return true
}

// Inspect the same order as takeAvailable. Only the first occurrence of a
// series can pass. Do not start a cold lookup or race a pending definition
// in order to save space. Use the full page size even when already shared.
func (s *Store) independentRow(g *commitGroup, spare int) *item {
	blocked := make(map[string]struct{})
	canPass := func(i *item) bool {
		r := &i.record
		_, seen := blocked[r.Series]
		blocked[r.Series] = struct{}{}
		if seen || i == g.items[0] || i.history != nil || s.pipeline.defining[r.Series] || len(s.pipeline.waiting[r.Series]) != 0 {
			return false
		}
		if ss := s.summaries[r.Series]; ss != nil && (ss.pendingRows != 0 || r.Time <= ss.maxTime) {
			return false
		}
		need := r.page.bytes + i.block.bytes + s.opts.walDescriptorBytes() + walItemBytes + walFreshBytes
		if r.page.bytes+headBaseBytes+headRowBytes <= s.opts.ActiveHeadBytes {
			need += headBaseBytes + headRowBytes
		}
		return need <= spare
	}
	for _, q := range []*[]*item{&g.items, &s.carry, &s.history.ready} {
		for j, i := range *q {
			if canPass(i) {
				*q = slices.Delete(*q, j, j+1)
				return i
			}
		}
	}
	var pos [2]int
	for pos[0] < len(s.queues[0]) || pos[1] < len(s.queues[1]) {
		c := 0
		if pos[0] == len(s.queues[0]) || pos[1] < len(s.queues[1]) && s.queues[1][pos[1]].ordinal < s.queues[0][pos[0]].ordinal {
			c = 1
		}
		j := pos[c]
		i := s.queues[c][j]
		if canPass(i) {
			s.queues[c] = slices.Delete(s.queues[c], j, j+1)
			return i
		}
		pos[c]++
	}
	return nil
}
