// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import "time"

// The coordinator owns the pool and all page borrows. Counts are per
// writer. In legacy frame mode the lane also returns completed blocks.
type walBlockPool struct {
	initial, count, size int
	peak, quiet, high    int
	retry                time.Time
}

func (p *walPipeline) acquireBlock(s *Store, lane int) *walBuffer {
	return p.borrowBlock(s.budget, lane, func() bool {
		return p.count+1 < p.window() && !s.draining && !s.maintenanceFailed &&
			(p.count == 0 || time.Since(p.at(0).dispatched) < 2*quotaPeriod)
	})
}

func (p *walPipeline) borrowBlock(b *ledger, lane int, mayGrow func() bool) *walBuffer {
	w := &p.writers[lane]
	buf := <-w.free
	q := &p.pool
	used := q.count - len(w.free)
	q.peak = max(q.peak, used)
	if used > q.high {
		q.high = used
		if m := p.disk.metrics; m != nil {
			m.walBusyPeak.Set(float64(used))
		}
	}
	if used < q.count-q.count/4 || q.count == cap(w.free) || b.fixed || !mayGrow() {
		return buf
	}
	now := time.Now()
	if now.Before(q.retry) {
		return buf
	}
	q.retry = now.Add(quotaPeriod)
	// Do not amplify a stuck sync or a blocked publication. The periodic
	// controller also tracks the ages of downstream stages.
	unit := len(p.writers) * q.size
	b.mu.Lock()
	a := &b.samples[bufferStage]
	a.attempts++
	if b.reclaiming || b.pressureWaiters != 0 || !b.downstreamOK(inflightStage) {
		a.bypass++
		b.mu.Unlock()
		return buf
	}
	add := min(cap(w.free)-q.count, 3*q.count, b.targetRoom()/unit, b.room(bufferStage)/unit)
	if add <= 0 {
		a.global++
		b.mu.Unlock()
		return buf
	}

	// Reserve a whole set across lanes before allocation. No allocation,
	// channel operations or metrics registration under the ledger lock.
	n := add * unit
	b.promise(bufferStage, n)
	b.setGoal(bufferStage, (q.count+add)*unit, false)
	b.commit(bufferStage)
	b.mu.Unlock()
	if m := p.disk.metrics; m != nil {
		m.walGrowBusy.Set(float64(used))
		m.walGrowFrom.Set(float64(q.count))
	}
	for i := range p.writers {
		dst := &p.writers[i]
		for j := range add {
			if last := len(dst.dormant) - 1; last >= 0 {
				block := dst.dormant[last]
				dst.dormant[last] = nil
				dst.dormant = dst.dormant[:last]
				block.data = make([]byte, q.size)
				if block.capacity != nil {
					block.capacity.Set(float64(q.size))
				}
				dst.free <- block
			} else {
				block := newWALBuffer(q.size, i, q.count+j, p.disk.metrics)
				block.elastic = true
				dst.free <- &block
			}
		}
	}
	q.count += add
	q.quiet = 0
	b.mu.Lock()
	b.promise(bufferStage, -n)
	b.private(bufferStage, n)
	b.commit(bufferStage)
	b.mu.Unlock()
	return buf
}

// Check the high water mark of *occupied* blocks, not the ledger's physical
// allocation (which stays charged even while a buffer is free). Leave the
// initial blocks in rotation. The coordinator has exclusive access to the
// free list during trimming. Writers may still return more idle pages.
func (s *Store) trimWALBlocks(now time.Time) {
	p := s.pipeline
	if p == nil {
		return
	}
	if p.pool.count == p.pool.initial {
		return
	}
	q := &p.pool
	peak := q.peak
	q.peak = 0
	drop := q.count - max(q.initial, (q.count+1)/2)
	for i := range p.writers {
		free := len(p.writers[i].free)
		peak = max(peak, q.count-free)
		drop = min(drop, free-q.initial)
	}
	b := s.budget
	b.mu.Lock()
	// A head stalled for two ticks cannot be unblocked by buffering
	// more writes. Give unused slots back early in that case as well.
	pressure := b.pressureWaiters > 0 || b.reclaiming || b.walStalled
	b.mu.Unlock()
	if peak > q.count/4 {
		q.quiet = 0
	} else {
		q.quiet++
	}
	if drop <= 0 || !pressure && q.quiet < 8 {
		return
	}
	for i := range p.writers {
		w := &p.writers[i]
		for left := drop; left > 0; {
			buf := <-w.free
			if !buf.elastic {
				w.free <- buf
				continue
			}
			buf.data = nil
			if buf.capacity != nil {
				buf.capacity.Set(0)
			}
			w.dormant = append(w.dormant, buf)
			left--
		}
	}
	q.count -= drop
	q.quiet = 0
	q.retry = now.Add(quotaPeriod)
	unit := len(p.writers) * q.size
	b.mu.Lock()
	b.private(bufferStage, -drop*unit)
	b.setGoal(bufferStage, q.count*unit, false)
	b.commit(bufferStage)
	b.mu.Unlock()
}
