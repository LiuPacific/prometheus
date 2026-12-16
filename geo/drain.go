// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"time"
)

// Drain makes the observations already visible to the caller durable in
// the disk catalog, including in memory mode. Later writes may proceed.
// Canceling the wait does not cancel a batch already handed to a worker.
func (s *Store) Drain(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	if s.failure != nil {
		err := s.failure
		s.mu.Unlock()
		return err
	}
	if s.closing {
		s.mu.Unlock()
		return errClosed
	}
	// At most one pending generation and one in progress, even if many
	// clients request a drain while disk I/O is stalled.
	req := s.nextDrain.Load()
	if req == nil {
		req = &drainRequest{done: make(chan struct{})}
		s.nextDrain.Store(req)
		s.signal()
	}
	s.mu.Unlock()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-req.done:
		return req.err
	case <-s.done:
		return s.failure
	}
}

type drainRequest struct {
	done    chan struct{}
	err     error
	through uint64
}

// Only the coordinator advances drain generations. The snapshot is taken
// after the final caller joined, so a completed earlier drain can never
// satisfy a later request for newly visible data.
func (s *Store) checkDrain() {
	for {
		if s.drain == nil {
			if s.nextDrain.Load() == nil {
				return
			}
			s.mu.Lock()
			s.drain = s.nextDrain.Swap(nil)
			s.mu.Unlock()
			s.drain.through = s.last
			s.freezeThrough(time.Time{})
		}
		if s.failure == nil && s.unpublishedThrough(s.drain.through) {
			return
		}
		s.budget.mu.Lock()
		s.budget.dropBlocks()
		s.budget.dropIndexes()
		s.budget.mu.Unlock()
		s.drain.err = s.failure
		close(s.drain.done)
		s.drain = nil
	}
}

func (s *Store) unpublishedThrough(lsn uint64) bool {
	if c := s.oldestUnflushed; c != nil && c.first <= lsn {
		return true
	}
	for _, state := range s.parts {
		p := state.part
		// A partially handed-off part keeps its original reverse index.
		// Finishing its bounded remaining span is conservative.
		if p.rows[p.byLSN[0]].sequence <= lsn {
			return true
		}
	}
	for _, batch := range s.flush.queue {
		// Early release makes the rows readable, not durable.
		if batch.first <= lsn {
			return true
		}
	}
	return false
}
