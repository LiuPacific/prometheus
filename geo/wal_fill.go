// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import "time"

// Each non-empty slot has one deadline. Finish the finite snapshot already
// selected at expiry, even under backlog. Never wait for another snapshot
// after that deadline or once the next observation no longer fits.
func (s *Store) sealWAL(g *commitGroup, more, closing bool) (bool, error) {
	if len(g.fresh) == 0 {
		return true, nil
	}
	reason := g.plan.trigger
	if g.plan.end() < len(g.fresh) {
		plan, err := fitWAL(s.assignedLSN()+1, g.fresh, g.plan, s.opts.WALBufferBytes)
		if err != nil {
			return false, err
		}
		g.plan = plan
		if fit := plan.end(); fit < len(g.fresh) {
			s.deferSuffix(g, fit)
			reason = "next"
		}
	}
	delay := time.Until(g.oldest.Add(s.opts.GroupWait))
	switch {
	case g.plan.bytes > s.opts.WALBufferBytes:
		reason = "oversize"
	case g.plan.bytes == s.opts.WALBufferBytes:
		reason = "full"
	case reason != "":
	case more:
		return false, nil
	case closing:
		reason = "shutdown"
	case s.opts.WALPageWait > 0:
		reason = "page"
	case delay <= 0:
		reason = "deadline"
	case s.pipeline.segmentBytes >= s.pipeline.segmentLimit:
		reason = "rotation"
	default:
		waiting := time.Now()
		timer := time.NewTimer(delay)
		var history *historyResult
		var work *maintenanceResult
		select {
		case <-timer.C:
		case <-s.pipeline.firstDone():
		case <-s.wake:
		case res := <-s.history.results:
			history = &res
		case result := <-s.maintenance:
			work = &result
		}
		timer.Stop()
		if s.metrics != nil {
			s.metrics.walWait.Observe(time.Since(waiting).Seconds())
		}
		if history != nil {
			s.receiveHistory(*history)
		}
		if work != nil {
			s.finishWork(*work)
		}
		return false, nil
	}
	g.plan.trigger, g.plan.sealed = reason, time.Now()
	return true, nil
}

// Uncompressed column lengths never decrease as rows are appended. Try the
// whole candidate first, then search only the newly staged suffix. A single
// oversized observation retains its own frame and streams through one buffer.
func fitWAL(first uint64, rows []Record, previous walPlan, capacity int) (walPlan, error) {
	var candidate walPlan
	if err := candidate.add(first, rows); err != nil {
		return walPlan{}, err
	}
	if candidate.bytes <= capacity || len(rows) == 1 {
		return candidate, nil
	}
	// Each probe measures the entire prefix, including previously fitted
	// pages. Interpolate between exact byte counts for regular Point rows.
	// Only an exact measurement can move a boundary. Limit speculative
	// probes so a wide scan or late series definitions cannot turn the
	// remaining search into a linear walk.
	for probe := 0; previous.end()+1 < candidate.end(); probe++ {
		span := candidate.end() - previous.end()
		step := span / 2
		if probe < 3 && previous.bytes < capacity {
			fraction := float64(capacity-previous.bytes) / float64(candidate.bytes-previous.bytes)
			step = max(1, min(span-1, int(fraction*float64(span))))
		}
		var part walPlan
		if err := part.add(first, rows[:previous.end()+step]); err != nil {
			return walPlan{}, err
		}
		if part.bytes <= capacity || part.end() == 1 {
			previous = part
		} else {
			candidate = part
		}
	}
	return previous, nil
}

// Items after the first excluded new observation can depend on it (including
// same-key retries). Keep their original order and queue reservations. Rerun
// staging against the published prefix before assigning any new series IDs.
func (s *Store) deferSuffix(g *commitGroup, fit int) {
	cut := 0
	for ; cut < len(g.items); cut++ {
		if g.items[cut].fresh {
			if fit == 0 {
				break
			}
			fit--
		}
	}
	s.returnSuffix(g, cut, g.plan.end())
}
