// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"slices"
	"time"
)

// The short rate window is updated by the coordinator only. Prediction is
// disabled until both the installation and release samples are meaningful.
type partFlow struct {
	second   int64
	age      int
	influx   [10]int
	releases [64]time.Duration
	count    int
	lag      time.Duration
}

func (f *partFlow) install(now time.Time, n int) {
	sec := now.Unix()
	if f.second == 0 || sec < f.second || sec-f.second > 10 {
		clear(f.influx[:])
		f.second = sec
		f.age = 0
	}
	for f.second < sec {
		f.second++
		f.influx[f.second%10] = 0
		f.age = min(f.age+1, 10)
	}
	f.influx[sec%10] += n
}

func (f *partFlow) release(elapsed time.Duration) {
	f.releases[f.count%len(f.releases)] = elapsed
	f.count++
	if f.count < 8 {
		return
	}
	lags := f.releases
	n := min(f.count, len(lags))
	slices.Sort(lags[:n])
	f.lag = lags[(n*95+99)/100-1]
}

func (f *partFlow) predict(now time.Time, o StoreOptions, remaining int) bool {
	f.install(now, 0)
	if f.age < 10 || f.count < 8 {
		return false
	}
	var bytes float64
	for _, n := range f.influx {
		bytes += float64(n)
	}
	reserve := min(float64(o.MemoryPartsBytes/2), bytes/10*f.lag.Seconds())
	return remaining <= o.MemoryPartTargetBytes+int(reserve)
}

func (s *Store) sealForPressure() {
	if s.active.first != nil {
		s.indexMu.Lock()
		s.seal(s.active.first.buffer, "pressure")
		s.indexMu.Unlock()
	}
}

// A group that already contributes at least 1/32 of a disk batch needs
// only the final disk merge. Never copy a partially consumed index.
// A small explicit flush target still admits pairs of single rows.
func (s *Store) smallL0(p *memoryPartState) bool {
	return p.l0 && p.part.firstReadable == 0 && len(p.part.windows) == 1 &&
		p.part.count() < max(2, s.opts.FlushBatchRows/32) && p.part.logicalBytes < max(4096, s.opts.FlushBatchBytes/32)
}

func (s *Store) startWork() {
	s.adjustQuotas(time.Now())
	s.budget.trimRecent()
	for range len(s.maintenance) {
		s.finishWork(<-s.maintenance)
	}
	if s.maintenanceFailed {
		return
	}
	s.startPublication()
	pressure := s.pressure
	s.pressure = false
	if pressure {
		s.sealForPressure()
	}
	var blocked installBlock
	for len(s.jobs) < s.opts.BackgroundConcurrency {
		now := time.Now()
		var local [128]*memoryPartState
		available := local[:0]
		due := false
		var rows, payload, small int
		var oldest time.Time
		for _, p := range s.parts {
			if p.busy {
				continue
			}
			available = append(available, p)
			if s.opts.ParallelParts {
				rows += p.part.count() - p.part.firstReadable
				payload += p.part.logicalBytes
				if s.smallL0(p) {
					small++
					if oldest.IsZero() || p.part.oldest.Before(oldest) {
						oldest = p.part.oldest
					}
				}
			}
			due = due || !now.Before(p.part.oldest.Add(s.opts.FlushInterval))
		}
		s.budget.mu.Lock()
		space := s.budget.accounts[partStage]
		space.limit = s.budget.goal(partStage)
		global := s.budget.free()
		stalled := global < 0 || s.budget.pressureWaiters > 0
		s.budget.mu.Unlock()
		if stalled && !pressure {
			pressure = true
			s.sealForPressure()
		}
		n := len(s.parts) + s.pendingParts
		reason := s.flushReason(now, n, space, due, pressure || global <= 0)
		if reason == "" && s.opts.ParallelParts {
			switch {
			case rows >= s.opts.FlushBatchRows || payload >= s.opts.FlushBatchBytes:
				reason = "batch"
			case len(available) >= s.opts.MemoryPartsTargetCount:
				reason = "count"
			case !s.lastWrite.IsZero() && now.Sub(s.lastWrite) >= 250*time.Millisecond && (s.pipeline == nil || s.pipeline.count == 0):
				reason = "idle"
			}
		}
		if s.opts.ParallelParts && reason == "count" && len(s.flush.queue) > 0 &&
			len(available) < s.opts.MemoryPartsTargetCount && rows < s.opts.FlushBatchRows/2 && payload < s.opts.FlushBatchBytes/2 {
			// The occupied slots are mostly in-flight inputs. Let the
			// preceding batch release its slots before creating a tiny
			// one that would need another sync. Byte pressure, age and
			// drains always bypass this rule.
			reason = ""
		}
		need := reason != ""
		if len(available) > 0 && need && s.canBuildFlush() && s.dispatchFlush(available, reason) {
			continue
		}
		if c := s.ready.first; c != nil {
			// Previously sealed pages may have stayed in A while F was full.
			if c.stage == activeStage {
				s.freezePage(c)
			}
			if s.wantHeadBuild(need, now) {
				blocked = s.startHeadBuild()
				if blocked == installOK {
					continue
				}
				if len(available) > 0 && s.canBuildFlush() && s.dispatchFlush(available, "install") {
					continue
				}
				// The only remaining input cannot become a part (for example an
				// indivisible scan larger than U). Use the regular publication queue.
				if len(s.parts) == 0 && s.pendingParts == 0 && s.canBuildFlush() && s.dispatchSealed() {
					continue
				}
			}
			break
		}
		if !need {
			if s.opts.ParallelParts {
				// Never re-merge an L1. Large batches are already merged by
				// the disk writer, so spend CPU here only on small groups.
				if small >= 2 && (small >= s.opts.MemoryMergeMaxInputs || now.Sub(oldest) >= 25*time.Millisecond) {
					available = slices.DeleteFunc(available, func(p *memoryPartState) bool { return !s.smallL0(p) })
					if s.startMerge(available) {
						continue
					}
				}
			} else if n >= s.opts.MemoryPartsTargetCount && len(s.flush.queue) == 0 && s.startMerge(available) {
				continue
			}
		}
		if s.compact && !need && len(s.jobs) == 0 && len(s.flush.queue) == 0 && s.budget.acquireWork(s.opts.FlushWorkBytes, false) {
			s.compact = false
			job := &maintenanceJob{kind: compactDisk, window: s.window, work: s.opts.FlushWorkBytes}
			s.launch(job, func() maintenanceResult {
				did, err := s.storage.compactWindow(job.window)
				return maintenanceResult{job: job, compacted: did, err: err}
			})
		}
		break
	}
	s.reportBuildStall(blocked, pressure)
	s.reportHead()
}

// Update the high/low water state even when a drain or overdue input
// has priority. An empty reason means no disk batch is due. Count only the
// primary trigger once a worker and its workspace have actually been admitted.
func (s *Store) flushReason(now time.Time, n int, space account, expired, pressure bool) string {
	o := s.opts
	o.MemoryPartsBytes = space.limit
	if o.autoPartFlush && s.budget != nil {
		o.MemoryPartsFlushBytes = space.limit * 3 / 4
	}
	predict := s.flow.predict(now, o, space.left())
	var reason string
	switch {
	case !o.ParallelParts && n >= s.opts.MemoryPartsMaxCount:
		reason = "count"
	case space.used() >= o.MemoryPartsFlushBytes:
		reason = "capacity"
	case predict:
		reason = "prediction"
	}
	switch {
	case reason != "":
		s.reclaiming = true
	case space.used() <= o.MemoryPartsFlushBytes*2/3 && n <= s.opts.MemoryPartsTargetCount:
		s.reclaiming = false
	case s.reclaiming:
		reason = "reclaim"
	}
	// The parallel path counts pending outputs as well as visible
	// inputs. A full set of slots need not mean byte pressure. Recheck
	// the count at each turn without latching the byte low-water state.
	if reason == "" && o.ParallelParts && n >= o.MemoryPartsMaxCount {
		reason = "count"
	}
	switch {
	case s.draining:
		return "close"
	case s.drain != nil:
		return "drain"
	case expired:
		return "age"
	case pressure:
		return "pressure"
	}
	return reason
}

func (s *Store) wantHeadBuild(urgent bool, now time.Time) bool {
	return urgent || s.readyBytes >= s.opts.MemoryPartTargetBytes || now.Sub(s.readySince) >= 10*time.Millisecond || now.Sub(s.ready.first.born) >= s.opts.FlushInterval
}

func (s *Store) reportBuildStall(blocked installBlock, pressure bool) {
	if s.metrics == nil {
		return
	}
	// A predictive or low-water flush leaves room to install new Parts.
	// Only an actual rejection or exhausted slot can delay a ready build.
	c := s.ready.first
	switch {
	case c == nil:
		blocked = installOK
	case len(s.parts)+s.pendingParts >= s.opts.MemoryPartsMaxCount:
		blocked = installPartLimit
	case blocked == installOK && len(s.jobs) >= s.opts.BackgroundConcurrency &&
		s.wantHeadBuild(pressure || s.reclaiming || s.draining || s.drain != nil, time.Now()):
		blocked = installWorkLimit
	}
	m := s.metrics
	m.observeStall("frozen", &s.frozenBlocked, c != nil && c.stage == activeStage)
	m.observeStall("memory_parts", &s.partBlocked, blocked == installPartLimit)
	m.observeStall("background", &s.workBlocked, blocked == installWorkLimit)
	m.observeStall("global", &s.globalBlocked, blocked == installGlobalLimit)
}
