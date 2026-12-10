// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A model has real immutable builders and disk publication, but no coordinator
// goroutine. Tests advance its coordinator explicitly, without racing its jobs.
func schedulerModel(t *testing.T) *Store {
	t.Helper()
	opts := DefaultStoreOptions()
	opts.Durability = "memory"
	d, err := openGeoDisk(t.TempDir(), opts.HeadBytes, opts.Durability, true, func(uint64, Record) error { return nil })
	require.NoError(t, err)
	s := &Store{
		opts: opts, log: d, storage: d,
		resident: make(map[uint64]Record), summaries: make(map[string]*seriesSummary),
		pageOwners: make(map[*memoryPage]int), maintenance: make(chan maintenanceResult, opts.BackgroundConcurrency),
		wake: make(chan struct{}, 1), workBytes: opts.BackgroundConcurrency * d.workBytes,
	}
	d.lookupSeriesID = func(name string) uint64 {
		s.indexMu.RLock()
		defer s.indexMu.RUnlock()
		if summary := s.summaries[name]; summary != nil {
			return summary.id
		}
		return 0
	}
	t.Cleanup(func() {
		for len(s.jobs) > 0 {
			select {
			case result := <-s.maintenance:
				s.finishWork(result)
				if result.err != nil {
					t.Errorf("scheduler model cleanup: %v", result.err)
				}
			case <-time.After(5 * time.Second):
				t.Error("scheduler model job did not finish")
				return
			}
		}
		require.NoError(t, d.close())
	})
	return s
}

func schedulerFinish(t *testing.T, s *Store) maintenanceResult {
	t.Helper()
	select {
	case result := <-s.maintenance:
		s.finishWork(result)
		require.NoError(t, result.err)
		return result
	case <-time.After(5 * time.Second):
		t.Fatal("scheduler model job did not finish")
		return maintenanceResult{}
	}
}

func schedulerAddFrozen(t *testing.T, s *Store, count int) *headChunk {
	t.Helper()
	rows := memoryStoreTestRows(t, false, count)
	s.indexMu.Lock()
	defer s.indexMu.Unlock()
	for _, r := range rows {
		s.last++
		r.SeriesID, r.Time = 1, int64(s.last)
		owner := s.updateSummary(s.last, r)
		s.resident[s.last] = r
		s.addHead(owner, headKey{time: r.Time, lsn: s.last}, 0, recordPayloadSize(r), residentCharge(r))
	}
	for s.active.first != nil {
		s.freeze(s.active.first)
	}
	return s.ready.first
}

func schedulerAddPart(t *testing.T, s *Store, oldest time.Time) *memoryPartState {
	t.Helper()
	return schedulerAddPartRows(t, s, 1, oldest)
}

func schedulerAddPartRows(t *testing.T, s *Store, count int, oldest time.Time) *memoryPartState {
	t.Helper()
	rows := memoryStoreTestRows(t, false, count)
	resident := make([]residentRow, len(rows))
	s.indexMu.Lock()
	defer s.indexMu.Unlock()
	for i, r := range rows {
		s.last++
		r.SeriesID, r.Time = 1, int64(s.last)
		s.updateSummary(s.last, r)
		resident[i] = residentRow{s.last, r}
	}
	return s.ownPart(buildMemoryPart(resident, oldest), 1)
}

// Hold a worker slot at a deterministic barrier, as a slow disk compaction
// would, while the test advances builders and flushes through the other slot.
func schedulerHoldCompactor(t *testing.T, s *Store) func() {
	t.Helper()
	released := make(chan struct{})
	resume := sync.OnceFunc(func() { close(released) })
	job := &maintenanceJob{kind: compactDisk}
	s.launch(job, func() maintenanceResult {
		<-released
		return maintenanceResult{job: job}
	})
	t.Cleanup(resume)
	return resume
}

func TestMemorySchedulerFrozenBatchMaturity(t *testing.T) {
	for _, condition := range []string{"recent", "wait-elapsed", "row-target", "pressure", "deadline", "drain"} {
		t.Run(condition, func(t *testing.T) {
			s := schedulerModel(t)
			count := 1
			if condition == "row-target" {
				count = 512
			}
			chunk := schedulerAddFrozen(t, s, count)
			switch condition {
			case "wait-elapsed":
				s.readySince = time.Now().Add(-11 * time.Millisecond)
			case "pressure":
				// Model space held by unrelated reader-pinned generations. The
				// tiny ready chunk must make progress without an existing job.
				s.retiredBytes.Store(int64(s.opts.HeadBytes * 3 / 4))
				s.pressure = true
			case "deadline":
				chunk.born = time.Now().Add(-s.opts.FlushInterval - time.Millisecond)
			case "drain":
				s.draining = true
			}
			oldest := chunk.born
			s.startWork()
			if condition == "recent" {
				require.Empty(t, s.jobs, "a fresh tiny batch should accumulate before construction")
				require.Equal(t, 1, s.ready.length)
				return
			}
			require.Len(t, s.jobs, 1)
			require.Equal(t, buildHead, s.jobs[0].kind)
			require.Zero(t, s.readyRows)
			require.Zero(t, s.readyBytes)
			require.True(t, s.readySince.IsZero())
			result := schedulerFinish(t, s)
			require.NotNil(t, result.part)
			require.Equal(t, count, result.part.count())
			require.Equal(t, oldest, result.part.oldest, "building must preserve the original flush deadline")
			require.LessOrEqual(t, s.usedHeadBytes(), s.opts.HeadBytes)
			if condition == "deadline" || condition == "drain" {
				s.startWork()
				require.Len(t, s.jobs, 1)
				require.Equal(t, flushParts, s.jobs[0].kind)
				schedulerFinish(t, s)
				require.Empty(t, s.parts)
				stored, err := s.storage.readRecord(uint64(count))
				require.NoError(t, err)
				require.Equal(t, int64(count), stored.Time)
			}
		})
	}
}

func TestMemorySchedulerOneFlushLeavesWorkerForBuild(t *testing.T) {
	s := schedulerModel(t)
	first := schedulerAddPart(t, s, time.Now())
	second := schedulerAddPart(t, s, time.Now())
	chunk := schedulerAddFrozen(t, s, 1)
	s.readySince = time.Now().Add(-11 * time.Millisecond)
	s.retiredBytes.Store(int64(s.opts.HeadBytes * 3 / 4))
	s.pressure = true
	first.busy = true
	job := &maintenanceJob{kind: flushParts, parts: []*memoryPartState{first}}
	s.launch(job, func() maintenanceResult {
		err := s.storage.flushMemoryParts([]*memoryPart{first.part}, 0)
		return maintenanceResult{job: job, persisted: true, err: err}
	})
	// The disk worker can finish at any time; its publication is still in flight
	// until this test's coordinator consumes the result.
	s.startWork()
	require.Len(t, s.jobs, 2)
	require.Same(t, job, s.jobs[0])
	require.Equal(t, buildHead, s.jobs[1].kind, "do not consume both workers with small disk flushes")
	require.False(t, second.busy)
	require.Contains(t, s.jobs[1].chunks, chunk)
	for len(s.jobs) > 0 {
		schedulerFinish(t, s)
	}
	require.Len(t, s.parts, 2)
	require.LessOrEqual(t, s.usedHeadBytes(), s.opts.HeadBytes)
	// Once the first flush has completed, pressure must flush the existing
	// parts together rather than freezing additional Head data.
	s.startWork()
	require.Len(t, s.jobs, 1)
	require.Equal(t, flushParts, s.jobs[0].kind)
	require.Len(t, s.jobs[0].parts, 2)
	schedulerFinish(t, s)
	require.Empty(t, s.parts)
}

func TestMemorySchedulerInFlightFlushPreservesBuildBatching(t *testing.T) {
	for _, condition := range []string{"recent", "wait-elapsed", "row-target", "deadline", "drain"} {
		t.Run(condition, func(t *testing.T) {
			s := schedulerModel(t)
			part := schedulerAddPart(t, s, time.Now())
			count := 1
			if condition == "row-target" {
				count = 512
			}
			chunk := schedulerAddFrozen(t, s, count)
			// Keep both actual usage and projected usage above the low-water
			// mark, so the normal reclamation latch remains active throughout.
			s.retiredBytes.Store(int64(s.opts.HeadBytes * 3 / 4))
			s.pressure = true
			batch := []*memoryPartState{part}
			s.prepareFlushParts(batch)
			flush := &maintenanceJob{kind: flushParts, parts: batch}
			s.launch(flush, func() maintenanceResult {
				err := s.storage.flushMemoryParts([]*memoryPart{part.part}, 0)
				return maintenanceResult{job: flush, persisted: true, err: err}
			})
			// Even if the disk worker has already reported success, the flush
			// remains in flight until this coordinator consumes that result.
			s.readySince = time.Now()
			switch condition {
			case "wait-elapsed":
				s.readySince = s.readySince.Add(-11 * time.Millisecond)
			case "deadline":
				chunk.born = time.Now().Add(-s.opts.FlushInterval - time.Millisecond)
			case "drain":
				s.draining = true
			}
			s.startWork()
			require.True(t, s.reclaiming)
			require.Same(t, flush, s.jobs[0])
			if condition == "recent" {
				require.Len(t, s.jobs, 1, "an in-flight flush lets the next tiny batch accumulate despite pressure")
				require.Same(t, chunk, s.ready.first)
				require.Equal(t, count, s.readyRows)
				return
			}
			require.Len(t, s.jobs, 2)
			require.Equal(t, buildHead, s.jobs[1].kind)
			require.Contains(t, s.jobs[1].chunks, chunk)
			require.Zero(t, s.readyRows)
			for len(s.jobs) > 0 {
				schedulerFinish(t, s)
			}
			require.Len(t, s.parts, 1)
			require.Equal(t, count, s.parts[0].part.count())
			require.LessOrEqual(t, s.usedHeadBytes(), s.opts.HeadBytes)
		})
	}
}

func TestMemorySchedulerMergeBatchingAndOriginalDeadline(t *testing.T) {
	for _, count := range []int{2, 8} {
		t.Run(strconv.Itoa(count)+"-parts", func(t *testing.T) {
			s := schedulerModel(t)
			oldest := time.Now().Add(-time.Second)
			var pages []*memoryPage
			for i := range count {
				state := schedulerAddPart(t, s, oldest.Add(time.Duration(i)*time.Millisecond))
				pages = append(pages, state.part.pages...)
			}
			s.lastWrite = time.Now()
			s.startWork()
			if count == 2 {
				require.Empty(t, s.jobs, "continuous writes should not merge every adjacent pair")
				s.lastWrite = time.Now().Add(-101 * time.Millisecond)
				s.startWork()
			}
			require.Len(t, s.jobs, 1)
			require.Equal(t, mergeParts, s.jobs[0].kind)
			require.Len(t, s.jobs[0].parts, count, "the busy case needs one multiway job, not seven pairwise jobs")
			result := schedulerFinish(t, s)
			require.Len(t, s.parts, 1)
			require.Equal(t, count, result.part.count())
			require.Equal(t, oldest, result.part.oldest)
			require.ElementsMatch(t, pages, result.part.pages)
			for n := uint64(1); n <= uint64(count); n++ {
				_, ok := result.part.findLSN(n)
				require.True(t, ok)
			}
			s.startWork()
			require.Empty(t, s.jobs)
			require.LessOrEqual(t, s.usedHeadBytes(), s.opts.HeadBytes)
		})
	}
}

func TestMemorySchedulerSmallBatchWakesWithoutNewWrites(t *testing.T) {
	for _, mode := range []string{"memory", "wal"} {
		t.Run(mode, func(t *testing.T) {
			opts := DefaultStoreOptions()
			require.Equal(t, 5*time.Second, opts.FlushInterval)
			opts.Durability, opts.GroupWait = mode, 0
			// Exercise the same original-age deadline without making this
			// scheduler regression wait five seconds per durability mode.
			opts.FlushInterval = 300 * time.Millisecond
			s, err := Open(t.TempDir(), opts)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, s.Close()) })
			rows := memoryStoreTestRows(t, false, headChunkRows)
			started := time.Now()
			require.NoError(t, s.Write(t.Context(), rows))
			confirmed := time.Now()
			view := s.Snapshot()
			got, err := view.Range(t.Context(), rows[0].Series, 0, 1000)
			require.NoError(t, err)
			require.Len(t, got, len(rows), "ACK remains queryable while the build batch waits")
			var part *memoryPart
			require.Eventually(t, func() bool {
				s.indexMu.RLock()
				defer s.indexMu.RUnlock()
				for _, p := range s.parts {
					if _, ok := p.part.findLSN(1); ok {
						part = p.part
						return true
					}
				}
				return false
			}, 200*time.Millisecond, time.Millisecond, "the 10 ms build timer must also wake an idle coordinator")
			require.False(t, part.oldest.Before(started))
			require.False(t, part.oldest.After(confirmed), "the part inherits Head age, not construction time")
			require.Eventually(t, func() bool {
				s.indexMu.RLock()
				defer s.indexMu.RUnlock()
				return len(s.parts) == 0
			}, time.Second, time.Millisecond, "the original flush deadline must still run without more writes")
			stored, err := s.storage.readRecord(uint64(len(rows)))
			require.NoError(t, err)
			require.Equal(t, rows[len(rows)-1].Time, stored.Time)
			got, err = view.Range(t.Context(), rows[0].Series, 0, 1000)
			require.NoError(t, err)
			require.Len(t, got, len(rows))
		})
	}
}

func TestMemorySchedulerPressureFlushesExistingPartBeforeFreezingHead(t *testing.T) {
	for _, reason := range []string{"latched-reclaim", "admission"} {
		t.Run(reason, func(t *testing.T) {
			s := schedulerModel(t)
			part := schedulerAddPart(t, s, time.Now())
			r := memoryStoreTestRows(t, false, 1)[0]
			s.last++
			r.SeriesID, r.Time = 1, int64(s.last)
			owner := s.updateSummary(s.last, r)
			s.resident[s.last] = r
			s.addHead(owner, headKey{time: r.Time, lsn: s.last}, 0, recordPayloadSize(r), residentCharge(r))
			chunk := s.oldest
			if reason == "latched-reclaim" {
				// The preceding high-water event has already requested reclamation.
				// This existing part can cover the remaining deficit by itself.
				s.reclaiming = true
				target := s.opts.HeadBytes / 5 * 3
				deficit := s.releasableParts([]*memoryPartState{part}) / 2
				s.retiredBytes.Store(int64(target + deficit - s.usedHeadBytes()))
			} else {
				// A large queued observation can need admission space even below
				// the normal low-water mark, with no background work to wait for.
				s.pressure = true
			}
			s.startWork()
			require.Len(t, s.jobs, 1)
			require.Equal(t, flushParts, s.jobs[0].kind)
			require.Equal(t, []*memoryPartState{part}, s.jobs[0].parts)
			require.False(t, chunk.frozen, "existing reclaimable data must be tried before freezing more Head")
			require.Empty(t, s.ready)
			schedulerFinish(t, s)
			require.Empty(t, s.parts)
			require.Contains(t, s.resident, s.last)
		})
	}
}

func TestMemorySchedulerFailureCancelsWaitingContinuation(t *testing.T) {
	s := schedulerModel(t)
	s.opts.BackgroundConcurrency = 3
	first := schedulerAddFrozen(t, s, 1)
	require.True(t, s.startHeadBuild())
	var completed maintenanceResult
	select {
	case completed = <-s.maintenance:
	case <-time.After(5 * time.Second):
		t.Fatal("initial builder did not finish")
	}
	require.NoError(t, completed.err)
	pending := completed.job
	// Model a completed builder waiting to reuse the sole disk-flush slot.
	// Its original frozen Head still owns the query-visible observation.
	pending.pendingPart = completed.part
	failed := &maintenanceJob{kind: flushParts}
	s.jobs = append(s.jobs, failed)
	second := schedulerAddFrozen(t, s, 1)
	require.True(t, s.startHeadBuild())
	running := s.jobs[len(s.jobs)-1]
	injected := errors.New("injected flush publication failure")
	s.finishWork(maintenanceResult{job: failed, err: injected})
	require.True(t, s.maintenanceFailed)
	require.ErrorIs(t, s.failure, injected)
	require.Nil(t, pending.pendingPart)
	require.Equal(t, []*maintenanceJob{running}, s.jobs, "only a worker that can still report completion may remain")
	// Fill the remaining budget with reader-held data. A late successful build
	// would need a fallback flush if failure did not suppress continuations.
	s.retiredBytes.Add(int64(s.opts.HeadBytes - s.usedHeadBytes()))
	schedulerFinish(t, s)
	require.Empty(t, s.jobs)
	require.False(t, s.flushRunning())
	require.Empty(t, s.parts)
	require.Equal(t, first.charge+second.charge, s.frozenBytes)
	for n := uint64(1); n <= 2; n++ {
		r, release, ok := s.pinResident(n)
		require.True(t, ok, "failure must retain the source Head")
		require.Equal(t, int64(n), r.Time)
		release()
	}
	s.startWork()
	require.Empty(t, s.jobs, "failed maintenance must not relaunch a canceled continuation")
	require.LessOrEqual(t, s.usedHeadBytes(), s.opts.HeadBytes)
}

func TestMemorySchedulerExpiredPartsGatherFrozenHead(t *testing.T) {
	for _, reason := range []string{"deadline", "drain", "admission"} {
		t.Run(reason, func(t *testing.T) {
			s := schedulerModel(t)
			// A small workspace makes each 64-row chunk a separate memory
			// build, while their combined disk batch still fits comfortably.
			s.storage.workBytes = 128 << 10
			oldest := time.Now().Add(-s.opts.FlushInterval - time.Second)
			schedulerAddPart(t, s, oldest)
			schedulerAddFrozen(t, s, 2*headChunkRows)
			for c := s.ready.first; c != nil; c = c.next {
				c.born = oldest
			}
			if reason == "drain" {
				s.draining = true
			} else if reason == "admission" {
				s.pressure = true
			}
			resume := schedulerHoldCompactor(t, s)
			for built := 0; built < 2; built++ {
				s.startWork()
				require.Len(t, s.jobs, 2)
				require.Equal(t, buildHead, s.jobs[1].kind, "expired parts must gather queued Head while the compactor owns the other worker")
				result := schedulerFinish(t, s)
				require.Equal(t, headChunkRows, result.part.count())
				require.Equal(t, oldest, result.part.oldest)
				require.Len(t, s.parts, built+2)
			}
			require.Zero(t, s.readyRows)
			s.startWork()
			require.Len(t, s.jobs, 2)
			require.Equal(t, flushParts, s.jobs[1].kind)
			require.Len(t, s.jobs[1].parts, 3, "one publication must include the original part and both completed builds")
			schedulerFinish(t, s)
			require.Empty(t, s.parts)
			for _, n := range []uint64{1, headChunkRows + 1, 2*headChunkRows + 1} {
				stored, err := s.storage.readRecord(n)
				require.NoError(t, err)
				require.Equal(t, int64(n), stored.Time)
			}
			resume()
			schedulerFinish(t, s)
			require.Empty(t, s.jobs)
		})
	}
}

func TestMemorySchedulerExpiredPartWaitsForRunningBuild(t *testing.T) {
	s := schedulerModel(t)
	schedulerAddPart(t, s, time.Now().Add(-s.opts.FlushInterval-time.Second))
	schedulerAddFrozen(t, s, headChunkRows)
	require.True(t, s.startHeadBuild())
	build := s.jobs[0]
	require.Zero(t, s.readyRows)
	s.startWork()
	require.Equal(t, []*maintenanceJob{build}, s.jobs, "a running build can still enlarge the expired disk batch")
	schedulerFinish(t, s)
	s.startWork()
	require.Len(t, s.jobs, 1)
	require.Equal(t, flushParts, s.jobs[0].kind)
	require.Len(t, s.jobs[0].parts, 2)
	schedulerFinish(t, s)
	require.Empty(t, s.parts)
}

func TestMemorySchedulerFullExpiredBatchDoesNotWaitForMoreHead(t *testing.T) {
	s := schedulerModel(t)
	s.storage.workBytes = 128 << 10
	rowLimit := s.storage.workBytes / 128
	schedulerAddPartRows(t, s, rowLimit, time.Now().Add(-s.opts.FlushInterval-time.Second))
	chunk := schedulerAddFrozen(t, s, 1)
	chunk.born = time.Now().Add(-s.opts.FlushInterval - time.Second)
	resume := schedulerHoldCompactor(t, s)
	s.startWork()
	require.Len(t, s.jobs, 2)
	require.Equal(t, flushParts, s.jobs[1].kind, "continuous frozen input cannot postpone a mature disk batch")
	require.Same(t, chunk, s.ready.first)
	schedulerFinish(t, s)
	require.Empty(t, s.parts)
	resume()
	schedulerFinish(t, s)
}

func TestMemorySchedulerPinnedFallbackCannotStarveExpiredPart(t *testing.T) {
	s := schedulerModel(t)
	s.storage.workBytes = 128 << 10
	old := schedulerAddPart(t, s, time.Now().Add(-s.opts.FlushInterval-time.Second))
	schedulerAddFrozen(t, s, 2*headChunkRows)
	var releases []func()
	for n := uint64(2); n <= headChunkRows+1; n++ {
		_, release, ok := s.pinResident(n)
		require.True(t, ok)
		releases = append(releases, release)
	}
	releaseAll := sync.OnceFunc(func() {
		for _, release := range releases {
			release()
		}
	})
	t.Cleanup(releaseAll)
	// Reader-held generations consume the remaining budget. The next build
	// cannot install its new columns while retaining all of its pinned rows.
	s.retiredBytes.Add(int64(s.opts.HeadBytes - s.usedHeadBytes()))
	resume := schedulerHoldCompactor(t, s)
	s.pressure = true
	s.startWork()
	require.Len(t, s.jobs, 2)
	require.Equal(t, buildHead, s.jobs[1].kind)
	build := s.jobs[1]
	result := schedulerFinish(t, s)
	require.NotNil(t, result.part)
	require.True(t, build.flushing, "a query-pinned output uses the original worker's disk continuation")
	require.True(t, old.flushAfterFallback)
	require.Equal(t, headChunkRows, s.readyRows)
	result = schedulerFinish(t, s)
	require.Same(t, build, result.job)
	require.True(t, result.persisted)
	require.Len(t, s.jobs, 1)

	// Frozen input is still waiting, but repeatedly persisting it directly
	// would never grow the existing expired part to the normal batch target.
	s.startWork()
	require.Len(t, s.jobs, 2)
	require.Equal(t, flushParts, s.jobs[1].kind)
	require.Equal(t, []*memoryPartState{old}, s.jobs[1].parts)
	require.Equal(t, headChunkRows, s.readyRows)
	schedulerFinish(t, s)
	require.False(t, old.owned)
	require.Empty(t, s.parts)
	stored, err := s.storage.readRecord(1)
	require.NoError(t, err)
	require.EqualValues(t, 1, stored.Time)

	// Remove the modeled reader pressure and finish the remaining source.
	// Its new part must not inherit a global permanent small-flush override.
	releaseAll()
	s.retiredBytes.Store(0)
	s.readySince = time.Now().Add(-11 * time.Millisecond)
	s.startWork()
	require.Len(t, s.jobs, 2)
	require.Equal(t, buildHead, s.jobs[1].kind)
	schedulerFinish(t, s)
	require.Len(t, s.parts, 1)
	require.False(t, s.parts[0].flushAfterFallback)
	s.startWork()
	require.Len(t, s.jobs, 1)
	require.Equal(t, compactDisk, s.jobs[0].kind)
	resume()
	schedulerFinish(t, s)
	require.Empty(t, s.jobs)
	require.LessOrEqual(t, s.usedHeadBytes(), s.opts.HeadBytes)
}

func TestMemorySchedulerPendingFallbackYieldsFreeSlotToExpiredPart(t *testing.T) {
	s := schedulerModel(t)
	s.storage.workBytes = 128 << 10
	old := schedulerAddPart(t, s, time.Now().Add(-s.opts.FlushInterval-time.Second))
	schedulerAddFrozen(t, s, 2*headChunkRows)
	var releases []func()
	for n := uint64(2); n <= 2*headChunkRows+1; n++ {
		_, release, ok := s.pinResident(n)
		require.True(t, ok)
		releases = append(releases, release)
	}
	releaseAll := sync.OnceFunc(func() {
		for _, release := range releases {
			release()
		}
	})
	t.Cleanup(releaseAll)
	s.retiredBytes.Add(int64(s.opts.HeadBytes - s.usedHeadBytes()))
	require.True(t, s.startHeadBuild())
	first := s.jobs[0]
	schedulerFinish(t, s)
	require.True(t, first.flushing)
	require.True(t, s.startHeadBuild())
	second := s.jobs[1]
	// Hold the first disk completion in this coordinator until the second
	// build becomes pending. This avoids depending on disk/CPU finish order.
	var firstDone maintenanceResult
	for range 2 {
		select {
		case result := <-s.maintenance:
			require.NoError(t, result.err)
			if result.job == first {
				require.True(t, result.persisted)
				firstDone = result
			} else {
				require.Same(t, second, result.job)
				s.finishWork(result)
				require.NotNil(t, second.pendingPart)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("fallback chain did not complete its initial work")
		}
	}
	s.finishWork(firstDone)
	require.Equal(t, []*maintenanceJob{second}, s.jobs)
	require.True(t, old.flushAfterFallback)
	require.False(t, s.flushRunning())

	s.startWork()
	require.Len(t, s.jobs, 2)
	require.NotNil(t, second.pendingPart, "the waiting continuation must leave the free slot to the expired part")
	require.False(t, second.flushing)
	require.Equal(t, flushParts, s.jobs[1].kind)
	require.Equal(t, []*memoryPartState{old}, s.jobs[1].parts)
	schedulerFinish(t, s)
	require.False(t, old.owned)
	require.Equal(t, []*maintenanceJob{second}, s.jobs)
	s.startWork()
	require.Len(t, s.jobs, 1)
	require.Nil(t, second.pendingPart)
	require.True(t, second.flushing, "the original reservation must resume after the older part is published")
	schedulerFinish(t, s)
	require.Empty(t, s.jobs)
	for _, n := range []uint64{1, 2, headChunkRows + 2, 2*headChunkRows + 1} {
		stored, err := s.storage.readRecord(n)
		require.NoError(t, err)
		require.Equal(t, int64(n), stored.Time)
	}
	releaseAll()
	s.retiredBytes.Store(0)
	require.LessOrEqual(t, s.usedHeadBytes(), s.opts.HeadBytes)
}

func TestMemorySchedulerPendingFallbackResumesWhenAllSlotsReserved(t *testing.T) {
	s := schedulerModel(t)
	s.opts.BackgroundConcurrency = 1
	old := schedulerAddPart(t, s, time.Now().Add(-s.opts.FlushInterval-time.Second))
	schedulerAddFrozen(t, s, 1)
	require.True(t, s.startHeadBuild())
	var completed maintenanceResult
	select {
	case completed = <-s.maintenance:
		require.NoError(t, completed.err)
	case <-time.After(5 * time.Second):
		t.Fatal("builder did not finish")
	}
	// Model a completed continuation that owns the only worker reservation.
	// A new disk job cannot be admitted until that continuation makes progress.
	pending := completed.job
	pending.pendingPart = completed.part
	s.markFallbackFlush()
	require.True(t, old.flushAfterFallback)
	s.startWork()
	require.Equal(t, []*maintenanceJob{pending}, s.jobs)
	require.Nil(t, pending.pendingPart)
	require.True(t, pending.flushing)
	require.False(t, old.busy)
	schedulerFinish(t, s)
	s.startWork()
	require.Len(t, s.jobs, 1)
	require.Equal(t, flushParts, s.jobs[0].kind)
	require.Equal(t, []*memoryPartState{old}, s.jobs[0].parts)
	schedulerFinish(t, s)
	require.Empty(t, s.jobs)
	require.Empty(t, s.parts)
	for n := uint64(1); n <= 2; n++ {
		stored, err := s.storage.readRecord(n)
		require.NoError(t, err)
		require.Equal(t, int64(n), stored.Time)
	}
}
