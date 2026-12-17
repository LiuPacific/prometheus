// Copyright The Prometheus Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package geo stores whole spatial observations independently of the metrics TSDB.
package geo

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math/bits"
	"slices"
	"sync"
	"time"

	"go.uber.org/atomic"
)

// Errors used by the Geo receiver to classify writes.
var (
	ErrSeriesLimit = errors.New("reached Geo series metadata limit")
	ErrConflict    = errors.New("conflicting Geo observation")
	ErrBusy        = errors.New("geo write budget exhausted")
	ErrTooLarge    = errors.New("geo observation exceeds storage limit")
	errClosed      = errors.New("geo store closed")
)

// Record is one whole observation. Series is the canonical JSON label map and
// the immutable geometry is held in typed columns.
// CRS is resolved at first write and can be empty for an undeclared CRS.
type Record struct {
	// SeriesID is assigned by the store on the first durable observation.
	SeriesID uint64
	Series   string
	Time     int64
	CRS      string
	native   *nativeObservation
	page     *memoryPage
}

func (r Record) size() int {
	size := len(r.Series) + r.nativeBytes() + len(r.CRS) + 64
	if page := r.pointStorage(); page != nil {
		// Apportion the queue reservation across all rows without losing bytes.
		size += page.bytes / len(page.x)
		if int(r.native.pointSlot) < page.bytes%len(page.x) {
			size++
		}
	}
	return size
}

type logBackend interface {
	visitSeries(context.Context, uint64, func(string) error) error
	readQueryRecord(context.Context, uint64, *Query, *mappedChunk) (Record, int, error)
	readRecord(uint64) (Record, error)
	equalColdRecord(uint64, Record, *historyScratch) (bool, error)
	sealedSeries(context.Context, uint64) ([]string, error)
	sealedSeriesID(string, uint64) (uint64, error)
	sealedRange(context.Context, string, int64, int64, uint64) ([]uint64, error)
	sealedLSN() uint64
	close() error
}

type item struct {
	next            *item
	history         *historyWork
	summary         *seriesSummary
	record          Record
	batch           *writeBatch
	block           *queueBlock
	queuedBytes     int
	err             error
	geometry        *geometryMetrics
	blocked         *time.Time
	stage           stage
	planned         bool
	fresh, measured bool
	compared, equal bool
	yielded         bool
}

// Published series identities live until close. The coordinator updates the
// visibility fields and head links under indexMu. Part builders read only
// name, id and order, which are immutable after this index becomes visible.
type seriesIndex struct {
	order     uint64
	name      string
	id        uint64
	latestLSN uint64
	maxTime   int64
	head      *headRow
}

type seriesSummary struct {
	seriesIndex
	parsedLabels parsedSeriesLabels
	pendingRows  int
	pendingMax   int64
}

// Store serializes durable commits and publishes their sequence numbers to readers.
type Store struct {
	flush                 flushCoordinator
	pipeline              *walPipeline
	budget                *ledger
	labels                *labelCache
	definitions           map[string]*definition
	firstWait, lastWait   *writeBatch
	queueFirst, queueLast *writeBatch
	nextDrain             atomic.Pointer[drainRequest]
	drain                 *drainRequest
	history               historyQueue
	opts                  StoreOptions
	log                   logBackend
	metrics               *storeMetrics

	mu                     sync.Mutex
	input                  itemQueue
	carry                  itemQueue // Unselected suffix owned by the commit loop, still charged to its original batches.
	requestSeq, enqueueSeq uint64
	wake                   chan struct{}
	done                   chan struct{}
	closing                bool
	failure                error

	spatialMu    sync.Mutex
	spatial      atomic.Pointer[spatialIndexes]
	spatialClock func() int64

	indexMu                sync.RWMutex
	lateBuffers            map[int64]*writeBuffer
	activeRows, frozenRows int
	last, sealed           uint64 // Visible LSN and contiguous disk coverage, respectively.
	newestSeries           uint64
	summaries              map[string]*seriesSummary
	orderPivot             string
	postings               equalityPostings
	// The commit loop owns LSN assignment, publication and background scheduling.
	storage                                          *chunkDisk
	active, ready                                    pageList
	readyRows, readyBytes                            int
	partBlocked, workBlocked, frozenBlocked          time.Time
	globalBlocked                                    time.Time
	readySince, lastWrite                            time.Time
	coalesceUntil                                    time.Time
	currentBuffer                                    writeBuffer
	locations                                        map[uint64]*headPage
	oldestUnflushed, newestUnflushed                 *headPage
	planGeneration                                   uint64
	pendingParts, peakPartSlots                      int
	builders                                         *partBuilders
	flow                                             partFlow
	window                                           int64
	haveWindow, compact, pressure, maintenanceFailed bool
	directPending                                    int
	maintenance                                      chan maintenanceResult
	jobs                                             []*maintenanceJob
	parts                                            []*memoryPartState // Protected by indexMu.
	reclaiming, draining                             bool
	// Serialize closing files with reads through existing views.
	filesMu   sync.RWMutex
	closed    bool
	closeOnce sync.Once
	closeErr  error
}

// Open takes the directory lock and recovers all published blocks and complete WAL records.
func Open(dir string, opts StoreOptions) (*Store, error) {
	opts, err := opts.resolve(detectLimits())
	if err != nil {
		return nil, err
	}
	settings := flushSettings(opts)
	s := &Store{
		flush:  flushCoordinator{settings: settings},
		budget: newRecoveryLedger(opts), definitions: make(map[string]*definition),
		lateBuffers: make(map[int64]*writeBuffer), locations: make(map[uint64]*headPage),
		opts: opts, summaries: make(map[string]*seriesSummary),
		maintenance: make(chan maintenanceResult, opts.BackgroundConcurrency),
		wake:        make(chan struct{}, 1), done: make(chan struct{}),
	}
	s.budget.wake = s.wake
	// A quarter of J at most for optional caches, including 1/16
	// for selective postings. Both yield to new series definitions.
	s.labels = &labelCache{store: s, limit: 3 * (opts.MetadataBytes / 16), budget: s.budget}
	if opts.Registerer != nil {
		s.metrics = newStoreMetrics()
		s.metrics.registry.MustRegister(spatialCollector{s})
	}
	start := time.Now()
	d, err := openGeoDisk(dir, opts, s.budget, func(n uint64, r Record) error {
		if prev := s.summaries[r.Series]; prev != nil && prev.id != r.SeriesID {
			return fmt.Errorf("inconsistent Geo series ID at LSN %d: got %d, want %d", n, r.SeriesID, prev.id)
		}
		s.updateSummary(n, r)
		s.last = max(s.last, n)
		w := geoWindow(r.Time)
		if !s.haveWindow || w > s.window {
			s.window, s.haveWindow = w, true
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	s.budget.online()
	if c := s.budget.recent.cache; c != nil && opts.SeriesPages && opts.QueryCacheBytes >= minSeriesCache {
		c.series = &seriesCache{metrics: s.metrics}
		s.prepareRecoveredLabels()
	}
	s.log, s.storage = d, d
	d.lookupSeriesID = func(name string) uint64 {
		s.indexMu.RLock()
		defer s.indexMu.RUnlock()
		if summary := s.summaries[name]; summary != nil {
			return summary.id
		}
		return 0
	}
	d.metrics = s.metrics
	d.mappings.metrics = s.metrics
	s.compact = s.haveWindow && d.pendingWindows(s.window) > 0
	s.sealed = d.sealedLSN()
	if s.metrics != nil {
		if d.startupCheckpoint > 0 {
			s.metrics.checkpoint.Observe(d.startupCheckpoint.Seconds())
		}
		s.metrics.observeLedger(s.budget)
		s.metrics.setFlushSettings(settings)
		s.reportHead()
		s.metrics.windowsPending.Set(float64(d.pendingWindows(s.window)))
		s.metrics.recovery.Set(time.Since(start).Seconds())
		if err := opts.Registerer.Register(s.metrics.registry); err != nil {
			return nil, errors.Join(err, d.close())
		}
	}
	if opts.Durability == "wal" {
		s.pipeline = newWALPipeline(d.disk, opts)
	}
	if opts.ParallelParts && s.pipeline != nil {
		s.builders = newPartBuilders(opts.BackgroundConcurrency, opts.MemoryPartsMaxCount)
	}
	go s.run()
	return s, nil
}

func (s *Store) updateSummary(n uint64, r Record) *seriesSummary {
	ss := s.summaries[r.Series]
	if ss == nil {
		if len(s.summaries) == 0 {
			s.orderPivot = r.Series
		}
		ss = &seriesSummary{seriesIndex: seriesIndex{order: seriesOrder(s.orderPivot, r.Series), id: r.SeriesID, maxTime: r.Time, latestLSN: n, name: r.Series}}
		s.summaries[r.Series] = ss
		s.newestSeries = max(s.newestSeries, ss.id)
		if s.metrics != nil {
			// Label storage, summary, and both directions of the series dictionary.
			s.metrics.summaryBytes.Add(float64(definitionBytes(r.Series)))
		}
	} else {
		ss.observe(r.Time, n)
	}
	return ss
}

func (ss *seriesIndex) observe(at int64, n uint64) {
	if at > ss.maxTime {
		ss.maxTime, ss.latestLSN = at, n
	}
}

// Published identities live for the whole store lifetime. Only cache a
// positive lookup. A queued definition may become visible between attempts.
func (s *Store) itemSummary(i *item) *seriesSummary {
	if i.summary == nil {
		i.summary = s.summaries[i.record.Series]
	}
	return i.summary
}

func recordPayloadSize(r Record) int {
	varintBytes := func(n int) int { return max(1, (bits.Len(uint(n))+6)/7) }
	return 16 + varintBytes(len(r.Series)) + len(r.Series) + varintBytes(len(r.CRS)) + len(r.CRS) + r.wireBodySize()
}

func (s *Store) signal() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

type observationID struct {
	series uint64
	time   int64
}

type commitGroup struct {
	itemLimit int
	rowLimit  int
	cache     int
	plan      walPlan
	ready     [2]int
	items     []*item
	fresh     []Record
	slots     []uint32
	epoch     uint32
	staged    map[observationID]int
	newIDs    map[string]uint64
	bytes     int
	oldest    time.Time
	linger    time.Duration
}

// The slot table stays at its original, charged size. A generation tag
// avoids clearing a quarter MiB on each small group. Very large groups
// use the existing overflow map for positions that exceed the low bits.
const groupEpochStep uint32 = 1 << 20

func newCommitGroup(cache int) commitGroup {
	g := commitGroup{cache: cache, rowLimit: cache / 2, staged: make(map[observationID]int), newIDs: make(map[string]uint64)}
	// Reserve at most 1/8 of the already charged coordinator cache for
	// pointer-free indexes. Very small budgets use the ordinary map.
	if slots := cache / 8 / 4; slots >= 16 {
		g.slots = make([]uint32, 1<<(bits.Len(uint(slots))-1))
	}
	return g
}

// In page mode the coordinator takes at most one block of input
// descriptors per turn. The WAL takes fresh row blocks from its own
// bounded list and can transfer them to an encoder. A memory commit
// always returns the same block to the coordinator.
func (g *commitGroup) initPartBlocks(wal bool) {
	n := g.cache / 8 / walItemBytes
	if !wal {
		n = min(n, g.rowLimit/recordBytes)
		g.fresh = make([]Record, 0, n)
	}
	g.items = make([]*item, 0, n)
	g.itemLimit = n
}

// Find an exact key already staged in this group, or its insertion slot.
// Hash collisions never decide equality. Limit probing even on adversarial
// timestamps and send any overflow to the regular keyed map. Slots are
// append-only until reset, so a vacant probe cannot hide an overflow key.
func (g *commitGroup) stagedIndex(k observationID) (index, slot int, found bool) {
	if len(g.slots) > 0 {
		hash := k.series ^ bits.RotateLeft64(uint64(k.time)*0x9e3779b97f4a7c15, 32)
		mask := len(g.slots) - 1
		for probe := range 8 {
			i := (int(hash) + probe) & mask
			n := g.slots[i]
			if n&^(groupEpochStep-1) != g.epoch || n == 0 {
				if len(g.fresh) < int(groupEpochStep)-1 {
					return 0, i, false
				}
				break
			}
			n &= groupEpochStep - 1
			r := &g.fresh[n-1]
			if r.SeriesID == k.series && r.Time == k.time {
				return int(n - 1), i, true
			}
		}
	}
	index, found = g.staged[k]
	return index, -1, found
}

func (g *commitGroup) stageRecord(k observationID, slot int, r Record) {
	if slot < 0 {
		g.staged[k] = len(g.fresh)
	} else {
		g.slots[slot] = g.epoch | uint32(len(g.fresh)+1)
	}
	g.fresh = append(g.fresh, r)
}

func (g *commitGroup) reset() {
	// Never pin the capacity of an exceptional batch after returning Q.
	// Allow for map buckets and slack as well as the row arrays.
	if cap(g.items)*walItemBytes > g.cache/8 {
		g.items = nil
	} else {
		clear(g.items)
		g.items = g.items[:0]
	}
	if cap(g.fresh)*recordBytes > g.rowLimit {
		g.fresh = nil
	} else {
		clear(g.fresh)
		g.fresh = g.fresh[:0]
	}
	g.epoch += groupEpochStep
	if g.epoch == 0 {
		clear(g.slots)
	}
	if len(g.staged)*96 > g.cache/4-4*len(g.slots) {
		g.staged = make(map[observationID]int)
	} else {
		clear(g.staged)
	}
	if len(g.newIDs)*96 > g.cache/8 {
		g.newIDs = make(map[string]uint64)
	} else {
		clear(g.newIDs)
	}
	g.bytes, g.oldest = 0, time.Time{}
	g.linger = 0
	g.plan = walPlan{}
	g.ready = [2]int{}
}

// A WAL page already has a deadline. Memory mode has no such delay to
// share: dispatch immediately with sparse traffic and respect explicit
// zero group-wait. Include the decoder queue: after publishing a large
// group many clients can be waiting to decode with few live receipts.
// Keep the decision for a short burst, never extend a group's deadline.
func (s *Store) coalesceWait() time.Duration {
	const limit = 500 * time.Microsecond
	if s.pipeline != nil {
		return min(limit, s.opts.WALPageWait/3)
	}
	if s.opts.GroupWait <= 0 || s.budget == nil {
		return 0
	}
	now := time.Now()
	if !now.Before(s.coalesceUntil) {
		const threshold = 16
		active := int(s.budget.queuedDecoders.Load())
		if active < threshold {
			s.budget.mu.Lock()
			active += s.budget.receipts
			s.budget.mu.Unlock()
		}
		if active < threshold {
			return 0
		}
		s.coalesceUntil = now.Add(10 * time.Millisecond)
	}
	// A memory source cannot be handed off until its data and
	// directory syncs complete. Prefer larger groups while completed
	// and in-flight parts occupy at least half the soft count target.
	if s.opts.MemoryPartsTargetCount > 0 && len(s.parts)+s.pendingParts >= (s.opts.MemoryPartsTargetCount+1)/2 {
		return min(1250*time.Microsecond, s.opts.GroupWait)
	}
	return min(limit, s.opts.GroupWait)
}

// Take a bounded prefix of one snapshot. An estimate limits speculative
// staging work. Only the exact encoded size determines a WAL slot boundary.
func (s *Store) takeAvailable(g *commitGroup) (more, closing bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	wal := s.pipeline != nil
	if !wal || g.ready == [2]int{} {
		if wal && len(g.fresh) > 0 && (s.closing || time.Until(g.oldest.Add(s.opts.GroupWait)) <= 0) {
			return false, s.closing
		}
		g.ready = [2]int{s.input.count, s.history.ready.count}
	}
	target, total := s.opts.InputFragmentBytes, g.bytes
	limitItems := g.itemLimit
	if limitItems != 0 && len(g.fresh) != 0 {
		// Extending a speculative prefix must not move its row block.
		limitItems = min(limitItems, len(g.items)+cap(g.fresh)-len(g.fresh))
	}
	compact := false
	if wal {
		target, total = max(s.opts.WALBufferBytes-g.plan.bytes, s.opts.WALBufferBytes/16), 0
		if g.plan.bytes == 0 {
			target = s.frameTarget()
			compact = target < s.opts.WALBufferBytes
		}
	}
	var timer *time.Timer
	var deadline time.Time
snapshot:
	for s.carry.first != nil || g.ready != [2]int{} {
		if limitItems != 0 && len(g.items) == limitItems {
			g.plan.trigger = "descriptors"
			return false, s.closing
		}
		// Admission already serialized both large scans and small points.
		// Keep that order for same-key conflicts, after the retry prefix.
		q, source := &s.input, 0
		switch {
		case s.carry.first != nil:
			q, source = &s.carry, -1
		case g.ready[1] > 0:
			q, source = &s.history.ready, 1
		}
		i := q.first
		ss := s.itemSummary(i)
		frame := estimatedFrameBytes(i.record, ss == nil && g.newIDs[i.record.Series] == 0)
		if total > 0 && frame > target-total {
			if compact {
				// Stop staging here but leave the physical page open.
				g.plan.trigger = "page"
			}
			return true, s.closing
		}
		q.unlink(nil, i)
		if source >= 0 {
			g.ready[source]--
		}
		if wal && s.pipeline.deferDependency(ss, i) {
			continue
		}
		g.items = append(g.items, i)
		total += frame
		if g.oldest.IsZero() || i.batch.queued.Before(g.oldest) {
			g.oldest = i.batch.queued
		}
	}
	// A page can otherwise end up holding dozens of single-request
	// frames, each with a separate index. Combine adjacent small inputs
	// before measuring column lengths. Never wait behind a ready commit.
	limit, count := 512<<10, 2048
	if !wal {
		limit, count = 1<<20, 4096
	}
	if s.opts.ParallelParts && !s.closing && !g.oldest.IsZero() && len(g.items) < count && (limitItems == 0 || len(g.items) < limitItems) &&
		total < min(target, limit) && (!wal || s.opts.WALPageWait > 0) {
		if deadline.IsZero() {
			deadline = g.oldest.Add(s.coalesceWait())
		}
		if delay := time.Until(deadline); delay > 0 {
			if timer == nil {
				timer = time.NewTimer(delay)
				defer timer.Stop()
			}
			start := time.Now()
			s.mu.Unlock()
			select {
			case <-timer.C:
			case <-s.pipeline.firstDone():
			case <-s.wake:
				g.linger += time.Since(start)
				s.mu.Lock()
				g.ready = [2]int{s.input.count, s.history.ready.count}
				goto snapshot
			}
			g.linger += time.Since(start)
			s.mu.Lock()
		}
	}
	return false, s.closing
}

func (s *Store) run() {
	defer close(s.done)
	if s.builders != nil {
		defer s.builders.close()
	}
	if s.pipeline != nil {
		defer s.pipeline.close(s)
	}
	tick := time.NewTicker(min(s.opts.ActiveMaxAge, s.opts.FlushInterval, 10*time.Millisecond))
	defer tick.Stop()
	group := newCommitGroup(s.opts.groupCache())
	if s.pipeline != nil {
		group.rowLimit -= s.opts.groupCache() / 4
	}
	if s.opts.ParallelParts && (s.pipeline == nil || s.pipeline.pages != nil) {
		group.initPartBlocks(s.pipeline != nil)
	}
	for {
		select {
		case res := <-s.history.results:
			s.receiveHistory(res)
		case result := <-s.maintenance:
			s.finishWork(result)
		case now := <-tick.C:
			s.onTick(now)
		default:
		}
		if len(s.history.keys) > 0 && s.history.cancellations.Swap(false) {
			s.history.retireCanceled()
		}
		if len(s.history.pending) > 0 {
			s.startHistory()
		}
		s.checkDrain()
		s.startWork()
		if s.pipeline != nil {
			s.pipeline.retireReady(s)
		}
		start := len(group.items)
		full, closing := s.takeAvailable(&group)
		if group.linger > 0 && s.builders != nil && s.pipeline != nil {
			// A completed predecessor may itself have ended coalescing.
			// Retire it before measuring the next frame's columns.
			s.pipeline.retireReady(s)
		}
		if len(group.items) == 0 {
			if closing && s.pipeline != nil && s.pipeline.count > 0 {
				s.pipeline.drain(s)
				continue
			}
			if closing && len(s.history.keys) == 0 {
				if !s.maintenanceFailed && (s.active.length != 0 || s.ready.length != 0 || len(s.parts) != 0 || len(s.flush.queue) != 0) {
					s.draining = true
					s.freezeThrough(time.Time{})
					s.startWork()
				}
				if len(s.jobs) != 0 {
					s.finishWork(<-s.maintenance)
					continue
				}
				if !s.maintenanceFailed && s.unpublishedThrough(s.last) {
					s.fail(errors.New("closing Geo store stalled with unpublished rows"))
				}
				s.checkDrain()
				return
			}
			select {
			case <-s.wake:
			case <-s.pipeline.firstDone():
			case res := <-s.history.results:
				s.receiveHistory(res)
			case now := <-tick.C:
				s.onTick(now)
			case result := <-s.maintenance:
				s.finishWork(result)
			}
			continue
		}

		s.mu.Lock()
		err := s.failure
		s.mu.Unlock()
		if err == nil {
			candidates := len(group.items)
			s.stage(&group, start)
			if s.pipeline != nil && len(group.items) < candidates {
				// A cold lookup owns these missing candidates. Dispatch the
				// available prefix before scheduling the lookup.
				group.plan.trigger = "dependency"
			}
		}
		if err != nil {
			s.fail(err)
			s.complete(group.items, err)
			group.reset()
			continue
		}
		if len(group.items) == 0 {
			group.reset()
			continue
		}
		if s.pipeline != nil {
			ready, err := s.sealWAL(&group, full, closing)
			if err != nil {
				s.fail(err)
				s.complete(group.items, err)
				group.reset()
			} else if ready {
				s.pipeline.submit(s, &group)
			}
			continue
		}
		if full && len(group.items) > start && group.bytes < s.opts.InputFragmentBytes {
			continue
		}
		s.publishGroup(&group)
		group.reset()
	}
}

func (s *Store) fail(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failure == nil {
		s.failure = err
		s.wakeAdmission()
	}
}

func (s *Store) stage(g *commitGroup, start int) {
	now := time.Now()
	selected := g.items[:start]
	if len(g.fresh) == 0 && s.pipeline != nil {
		g.fresh = s.pipeline.rows.prepare(g.fresh, len(g.items)-start)
	} else if g.itemLimit == 0 {
		g.fresh = slices.Grow(g.fresh, len(g.items)-start)
	}
	for _, i := range g.items[start:] {
		if i.geometry != nil && !i.measured {
			i.measured = true
			i.geometry.wait.Observe(now.Sub(i.batch.queued).Seconds())
		}
		if i.history != nil && i.batch.canceled.Load() {
			i.err = context.Canceled
			selected = append(selected, i)
			continue
		}
		r := i.record
		summary := s.itemSummary(i)
		if summary != nil {
			r.SeriesID = summary.id
		} else {
			r.SeriesID = g.newIDs[r.Series]
			if r.SeriesID == 0 {
				r.SeriesID = s.assignedLSN() + uint64(len(g.fresh)) + 1
				g.newIDs[r.Series] = r.SeriesID
			}
		}
		k := observationID{r.SeriesID, r.Time}
		var prior Record
		staged, slot, found := g.stagedIndex(k)
		if found {
			prior = g.fresh[staged]
		} else if summary != nil && r.Time <= summary.maxTime {
			// Only this loop edits the series index, including eviction after
			// disk publication. A pending flush remains visible in the Head.
			w := s.history.keys[k]
			if w != nil {
				switch {
				case i.compared:
					found = true
				case !w.known:
					s.history.wait(k, i, s.last, w.lsn)
					continue
				case w.lsn != 0:
					// An earlier group may have filled the missing key while
					// this waiter was queued. Its LSN can still be in memory.
					prior, found = s.residentRecord(w.lsn)
					if !found {
						s.history.wait(k, i, s.last, w.lsn)
						continue
					}
				}
			} else {
				var lsn uint64
				_ = s.visitHeadRows(r.Series, r.Time, r.Time, s.last, func(_ int64, n uint64) error { lsn = n; return nil })
				if lsn != 0 {
					prior, found = s.residentRecord(lsn)
				}
				if !found {
					s.history.wait(k, i, s.last, lsn)
					continue
				}
			}
		}
		selected = append(selected, i)
		if found {
			// A default CRS may have changed since the original observation.
			if i.compared && !i.equal || !i.compared && !recordsEqual(prior, r) {
				i.err = fmt.Errorf("%w: series %s, time %d", ErrConflict, r.Series, r.Time)
			}
			continue
		}
		i.fresh = true
		if s.pipeline == nil {
			g.bytes += estimatedFrameBytes(r, r.SeriesID == s.assignedLSN()+uint64(len(g.fresh))+1)
		}
		g.stageRecord(k, slot, r)
	}
	clear(g.items[len(selected):])
	g.items = selected
}

func (s *Store) observeConfirmed(group []*item) {
	m := s.metrics
	if m == nil {
		return
	}
	now := time.Now()
	var points, scans, members, duplicatePoints, duplicateScans, duplicateMembers int
	for _, i := range group {
		if i.err != nil {
			continue
		}
		i.geometry.visibility.Observe(now.Sub(i.batch.queued).Seconds())
		switch {
		case i.record.native.topology() != nil:
			if i.fresh {
				i.geometry.newObservations.Inc()
			} else {
				i.geometry.duplicates.Inc()
			}
		case i.record.native.scan:
			n := i.record.native.memberCount()
			if i.fresh {
				scans++
				members += n
			} else {
				duplicateScans++
				duplicateMembers += n
			}
		case i.fresh:
			points++
		default:
			duplicatePoints++
		}
	}
	if points > 0 {
		m.point.newObservations.Add(float64(points))
	}
	if scans > 0 {
		m.scan.newObservations.Add(float64(scans))
		m.newMembers.Add(float64(members))
	}
	if duplicatePoints > 0 {
		m.point.duplicates.Add(float64(duplicatePoints))
	}
	if duplicateScans > 0 {
		m.scan.duplicates.Add(float64(duplicateScans))
		m.duplicateMembers.Add(float64(duplicateMembers))
	}
}

// Close drains accepted writes and any running checkpoint before releasing files.
func (s *Store) Close() error {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closing = true
		s.wakeAdmission()
		s.mu.Unlock()
		s.signal()
		<-s.done
		s.filesMu.Lock()
		defer s.filesMu.Unlock()
		s.closed = true
		s.configureSpatial(nil)
		s.budget.mu.Lock()
		s.budget.closeRecent()
		s.budget.dropScratch()
		s.budget.mu.Unlock()
		s.closeErr = errors.Join(s.failure, s.log.close())
		if s.metrics != nil {
			s.opts.Registerer.Unregister(s.metrics.registry)
		}
	})
	return s.closeErr
}

// View reads the observations visible at its creation, including across checkpoints.
type View struct {
	s     *Store
	lsn   uint64
	nowMS int64
}

// Snapshot captures the last published log sequence number.
func (s *Store) Snapshot() View {
	s.indexMu.RLock()
	defer s.indexMu.RUnlock()
	v := View{s: s, lsn: s.last}
	if s.spatial.Load() != nil {
		v.nowMS = s.spatialTime()
	}
	return v
}

// Series returns the canonical labels of all series visible in the snapshot.
func (v View) Series(ctx context.Context) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s := v.s
	s.filesMu.RLock()
	defer s.filesMu.RUnlock()
	if s.closed {
		return nil, errClosed
	}
	var names []string
	err := v.visitSeries(ctx, func(name string) error {
		names = append(names, name)
		return nil
	})
	if err != nil {
		return nil, err
	}
	slices.Sort(names)
	return names, nil
}

// Range returns entire observations with timestamps in [mint, maxt], ordered by time.
func (v View) Range(ctx context.Context, series string, mint, maxt int64) ([]Record, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s := v.s
	s.filesMu.RLock()
	defer s.filesMu.RUnlock()
	if s.closed {
		return nil, errClosed
	}
	var keys []uint64
	err := v.visitHead(ctx, series, mint, maxt, func(_ int64, n uint64) error {
		keys = append(keys, n)
		return nil
	})
	if err != nil {
		return nil, err
	}
	// A flush publishes its disk index before releasing the Head entries.
	// Reading Head first prevents gaps. The same LSN can be seen twice.
	diskKeys, err := s.log.sealedRange(ctx, series, mint, maxt, v.lsn)
	if err != nil {
		return nil, err
	}
	keys = append(keys, diskKeys...)
	slices.Sort(keys)
	keys = slices.Compact(keys)
	out := make([]Record, 0, len(keys))
	for _, n := range keys {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		r, release, ok, err := s.borrowResident(n, nil, nil)
		if err != nil {
			return nil, err
		}
		if ok {
			r = ownedRecord(r, nil)
			release()
		} else {
			r, err = s.log.readRecord(n)
		}
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	slices.SortFunc(out, func(a, b Record) int { return cmp.Compare(a.Time, b.Time) })
	return out, nil
}
