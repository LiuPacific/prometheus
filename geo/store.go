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
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"math/bits"
	"slices"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/atomic"
)

// Errors used by the Geo receiver to classify writes.
var (
	ErrConflict = errors.New("conflicting Geo observation")
	ErrBusy     = errors.New("geo write budget exhausted")
	ErrTooLarge = errors.New("geo observation exceeds storage limit")
	errClosed   = errors.New("geo store closed")
)

// Record is one whole observation. Series is the canonical JSON label map and
// Body the deterministic wire encoding of its Observation, including attributes.
// CRS is resolved at first write and can be empty for an undeclared CRS.
type Record struct {
	// SeriesID is assigned by the store on the first durable observation.
	SeriesID uint64
	Series   string
	Time     int64
	Body     []byte
	CRS      string
	native   *nativeObservation
}

func (r Record) size() int { return len(r.Series) + len(r.Body) + r.nativeBytes() + len(r.CRS) + 64 }

// StoreOptions specifies the byte budgets and maximum group commit delay.
type StoreOptions struct {
	// WALWriters selects serial (1) or double-buffered (4) WAL commits.
	// A zero value preserves serial writes for callers using struct literals.
	WALWriters                        int
	QueueBytes, HeadBytes, GroupBytes int
	GroupWait                         time.Duration
	FlushInterval                     time.Duration
	BackgroundConcurrency             int
	Durability                        string
	Registerer                        prometheus.Registerer
}

// DefaultStoreOptions returns the initial storage budgets.
func DefaultStoreOptions() StoreOptions {
	return StoreOptions{WALWriters: walStreamCount, QueueBytes: 64 << 20, HeadBytes: 128 << 20, GroupBytes: 256 << 10, GroupWait: time.Millisecond, Durability: "wal", FlushInterval: 5 * time.Second, BackgroundConcurrency: 2}
}

type logBackend interface {
	visitSeries(context.Context, uint64, func(string) error) error
	latestKey(context.Context, string, int64, uint64, func() error, func(blockKey)) error
	readQueryRecord(context.Context, uint64, *Query) (Record, int, error)
	appendGroup(uint64, []Record) error
	readRecord(uint64) (Record, error)
	equalColdRecord(uint64, Record, int) (bool, error)
	sealedSeries(context.Context, uint64) ([]string, error)
	sealedSeriesID(string, uint64) (uint64, error)
	sealedRange(context.Context, string, int64, int64, uint64) ([]uint64, error)
	sealedLSN() uint64
	rotate(uint64) error
	seal(uint64) error
	close() error
}

// A request fragment shares one completion notification across its observations.
type writeBatch struct {
	done      chan error
	remaining int
	queued    time.Time
	err       error
}

type item struct {
	history         *historyWork
	record          Record
	batch           *writeBatch
	err             error
	geometry        *geometryMetrics
	scanBody        []byte
	fresh           bool
	compared, equal bool
}

type seriesSummary struct {
	parsedLabels parsedSeriesLabels
	name         string
	latestLSN    uint64
	lastRead     uint64
	head         *headChunk
	id           uint64
	maxTime      int64
}

// Store serializes durable commits and publishes their sequence numbers to readers.
type Store struct {
	pipeline    *walPipeline
	walReserved int // Worst-case Head growth for dispatched WAL groups.
	history     historyQueue
	opts        StoreOptions
	log         logBackend
	metrics     *storeMetrics

	mu           sync.Mutex
	queues       [2][]*item
	waitingBytes int    // Prepared HTTP input retained before queue admission.
	used         [2]int // Queued and in flight, including the group being synced.
	smallBytes   int
	wake         chan struct{}
	done         chan struct{}
	closing      bool
	failure      error

	indexMu      sync.RWMutex
	last, sealed uint64 // Visible LSN and contiguous disk coverage, respectively.
	summaries    map[string]*seriesSummary
	resident     map[uint64]Record
	pinned       map[uint64]*rowPin // Protected by indexMu.
	retiredBytes atomic.Int64
	hot          map[uint64]int
	hotBytes     int

	// The single commit loop owns admission, the LRU, and the background work queue.
	storage                                          *chunkDisk
	active, ready                                    chunkList
	readyRows, readyBytes                            int
	readySince, lastWrite                            time.Time
	oldest, youngest                                 *headChunk
	oldestUnflushed, newestUnflushed                 *headChunk
	activeBytes, frozenBytes, workBytes, highWater   int
	window                                           int64
	haveWindow, compact, pressure, maintenanceFailed bool
	directPending                                    int
	maintenance                                      chan maintenanceResult
	jobs                                             []*maintenanceJob
	parts                                            []*memoryPartState // Protected by indexMu.
	pageOwners                                       map[*memoryPage]int
	pageOwnerSlots                                   int // High-water map entries, retained until the map is emptied.
	partBytes                                        atomic.Int64
	partRetiredBytes                                 int
	reclaiming, draining                             bool
	// Serialize closing files with reads through existing views.
	filesMu   sync.RWMutex
	closed    bool
	closeOnce sync.Once
	closeErr  error
}

// Open takes the directory lock and recovers all published blocks and complete WAL records.
func Open(dir string, opts StoreOptions) (*Store, error) {
	if opts.GroupBytes < 1 || opts.QueueBytes < opts.GroupBytes || opts.HeadBytes < opts.GroupBytes || opts.GroupWait < 0 {
		return nil, errors.New("geo group bytes must be positive and fit queue and Head budgets, and group wait must be nonnegative")
	}
	if opts.Durability == "" {
		opts.Durability = "wal"
	}
	if opts.Durability != "memory" && opts.Durability != "wal" {
		return nil, fmt.Errorf("unknown Geo durability %q", opts.Durability)
	}
	if opts.WALWriters == 0 {
		opts.WALWriters = 1
	}
	if opts.WALWriters != 1 && opts.WALWriters != walStreamCount {
		return nil, fmt.Errorf("Geo WAL writers must be 1 or %d", walStreamCount)
	}
	if opts.FlushInterval < 0 {
		return nil, errors.New("negative Geo flush interval")
	}
	if opts.FlushInterval == 0 {
		opts.FlushInterval = 5 * time.Second
	}
	if opts.BackgroundConcurrency == 0 {
		opts.BackgroundConcurrency = 2
	}
	if opts.BackgroundConcurrency < 1 || opts.BackgroundConcurrency > 16 {
		return nil, errors.New("Geo background concurrency must be between 1 and 16")
	}
	s := &Store{
		resident: make(map[uint64]Record),
		opts:     opts, summaries: make(map[string]*seriesSummary), workBytes: opts.BackgroundConcurrency * chunkWorkBytes(opts.HeadBytes),
		maintenance: make(chan maintenanceResult, opts.BackgroundConcurrency), pageOwners: make(map[*memoryPage]int),
		wake: make(chan struct{}, 1), done: make(chan struct{}),
	}
	s.history.scratchBytes = min(64<<10, opts.HeadBytes/64)
	s.workBytes += historyWorkers * s.history.scratchBytes
	if s.workBytes+directBytes > opts.HeadBytes {
		return nil, errors.New("Geo background work reservations leave no room in the Head budget")
	}
	if opts.Registerer != nil {
		s.metrics = newStoreMetrics()
	}
	start := time.Now()
	d, err := openGeoDisk(dir, opts.HeadBytes, opts.Durability, true, func(n uint64, r Record) error {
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
	if s.metrics != nil {
		for _, seg := range d.segments {
			s.metrics.walBytes.Add(float64(seg.bytes))
		}
	}
	s.compact = s.haveWindow && d.pendingWindows(s.window) > 0
	s.sealed = d.sealedLSN()
	if s.metrics != nil {
		if d.startupCheckpoint > 0 {
			s.metrics.checkpoint.Observe(d.startupCheckpoint.Seconds())
		}
		s.metrics.work.Set(float64(s.workBytes))
		s.reportHead()
		s.metrics.windowsPending.Set(float64(d.pendingWindows(s.window)))
		s.metrics.recovery.Set(time.Since(start).Seconds())
		if err := opts.Registerer.Register(s.metrics.registry); err != nil {
			return nil, errors.Join(err, d.close())
		}
	}
	if opts.Durability == "wal" && opts.WALWriters == walStreamCount {
		s.pipeline = newWALPipeline(d.disk)
	}
	go s.run()
	return s, nil
}

func (s *Store) updateSummary(n uint64, r Record) *seriesSummary {
	ss := s.summaries[r.Series]
	if ss == nil {
		ss = &seriesSummary{id: r.SeriesID, maxTime: r.Time, latestLSN: n, name: r.Series}
		s.summaries[r.Series] = ss
		if s.metrics != nil {
			// Label storage, summary, and both directions of the series dictionary.
			s.metrics.summaryBytes.Add(float64(len(r.Series) + 96))
		}
	} else if r.Time > ss.maxTime {
		if ss.lastRead == ss.latestLSN {
			s.dropHot(ss.latestLSN)
		}
		ss.maxTime, ss.latestLSN = r.Time, n
	}
	return ss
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

// Write accepts caller-owned records. A successful write is visible; wal mode
// additionally guarantees recovery after an unclean shutdown.
func (s *Store) Write(ctx context.Context, records []Record) error {
	return s.write(ctx, records, nil)
}

// writePrepared transfers an immutable receiver batch and releases the decode
// slot when the entire remaining batch is covered by storage reservations.
func (s *Store) writePrepared(ctx context.Context, records []Record, transferred func()) error {
	return s.write(ctx, records, transferred)
}

func (s *Store) write(ctx context.Context, records []Record, transferred func()) error {
	total := 0
	for _, r := range records {
		size := r.size()
		if size > s.opts.QueueBytes || size > s.opts.HeadBytes {
			return ErrTooLarge
		}
		total += size
	}
	owned := transferred != nil
	reserved := 0
	if owned && total <= s.opts.QueueBytes {
		s.mu.Lock()
		if total <= s.opts.QueueBytes-s.used[0]-s.used[1]-s.waitingBytes {
			s.waitingBytes += total
			reserved = total
		}
		s.mu.Unlock()
		if reserved != 0 {
			transferred()
			transferred = nil
			defer func() {
				s.mu.Lock()
				s.waitingBytes -= reserved
				s.mu.Unlock()
			}()
		}
	}
	var conflict error
	for len(records) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		batch, n, err := s.enqueueBatch(records, owned, &reserved)
		if err != nil {
			return err
		}
		if n == len(records) && transferred != nil {
			transferred()
			transferred = nil
		}
		select {
		case err := <-batch.done:
			if errors.Is(err, ErrConflict) {
				conflict = err
			} else if err != nil {
				return err
			}
		case <-ctx.Done():
			return ctx.Err()
		}
		records = records[n:]
	}
	return conflict
}

func (s *Store) class(size int) int {
	if size > max(1, s.opts.GroupBytes/4) {
		return 1
	}
	return 0
}

// Reserve resident input bytes separately from the space the observations are
// likely to occupy in the WAL. A new (or as-yet unpublished) ID is estimated
// as a definition. The writer later accounts for the exact, deduplicated size.
func (s *Store) enqueue(records []Record) (*writeBatch, int, error) {
	reserved := 0
	return s.enqueueBatch(records, false, &reserved)
}

func (s *Store) enqueueBatch(records []Record, owned bool, reserved *int) (*writeBatch, int, error) {
	var sizes [2]int
	n, walBytes := 0, 0
	s.indexMu.RLock()
	for _, r := range records {
		sz := r.size()
		frame := walRecordSize(r, s.summaries[r.Series] == nil)
		if n > 0 && (frame > s.opts.GroupBytes-walBytes || sz > s.opts.QueueBytes-sizes[0]-sizes[1]) {
			break
		}
		walBytes += frame
		sizes[s.class(sz)] += sz
		n++
	}
	s.indexMu.RUnlock()

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return nil, 0, errClosed
	}
	if s.failure != nil {
		return nil, 0, s.failure
	}
	all := s.used[0] + s.used[1] + s.waitingBytes - *reserved
	if sizes[0]+sizes[1] > s.opts.QueueBytes-all {
		return nil, 0, ErrBusy
	}
	// Reserve a share for each class under sustained load. An idle class
	// may borrow spare capacity, including for a single large observation.
	for c, size := range sizes {
		if size > 0 && s.used[c] > 0 && size > s.opts.QueueBytes-s.opts.QueueBytes/4-s.used[c] {
			return nil, 0, ErrBusy
		}
	}
	batch := &writeBatch{done: make(chan error, 1), remaining: n, queued: time.Now()}
	items := make([]item, n)
	for j, r := range records[:n] {
		if !owned {
			r.Body = bytes.Clone(r.Body)
		}
		i := &items[j]
		i.record, i.batch = r, batch
		if s.metrics != nil {
			if r.native != nil {
				_, scan := r.nativeMemberCount()
				i.geometry = &s.metrics.point
				if scan {
					i.geometry = &s.metrics.scan
				}
			} else {
				i.geometry, i.scanBody = s.metrics.inputGeometry(r.Body)
			}
			i.geometry.queueBytes.Add(float64(r.size()))
		}
		c := s.class(r.size())
		s.queues[c] = append(s.queues[c], i)
	}
	for c, size := range sizes {
		s.used[c] += size
		if *reserved > 0 {
			s.waitingBytes -= size
			*reserved -= size
		}
	}
	s.signal()
	return batch, n, nil
}

type observationID struct {
	series uint64
	time   int64
}

type commitGroup struct {
	items  []*item
	fresh  []Record
	staged map[observationID]int
	newIDs map[string]uint64
	bytes  int
	oldest time.Time
}

func newCommitGroup() commitGroup {
	return commitGroup{staged: make(map[observationID]int), newIDs: make(map[string]uint64)}
}

func (g *commitGroup) reset() {
	clear(g.items)
	g.items = g.items[:0]
	clear(g.fresh)
	g.fresh = g.fresh[:0]
	clear(g.staged)
	clear(g.newIDs)
	g.bytes, g.oldest = 0, time.Time{}
}

// Take a prefix whose estimated frames fit the remaining space. Duplicates
// found by stage use no space, so the writer can take another prefix before
// syncing. Slow historical reads and disk writes always happen outside mu.
func (s *Store) takeAvailable(g *commitGroup) (full, closing bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	total := g.bytes
	for len(s.queues[0])+len(s.queues[1])+len(s.history.ready) > 0 {
		c := 0
		var i *item
		fromHistory := len(s.history.ready) > 0
		if fromHistory {
			i = s.history.ready[0]
			c = s.class(i.record.size())
		} else {
			if len(s.queues[0]) == 0 {
				c = 1
			} else if len(s.queues[1]) > 0 {
				firstLarge := s.queues[1][0].batch.queued
				if s.smallBytes >= s.opts.GroupBytes || (firstLarge.Before(s.queues[0][0].batch.queued) && time.Since(firstLarge) >= s.opts.GroupWait) {
					c = 1
				}
			}
			i = s.queues[c][0]
		}
		frame := walRecordSize(i.record, s.summaries[i.record.Series] == nil && g.newIDs[i.record.Series] == 0)
		if total > 0 && frame > s.opts.GroupBytes-total {
			return true, s.closing
		}
		if fromHistory {
			s.history.ready[0] = nil
			s.history.ready = s.history.ready[1:]
			if len(s.history.ready) == 0 {
				s.history.ready = nil
			}
		} else {
			q := s.queues[c]
			q[0] = nil
			s.queues[c] = q[1:]
			if len(s.queues[c]) == 0 {
				s.queues[c] = nil
			}
		}
		g.items = append(g.items, i)
		total += frame
		if g.oldest.IsZero() || i.batch.queued.Before(g.oldest) {
			g.oldest = i.batch.queued
		}
		if c == 1 {
			s.smallBytes = 0
		} else {
			s.smallBytes = min(s.opts.GroupBytes, s.smallBytes+frame)
		}
	}
	return false, s.closing
}

func (s *Store) run() {
	defer close(s.done)
	if s.pipeline != nil {
		defer s.pipeline.close(s)
	}
	tick := time.NewTicker(min(s.opts.FlushInterval, 10*time.Millisecond))
	defer tick.Stop()
	group := newCommitGroup()
	for {
		select {
		case res := <-s.history.results:
			s.receiveHistory(res)
		case result := <-s.maintenance:
			s.finishWork(result)
		case now := <-tick.C:
			s.freezeThrough(now.Add(-s.opts.FlushInterval))
		default:
		}
		if len(s.history.pending) > 0 {
			s.startHistory()
		}
		s.startWork()
		if s.pipeline != nil {
			s.pipeline.retireReady(s)
		}
		start := len(group.items)
		full, closing := s.takeAvailable(&group)
		if len(group.items) == 0 {
			if closing && s.pipeline.firstDone() != nil {
				s.pipeline.drain(s)
				continue
			}
			if closing && len(s.history.keys) == 0 {
				if !s.maintenanceFailed && (s.active.length != 0 || s.ready.length != 0 || len(s.parts) != 0) {
					s.draining = true
					s.freezeThrough(time.Time{})
					s.startWork()
				}
				if len(s.jobs) != 0 {
					s.finishWork(<-s.maintenance)
					continue
				}
				return
			}
			select {
			case <-s.wake:
			case <-s.pipeline.firstDone():
			case res := <-s.history.results:
				s.receiveHistory(res)
			case now := <-tick.C:
				s.freezeThrough(now.Add(-s.opts.FlushInterval))
			case result := <-s.maintenance:
				s.finishWork(result)
			}
			continue
		}
		if s.pipeline != nil {
			s.pipeline.beforeStage(s, group.items[start:])
		}
		s.mu.Lock()
		err := s.failure
		s.mu.Unlock()
		if err == nil {
			s.stage(&group, start)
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
		// takeAvailable uses conservative sizes; let the next pass fill
		// any space recovered from duplicate keys and new series definitions.
		if full && len(group.items) > start && group.bytes < s.opts.GroupBytes {
			continue
		}
		if delay := time.Until(group.oldest.Add(s.opts.GroupWait)); s.opts.Durability == "wal" && !closing && !full && group.bytes > 0 && group.bytes < s.opts.GroupBytes && delay > 0 {
			timer := time.NewTimer(delay)
			select {
			case <-timer.C:
			case <-s.pipeline.firstDone():
			case <-s.wake:
			case result := <-s.maintenance:
				s.finishWork(result)
			}
			timer.Stop()
			continue
		}
		if s.pipeline != nil {
			s.pipeline.submit(s, &group)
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
	}
}

// Called by the sole writer. Full request success depends on every selected
// observation; a storage failure takes precedence over a same-key conflict.
func (s *Store) complete(items []*item, failure error) {
	if failure == nil {
		s.observeConfirmed(items)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, i := range items {
		s.history.release(i)
		size := i.record.size()
		c := s.class(size)
		s.used[c] -= size
		if i.geometry != nil {
			i.geometry.queueBytes.Sub(float64(size))
		}
		b := i.batch
		if failure != nil {
			b.err = failure
		} else if b.err == nil {
			b.err = i.err
		}
		b.remaining--
		if b.remaining == 0 {
			b.done <- b.err
		}
		*i = item{}
	}
}

func (s *Store) stage(g *commitGroup, start int) {
	now := time.Now()
	selected := g.items[:start]
	for _, i := range g.items[start:] {
		if i.geometry != nil && i.history == nil {
			i.geometry.wait.Observe(now.Sub(i.batch.queued).Seconds())
		}
		r := i.record
		summary := s.summaries[r.Series]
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
		staged, found := g.staged[k]
		if found {
			prior = g.fresh[staged]
		} else if summary != nil && r.Time <= summary.maxTime {
			// Only this loop edits the series index, including eviction after
			// disk publication. A pending flush remains visible in the Head.
			w := s.history.keys[k]
			if w != nil {
				if i.compared {
					found = true
				} else if !w.known || w.lsn != 0 {
					s.history.wait(k, i, s.last, w.lsn)
					continue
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
		g.staged[k] = len(g.fresh)
		g.bytes += walRecordSize(r, r.SeriesID == s.assignedLSN()+uint64(len(g.fresh))+1)
		g.fresh = append(g.fresh, r)
	}
	clear(g.items[len(selected):])
	g.items = selected
}

func (s *Store) publishGroup(g *commitGroup) {
	items, fresh := g.items, g.fresh
	// Tiny budgets may only fit the streamed locator, not a Head header.
	direct := headGrowth(0) > s.opts.HeadBytes-s.workBytes
	var deadline time.Time
	for len(fresh) > 0 {
		singleDirect := direct || headGrowth(0)+residentCharge(fresh[0]) > s.opts.HeadBytes-s.workBytes
		fit := s.admissibleRows(fresh, singleDirect)
		if fit < len(fresh) {
			s.pressure = true
		}
		if fit == 0 {
			if deadline.IsZero() {
				deadline = time.Now().Add(time.Second)
			}
			var err error
			fit, err = s.waitForHead(fresh, singleDirect, deadline)
			if err != nil {
				s.complete(items, err)
				return
			}
		}
		if err := s.publish(fresh[:fit], singleDirect); err != nil {
			s.fail(err)
			s.complete(items, err)
			return
		}
		fresh = fresh[fit:]
		if len(fresh) == 0 {
			break
		}
		// Only release writes covered by the successfully published prefix.
		cut := 0
		for cut < len(items) {
			if items[cut].fresh {
				if fit == 0 {
					break
				}
				fit--
			}
			cut++
		}
		s.complete(items[:cut], nil)
		items = items[cut:]
	}
	s.complete(items, nil)
}

const directBytes = 40 // One disk chunk and its LSN slot, against the queue-owned row.

func (s *Store) admissibleRows(rows []Record, direct bool) int {
	if !direct {
		return s.fittingRows(rows)
	}
	if s.opts.HeadBytes-s.usedHeadBytes() >= directBytes {
		return 1
	}
	return 0
}

// Already admitted input owns its queue bytes. Let a pending checkpoint
// release Head space before making the client retry the entire HTTP request.
func (s *Store) waitForHead(rows []Record, direct bool, deadline time.Time) (int, error) {
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	for {
		if s.maintenanceFailed {
			s.mu.Lock()
			err := s.failure
			s.mu.Unlock()
			return 0, err
		}
		s.pressure = true
		s.startWork()
		select {
		case result := <-s.maintenance:
			s.finishWork(result)
		case <-s.wake:
		case <-timer.C:
			return 0, ErrBusy
		}
		if !s.maintenanceFailed {
			if fit := s.admissibleRows(rows, direct); fit > 0 {
				return fit, nil
			}
		}
	}
}

func (s *Store) publish(fresh []Record, direct bool) error {
	first := s.last + 1
	if s.pipeline != nil {
		if err := s.pipeline.appendAdmitted(s, fresh); err != nil {
			return err
		}
	} else if s.opts.Durability == "wal" {
		if err := s.log.appendGroup(first, fresh); err != nil {
			return err
		}
	}
	if direct {
		// Oversized queue-owned observations use the same bounded builder
		// reservation as asynchronous work, including on tiny Head budgets.
		for len(s.jobs) >= s.opts.BackgroundConcurrency || s.flushRunning() {
			s.finishWork(<-s.maintenance)
		}
		if s.maintenanceFailed {
			s.mu.Lock()
			err := s.failure
			s.mu.Unlock()
			return err
		}
		w := geoWindow(fresh[0].Time)
		current := w
		if s.haveWindow {
			current = max(current, s.window)
		}
		// The small direct path holds one diskChunk and one uint64 slot.
		s.frozenBytes += directBytes
		s.directPending = 1
		s.reportHead()
		err := s.storage.flushResident([]residentRow{{first, fresh[0]}}, current)
		s.frozenBytes -= directBytes
		s.directPending = 0
		s.reportHead()
		if err != nil {
			return err
		}
		if s.metrics != nil {
			s.metrics.flushed.Inc()
		}
	}
	s.publishResident(fresh, direct)
	return nil
}

func (s *Store) publishResident(fresh []Record, direct bool) {
	first := s.last + 1
	s.indexMu.Lock()
	for n, r := range fresh {
		lsn := first + uint64(n)
		ss := s.updateSummary(lsn, r)
		s.noteHistoricalCommit(r, lsn)
		w := geoWindow(r.Time)
		s.advanceWindow(w)
		if direct {
			s.sealed = s.storage.sealedLSN()
			if w < s.window {
				s.compact = true
			}
		} else {
			r.Series = ss.name
			s.resident[lsn] = r
			s.addHead(ss, headKey{r.Time, lsn}, w, recordPayloadSize(r), residentCharge(r))
		}
		s.last = lsn
	}
	s.indexMu.Unlock()
	s.lastWrite = time.Now()
	s.reportHead()
}

func (s *Store) observeConfirmed(group []*item) {
	if s.metrics == nil {
		return
	}
	now := time.Now()
	for _, i := range group {
		if i.err != nil {
			continue
		}
		i.geometry.visibility.Observe(now.Sub(i.batch.queued).Seconds())
		if i.fresh {
			i.geometry.newObservations.Inc()
			if n, scan := i.record.nativeMemberCount(); scan {
				s.metrics.newMembers.Add(float64(n))
			} else if len(i.scanBody) > 0 {
				s.metrics.newMembers.Add(countInputMembers(i.scanBody))
			}
		} else {
			i.geometry.duplicates.Inc()
			if n, scan := i.record.nativeMemberCount(); scan {
				s.metrics.duplicateMembers.Add(float64(n))
			} else if len(i.scanBody) > 0 {
				s.metrics.duplicateMembers.Add(countInputMembers(i.scanBody))
			}
		}
	}
}

// Close drains accepted writes and any running checkpoint before releasing files.
func (s *Store) Close() error {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closing = true
		s.mu.Unlock()
		s.signal()
		<-s.done
		s.filesMu.Lock()
		defer s.filesMu.Unlock()
		s.closed = true
		s.closeErr = errors.Join(s.failure, s.log.close())
		if s.metrics != nil {
			s.opts.Registerer.Unregister(s.metrics.registry)
		}
	})
	return s.closeErr
}

// View reads the observations visible at its creation, including across checkpoints.
type View struct {
	s   *Store
	lsn uint64
}

// Snapshot captures the last published log sequence number.
func (s *Store) Snapshot() View {
	s.indexMu.RLock()
	defer s.indexMu.RUnlock()
	return View{s: s, lsn: s.last}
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
		r, release, ok := s.pinResident(n)
		var err error
		if ok {
			r.Body, err = recordBody(r)
			r.Body = bytes.Clone(r.Body)
			r.native = nil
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
