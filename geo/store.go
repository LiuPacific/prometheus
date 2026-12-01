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
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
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
}

func (r Record) size() int { return len(r.Series) + len(r.Body) + len(r.CRS) + 64 }

// StoreOptions specifies the byte budgets and maximum group commit delay.
type StoreOptions struct {
	QueueBytes, HeadBytes, GroupBytes int
	GroupWait                         time.Duration
	Registerer                        prometheus.Registerer
}

// DefaultStoreOptions returns the initial storage budgets.
func DefaultStoreOptions() StoreOptions {
	return StoreOptions{QueueBytes: 64 << 20, HeadBytes: 128 << 20, GroupBytes: 256 << 10, GroupWait: time.Millisecond}
}

type logBackend interface {
	visitSeries(context.Context, uint64, func(string) error) error
	latestKey(context.Context, string, int64, uint64, func() error, func(blockKey)) error
	readQueryRecord(context.Context, uint64, *Query) (Record, int, error)
	appendGroup(uint64, []Record) error
	readRecord(uint64) (Record, error)
	sealedSeries(context.Context, uint64) ([]string, error)
	sealedSeriesID(string, uint64) (uint64, error)
	sealedRange(context.Context, string, int64, int64, uint64) ([]uint64, error)
	sealedLSN() uint64
	rotate(uint64) error
	seal(uint64) error
	close() error
}

type item struct {
	record   Record
	done     chan error
	queued   time.Time
	geometry *geometryMetrics
	scanBody []byte
	fresh    bool
}

type seriesIndex struct {
	first uint64
	times map[int64]uint64
}

type seriesSummary struct {
	id      uint64
	maxTime int64
}

// Store serializes durable commits and publishes their sequence numbers to readers.
type Store struct {
	opts    StoreOptions
	log     logBackend
	metrics *storeMetrics

	mu         sync.Mutex
	queues     [2][]*item
	used       [2]int // Queued and in flight, including the group being synced.
	smallBytes int
	wake       chan struct{}
	done       chan struct{}
	closing    bool
	failure    error

	indexMu sync.RWMutex
	series  map[string]*seriesIndex
	last    uint64
	sealed  uint64 // Highest LSN whose keys have moved to the immutable block indexes.

	// Rebuilt during recovery, then owned by the writer. Entries survive Head rotation.
	summaries map[string]seriesSummary

	// Only the writer updates the active and frozen Head accounting.
	activeBytes, frozenBytes int
	frozenEnd                uint64
	sealDone                 chan error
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
	s := &Store{
		opts: opts, series: make(map[string]*seriesIndex), summaries: make(map[string]seriesSummary),
		wake: make(chan struct{}, 1), done: make(chan struct{}),
	}
	if opts.Registerer != nil {
		s.metrics = newStoreMetrics()
	}
	start := time.Now()
	d, err := openDisk(dir, func(n uint64, r Record) error {
		if prev := s.summaries[r.Series]; prev.id != 0 && prev.id != r.SeriesID {
			return fmt.Errorf("inconsistent Geo series ID at LSN %d: got %d, want %d", n, r.SeriesID, prev.id)
		}
		s.updateSummary(r)
		s.last = n
		return nil
	})
	if err != nil {
		return nil, err
	}
	s.log = d
	d.metrics = s.metrics
	if s.metrics != nil {
		for _, seg := range d.segments {
			s.metrics.walBytes.Add(float64(seg.bytes))
		}
	}
	// Replayed WAL can come from an earlier run with a different memory budget.
	// Checkpoint its validated prefix before admitting new writes.
	if s.last > d.sealedLSN() {
		if err = d.seal(s.last); err != nil {
			return nil, errors.Join(err, d.close())
		}
	}
	s.sealed = d.sealedLSN()
	if s.metrics != nil {
		s.metrics.recovery.Set(time.Since(start).Seconds())
		if err := opts.Registerer.Register(s.metrics.registry); err != nil {
			return nil, errors.Join(err, d.close())
		}
	}
	go s.run()
	return s, nil
}

func (s *Store) updateSummary(r Record) {
	if prev, ok := s.summaries[r.Series]; !ok || r.Time > prev.maxTime {
		s.summaries[r.Series] = seriesSummary{id: r.SeriesID, maxTime: r.Time}
	}
}

func (s *Store) publish(n uint64, r Record) {
	s.updateSummary(r)
	idx := s.series[r.Series]
	if idx == nil {
		idx = &seriesIndex{first: r.SeriesID}
		s.series[r.Series] = idx
	}
	if idx.times == nil {
		idx.times = make(map[int64]uint64)
	}
	idx.times[r.Time] = n
	s.last = n
}

func (s *Store) signal() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// Write acknowledges only records that are durable and visible. If it returns
// an error, some complete observations may already be durable and can be retried.
func (s *Store) Write(ctx context.Context, records []Record) error {
	// Reject static storage limits before any observation in the batch commits.
	for _, r := range records {
		if r.size() > s.opts.QueueBytes || r.size() > s.opts.HeadBytes {
			return ErrTooLarge
		}
	}
	var conflict error
	for len(records) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		// Bound the amount a single HTTP request can enqueue at once.
		n, total := 0, 0
		for n < len(records) {
			sz := records[n].size()
			if n > 0 && sz > s.opts.GroupBytes-total {
				break
			}
			total += sz
			n++
		}
		items, err := s.enqueue(records[:n])
		if err != nil {
			return err
		}
		for _, i := range items {
			select {
			case err := <-i.done:
				if errors.Is(err, ErrConflict) {
					conflict = err
				} else if err != nil {
					return err
				}
			case <-ctx.Done():
				return ctx.Err()
			}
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

func (s *Store) enqueue(records []Record) ([]*item, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return nil, errClosed
	}
	if s.failure != nil {
		return nil, s.failure
	}
	var sizes [2]int
	for _, r := range records {
		sizes[s.class(r.size())] += r.size()
	}
	all := s.used[0] + s.used[1]
	if sizes[0]+sizes[1] > s.opts.QueueBytes-all {
		return nil, ErrBusy
	}
	// Reserve an admission share for each class under sustained load. One
	// observation can borrow capacity when its own class has no outstanding writes.
	for c, n := range sizes {
		if n > 0 && s.used[c] > 0 && n > s.opts.QueueBytes-s.opts.QueueBytes/4-s.used[c] {
			return nil, ErrBusy
		}
	}
	now := time.Now()
	items := make([]*item, 0, len(records))
	for _, r := range records {
		r.Body = bytes.Clone(r.Body)
		i := &item{record: r, done: make(chan error, 1), queued: now}
		if s.metrics != nil {
			i.geometry, i.scanBody = s.metrics.inputGeometry(r.Body)
			i.geometry.queueBytes.Add(float64(r.size()))
		}
		c := s.class(r.size())
		s.queues[c] = append(s.queues[c], i)
		items = append(items, i)
	}
	for c, n := range sizes {
		s.used[c] += n
	}
	s.signal()
	return items, nil
}

// nextGroup favors small observations up to a byte quantum. Large observations
// get the next turn when the quantum is spent or their oldest wait reaches the limit.
func (s *Store) nextGroup() []*item {
	s.mu.Lock()
	defer s.mu.Unlock()
	var group []*item
	var total int
	for len(s.queues[0])+len(s.queues[1]) > 0 {
		c := 0
		if len(s.queues[0]) == 0 {
			c = 1
		} else if len(s.queues[1]) > 0 && (s.smallBytes >= s.opts.GroupBytes || (s.queues[1][0].queued.Before(s.queues[0][0].queued) && time.Since(s.queues[1][0].queued) >= s.opts.GroupWait)) {
			c = 1
		}
		q := s.queues[c]
		i := q[0]
		if total > 0 && i.record.size() > s.opts.GroupBytes-total {
			break
		}
		q[0] = nil
		s.queues[c] = q[1:]
		if len(s.queues[c]) == 0 {
			s.queues[c] = nil
		}
		group = append(group, i)
		total += i.record.size()
		if c == 1 {
			s.smallBytes = 0
		} else {
			s.smallBytes = min(s.opts.GroupBytes, s.smallBytes+i.record.size())
		}
	}
	if s.metrics != nil {
		now := time.Now()
		for _, i := range group {
			i.geometry.wait.Observe(now.Sub(i.queued).Seconds())
		}
	}
	return group
}

func (s *Store) run() {
	defer close(s.done)
	for {
		s.mu.Lock()
		closing := s.closing
		queued := s.used[0] + s.used[1]
		var first time.Time
		for _, q := range s.queues {
			if len(q) > 0 && (first.IsZero() || q[0].queued.Before(first)) {
				first = q[0].queued
			}
		}
		s.mu.Unlock()
		if first.IsZero() {
			if closing {
				if s.sealDone != nil {
					s.finishSeal(<-s.sealDone)
				}
				return
			}
			select {
			case <-s.wake:
			case err := <-s.sealDone:
				s.finishSeal(err)
			}
			continue
		}
		if delay := time.Until(first.Add(s.opts.GroupWait)); !closing && delay > 0 && queued < s.opts.GroupBytes {
			timer := time.NewTimer(delay)
			select {
			case <-timer.C:
			case <-s.wake:
			case err := <-s.sealDone:
				s.finishSeal(err)
			}
			timer.Stop()
			continue
		}
		s.process(s.nextGroup())
	}
}

func (s *Store) finishSeal(err error) {
	s.sealDone = nil
	if err != nil {
		s.fail(err)
		return
	}
	s.frozenBytes = 0
	if s.metrics != nil {
		s.metrics.frozen.Set(0)
	}
	s.indexMu.Lock()
	defer s.indexMu.Unlock()
	s.sealed = s.frozenEnd
	for name, idx := range s.series {
		for ts, n := range idx.times {
			if n <= s.sealed {
				delete(idx.times, ts)
			}
		}
		if len(idx.times) == 0 {
			delete(s.series, name)
		}
	}
}

func (s *Store) fail(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failure == nil {
		s.failure = err
	}
}

func (s *Store) process(group []*item) {
	if s.sealDone != nil {
		select {
		case err := <-s.sealDone:
			s.finishSeal(err)
		default:
		}
	}
	s.mu.Lock()
	failure := s.failure
	s.mu.Unlock()
	res := make([]error, len(group))
	if failure == nil {
		failure = s.commit(group, res)
	}
	if failure != nil && !errors.Is(failure, ErrBusy) {
		s.fail(failure)
	}
	s.mu.Lock()
	for n, i := range group {
		c := s.class(i.record.size())
		s.used[c] -= i.record.size()
		if i.geometry != nil {
			i.geometry.queueBytes.Sub(float64(i.record.size()))
		}
		if failure != nil {
			res[n] = failure
		}
		i.done <- res[n]
	}
	s.mu.Unlock()
}

func (s *Store) commit(group []*item, results []error) error {
	type key struct {
		series string
		t      int64
	}
	staged := make(map[key]Record, len(group))
	newIDs := make(map[string]uint64)
	var fresh []Record
	var size int
	for n, i := range group {
		r := i.record
		k := key{r.Series, r.Time}
		old, found := staged[k]
		summary, known := s.summaries[r.Series]
		if !found {
			s.indexMu.RLock()
			var lsn uint64
			if idx := s.series[k.series]; idx != nil {
				lsn = idx.times[k.t]
			}
			s.indexMu.RUnlock()
			if lsn == 0 && s.sealed > 0 && known && r.Time <= summary.maxTime {
				matches, err := s.log.sealedRange(context.Background(), k.series, k.t, k.t, s.sealed)
				if err != nil {
					return err
				}
				if len(matches) > 0 {
					lsn = matches[0]
				}
			}
			if lsn != 0 {
				var err error
				old, err = s.log.readRecord(lsn)
				if err != nil {
					return err
				}
				found = true
			}
		}
		if found {
			// A default CRS may have changed since the original observation.
			if !bytes.Equal(old.Body, r.Body) {
				results[n] = fmt.Errorf("%w: series %s, time %d", ErrConflict, r.Series, r.Time)
			}
			continue
		}
		r.SeriesID = summary.id
		if !known {
			r.SeriesID = newIDs[r.Series]
			if r.SeriesID == 0 {
				r.SeriesID = s.last + uint64(len(fresh)) + 1
				newIDs[r.Series] = r.SeriesID
			}
		}
		i.fresh = true
		staged[k] = r
		fresh = append(fresh, r)
		size += r.size()
	}
	if len(fresh) == 0 {
		s.observeConfirmed(group, results)
		return nil
	}
	if size > s.opts.HeadBytes-s.activeBytes-s.frozenBytes {
		// A request larger than half the Head budget may need an early rotation.
		if s.activeBytes > 0 && s.sealDone == nil {
			if err := s.startSeal(); err != nil {
				return err
			}
		}
		return ErrBusy
	}
	first := s.last + 1
	if err := s.log.appendGroup(first, fresh); err != nil {
		return err
	}
	s.indexMu.Lock()
	for n, r := range fresh {
		s.publish(first+uint64(n), r)
	}
	s.indexMu.Unlock()
	s.activeBytes += size
	if s.metrics != nil {
		s.metrics.active.Set(float64(s.activeBytes))
	}
	s.observeConfirmed(group, results)
	if s.activeBytes >= max(1, s.opts.HeadBytes/2) && s.sealDone == nil {
		return s.startSeal()
	}
	return nil
}

func (s *Store) observeConfirmed(group []*item, results []error) {
	if s.metrics == nil {
		return
	}
	now := time.Now()
	for n, i := range group {
		if results[n] != nil {
			continue
		}
		i.geometry.visibility.Observe(now.Sub(i.queued).Seconds())
		if i.fresh {
			i.geometry.newObservations.Inc()
			if len(i.scanBody) > 0 {
				s.metrics.newMembers.Add(countInputMembers(i.scanBody))
			}
		} else {
			i.geometry.duplicates.Inc()
			if len(i.scanBody) > 0 {
				s.metrics.duplicateMembers.Add(countInputMembers(i.scanBody))
			}
		}
	}
}

func (s *Store) startSeal() error {
	last := s.last
	if err := s.log.rotate(last); err != nil {
		return err
	}
	s.sealDone = make(chan error, 1)
	s.frozenEnd = last
	s.frozenBytes = s.activeBytes
	s.activeBytes = 0
	if s.metrics != nil {
		s.metrics.frozen.Set(float64(s.frozenBytes))
		s.metrics.active.Set(0)
	}
	go func(ch chan<- error) { ch <- s.log.seal(last) }(s.sealDone)
	return nil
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
	s.indexMu.RLock()
	names := make(map[string]struct{})
	for name, idx := range s.series {
		if err := ctx.Err(); err != nil {
			s.indexMu.RUnlock()
			return nil, err
		}
		if idx.first <= v.lsn {
			names[name] = struct{}{}
		}
	}
	cut := min(s.sealed, v.lsn)
	s.indexMu.RUnlock()
	if cut > 0 {
		sealed, err := s.log.sealedSeries(ctx, cut)
		if err != nil {
			return nil, err
		}
		for _, name := range sealed {
			names[name] = struct{}{}
		}
	}
	return slices.Sorted(maps.Keys(names)), nil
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
	s.indexMu.RLock()
	var keys []uint64
	if idx := s.series[series]; idx != nil {
		for ts, n := range idx.times {
			if err := ctx.Err(); err != nil {
				s.indexMu.RUnlock()
				return nil, err
			}
			if n <= v.lsn && ts >= mint && ts <= maxt {
				keys = append(keys, n)
			}
		}
	}
	cut := min(s.sealed, v.lsn)
	s.indexMu.RUnlock()
	if cut > 0 {
		diskKeys, err := s.log.sealedRange(ctx, series, mint, maxt, cut)
		if err != nil {
			return nil, err
		}
		keys = append(keys, diskKeys...)
	}
	out := make([]Record, 0, len(keys))
	for _, n := range keys {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		r, err := s.log.readRecord(n)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	slices.SortFunc(out, func(a, b Record) int { return cmp.Compare(a.Time, b.Time) })
	return out, nil
}
