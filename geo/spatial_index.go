// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"errors"
	"maps"
	"math"
	"os"
	"slices"
	"sync"
	"time"
	"unsafe"

	"go.uber.org/atomic"

	"github.com/prometheus/prometheus/model/labels"
)

var (
	errSpatialBudget = errors.New("insufficient Geo spatial index memory")
	errSpatialRead   = errors.New("incomplete Geo spatial index page")
)

const (
	minGridMembers = 64
	spatialQuantum = 64 << 10
	// Include the map slot, ordered pointer array (including growth) and
	// allocator rounding. Summary and labels are owned by the dictionary.
	spatialSeriesBytes = int(unsafe.Sizeof(spatialSeries{})) + 128
)

type spatialIndexes map[string]*spatialIndex

// A single worker owns all mutations of one metric. Pages and directory
// pointers never escape a read lock. The commit loop only sends a wakeup:
// it neither copies coordinates nor waits for an index or a reader.
type spatialIndex struct {
	store       *Store
	name, scope string
	schema      MetricSchema
	kind        byte
	window      int64
	ctx         context.Context
	stop        context.CancelFunc
	wake        chan struct{}
	done        chan struct{}

	invalid atomic.Bool
	yield   atomic.Bool
	yielded chan struct{} // Protected by mu. Closed as soon as the worker releases its reservation.
	held    atomic.Int64
	used    int // Worker only.

	mu            sync.RWMutex
	built, moving bool
	through       uint64
	now, next     int64
	series        map[uint64]*spatialSeries
	ordered       []*spatialSeries
	sorted, slots int
	rows          uint64
	file          *os.File
	diskBytes     int64
	future        []spatialFuture
	points        *pointDirectory
	stats         spatialStats
}

type spatialFuture struct {
	time int64
	lsn  uint64
}

func (s *Store) spatialTime() int64 {
	if s.spatialClock != nil {
		return s.spatialClock()
	}
	return time.Now().UnixMilli()
}

// The caller holds the file lease. Publish the routing table in one step.
// An old schema can always continue against its original store snapshot.
func (s *Store) configureSpatial(schemas map[string]MetricSchema) {
	s.spatialMu.Lock()
	defer s.spatialMu.Unlock()
	old := s.spatial.Load()
	var next spatialIndexes
	for name, schema := range schemas {
		if schema.Indexes == nil {
			continue
		}
		if next == nil {
			next = make(spatialIndexes)
		}
		if x := old.match(name, schema); x != nil {
			next[name] = x
			continue
		}
		cfg := schema.Indexes.Spatial
		d, _ := cfg.duration() // Already validated by ReceiverOptions.
		ctx, stop := context.WithCancel(context.Background())
		x := &spatialIndex{
			store: s, name: name, schema: schema, scope: cfg.Scope, kind: schemaKind(schema.Geometry),
			window: d.Milliseconds(), ctx: ctx, stop: stop, wake: make(chan struct{}, 1), done: make(chan struct{}),
		}
		next[name] = x
	}
	if next == nil {
		s.spatial.Store(nil)
	} else {
		s.spatial.Store(&next)
	}
	if old != nil {
		for name, x := range *old {
			if next[name] != x {
				x.stop()
			}
		}
		for name, x := range *old {
			if next[name] != x {
				<-x.done
			}
		}
	}
	for name, x := range next {
		if old == nil || (*old)[name] != x {
			go x.run()
		}
	}
}

func (indexes *spatialIndexes) match(name string, schema MetricSchema) *spatialIndex {
	if indexes == nil || schema.Indexes == nil {
		return nil
	}
	x := (*indexes)[name]
	if x == nil || x.schema.Geometry != schema.Geometry || x.schema.DefaultCRS != schema.DefaultCRS ||
		*x.schema.Indexes != *schema.Indexes || !maps.Equal(x.schema.PointAttributes, schema.PointAttributes) ||
		!maps.Equal(x.schema.ObservationAttributes, schema.ObservationAttributes) {
		return nil
	}
	return x
}

func (s *Store) wakeSpatial() {
	if indexes := s.spatial.Load(); indexes != nil {
		for _, x := range *indexes {
			x.notify()
		}
	}
}

func (x *spatialIndex) notify() {
	select {
	case x.wake <- struct{}{}:
	default:
	}
}

func (x *spatialIndex) invalidate() {
	x.invalid.Store(true)
	x.notify()
}

// Reserve optional metadata without evicting other caches or scratch
// buffers. Leave room for new definitions and apply the online and
// recovery constraints across all indexes sharing this ledger.
func (b *ledger) takeSpatial(n int) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	const stage = metadataStage
	if n > 0 {
		limit := b.accounts[stage].limit
		headroom := min(limit/32, 1<<20)
		if b.spatialBytes+n > limit/3*2 || n+headroom > min(b.room(stage), b.longRoom(stage)) {
			return false
		}
	}
	b.spatialBytes += n
	b.private(stage, n)
	b.commit(stage)
	return true
}

// If optional metadata blocks an indivisible definition set, give the
// original write a chance to claim it before retrying the index build.
// No admission, file or dictionary lock is held across the wait.
func (s *Store) yieldSpatial(ctx context.Context) error {
	indexes := s.spatial.Load()
	if indexes == nil {
		return nil
	}
	for _, x := range *indexes {
		x.mu.Lock()
		if x.held.Load() == 0 {
			x.mu.Unlock()
			continue
		}
		if x.yielded == nil {
			x.yielded = make(chan struct{})
			x.yield.Store(true)
			x.notify()
		}
		done := x.yielded
		x.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-done:
		}
	}
	return nil
}

// Prepay allocations in quanta to avoid ledger traffic per observation.
// Index allocations share the metadata hard limit and the global online
// and recovery constraints. Leave headroom for mandatory definitions.
func (x *spatialIndex) reserve(n int) bool {
	held := int(x.held.Load())
	if want := x.used + n; want > held {
		add := (want - held + spatialQuantum - 1) / spatialQuantum * spatialQuantum
		if !x.store.budget.takeSpatial(add) {
			return false
		}
		x.held.Add(int64(add))
	}
	x.used += n
	return true
}

func (x *spatialIndex) release(n int) {
	x.used -= n
	if excess := int(x.held.Load()) - x.used; excess >= 2*spatialQuantum {
		excess = excess / spatialQuantum * spatialQuantum
		x.held.Add(-int64(excess))
		x.store.budget.takeSpatial(-excess)
	}
}

func (x *spatialIndex) drop() {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.built, x.moving = false, false
	x.through, x.rows, x.sorted, x.slots = 0, 0, 0, 0
	x.series, x.ordered, x.future = nil, nil, nil
	x.points = nil
	x.now, x.next = 0, math.MaxInt64
	if x.file != nil {
		_ = x.file.Close()
		x.file = nil
		x.diskBytes = 0
	}
	if held := x.held.Swap(0); held > 0 {
		x.store.budget.takeSpatial(-int(held))
	}
	x.used = 0
	if x.yielded != nil {
		x.yield.Store(false)
		close(x.yielded)
		x.yielded = nil
	}
}

func (x *spatialIndex) run() {
	defer close(x.done)
	defer x.drop()
	// The time tick moves idle windows and also detects a clock rollback.
	var ticks <-chan time.Time
	if x.window > 0 {
		t := time.NewTicker(100 * time.Millisecond)
		defer t.Stop()
		ticks = t.C
	}
	retry := 100 * time.Millisecond
	for x.ctx.Err() == nil {
		if err := x.catchUp(); err != nil {
			if x.ctx.Err() != nil {
				return
			}
			x.stats.failure(err)
			x.drop()
			x.invalid.Store(false)
			select {
			case <-x.ctx.Done():
				return
			case <-time.After(retry):
			}
			retry = min(5*time.Second, retry*2)
			continue
		}
		retry = 100 * time.Millisecond
		select {
		case <-x.ctx.Done():
			return
		case <-x.wake:
		case <-ticks:
		}
	}
}

func (x *spatialIndex) catchUp() error {
	v := x.store.Snapshot()
	if x.yield.Load() {
		return errSpatialBudget
	}
	if x.invalid.Load() {
		return errSpatialRead
	}
	if x.window > 0 && x.built && v.nowMS < x.now {
		x.drop()
	}
	if !x.built {
		if !x.reserve(4096) {
			return errSpatialBudget
		}
		x.mu.Lock()
		x.now, x.next = v.nowMS, math.MaxInt64
		x.series = make(map[uint64]*spatialSeries)
		x.mu.Unlock()
	}
	if x.window > 0 && v.nowMS >= x.next {
		if err := x.advance(v.nowMS); err != nil {
			return err
		}
	}
	if v.lsn > x.through {
		reader := spatialReader{index: x, now: v.nowMS}
		defer reader.close()
		if !x.built && x.scope == "latest" {
			if err := reader.latest(&v.lsn); err != nil {
				return err
			}
		} else {
			for n := x.through + 1; n <= v.lsn; {
				if x.points != nil && x.points.byID != nil {
					if next := x.movePoints(n, v.lsn); next > n {
						n = next
						continue
					}
				}
				if err := reader.add(n); err != nil {
					return err
				}
				n++
			}
		}
	}
	x.mu.Lock()
	if x.sorted != len(x.ordered) {
		// Reordering a million labels can be the slowest part of a
		// rebuild. Drain existing leases, then let queries use ordinary
		// postings and version lookup while the worker owns both arrays.
		x.moving = true
		x.mu.Unlock()
		slices.SortFunc(x.ordered, func(a, b *spatialSeries) int {
			return labels.Compare(*a.summary.parsedLabels.Load(), *b.summary.parsedLabels.Load())
		})
		if x.ctx.Err() != nil {
			return x.ctx.Err()
		}
		if x.yield.Load() {
			return errSpatialBudget
		}
		x.buildPoints()
		x.mu.Lock()
		x.sorted = len(x.ordered)
		x.moving = false
	}
	x.through, x.now, x.built = v.lsn, v.nowMS, true
	x.stats.lastFailure.Store(0)
	x.mu.Unlock()
	return nil
}

func windowStart(now, window int64) int64 {
	if now < math.MinInt64+window {
		return math.MinInt64
	}
	return now - window
}

// The lower endpoint is inclusive. A sample ages out at t+D+1ms.
func (x *spatialIndex) noteExpiry(t int64) {
	if t < math.MaxInt64-x.window {
		x.next = min(x.next, t+x.window+1)
	}
}

func (x *spatialIndex) advance(now int64) error {
	floor := windowStart(now, x.window)
	x.mu.Lock()
	x.moving = true
	x.now, x.next = now, math.MaxInt64
	live := x.ordered[:0]
	for _, s := range x.ordered {
		if x.ctx.Err() != nil {
			x.mu.Unlock()
			return x.ctx.Err()
		}
		h := s.history
		if h == nil {
			delete(x.series, s.summary.id)
			continue
		}
		n := 0
		for n < len(h.rows) && h.rows[n].time < floor {
			x.release(4 * len(h.rows[n].grid))
			n++
		}
		if n > 0 {
			x.rows -= uint64(n)
			if n == len(h.rows) {
				x.release(cap(h.rows)*spatialRowBytes + int(unsafe.Sizeof(spatialHistory{})))
				s.history = nil
				delete(x.series, s.summary.id)
				continue
			}
			h.rows = trimSpatial(x, slices.Delete(h.rows, 0, n), spatialRowBytes)
		}
		live = append(live, s)
		x.noteExpiry(h.rows[0].time)
	}
	clear(x.ordered[len(live):])
	x.ordered = live
	x.sorted = len(live)
	// Go maps do not shrink on deletion. Keep their capacity charged
	// until replacing the directory after a large drop in active keys.
	if len(live)*4 <= x.slots && x.reserve(len(live)*spatialSeriesBytes) {
		fresh := make(map[uint64]*spatialSeries, len(live))
		for _, s := range live {
			fresh[s.summary.id] = s
		}
		x.series = fresh
		x.ordered = slices.Clone(live)
		x.release(x.slots * spatialSeriesBytes)
		x.slots = len(live)
	}
	future := x.future
	x.future = nil
	x.mu.Unlock()
	r := spatialReader{index: x, now: now}
	defer r.close()
	keep := future[:0]
	for _, item := range future {
		if item.time <= now {
			if item.time >= floor {
				if err := r.add(item.lsn); err != nil {
					return err
				}
			}
		} else {
			keep = append(keep, item)
		}
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	for _, item := range keep {
		x.next = min(x.next, item.time)
	}
	x.future = trimSpatial(x, keep, int(unsafe.Sizeof(spatialFuture{})))
	x.moving = false
	return nil
}

func (x *spatialIndex) install(s *spatialSeries, row spatialRow) error {
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.scope == "latest" {
		x.replaceLatest(s, row)
		return nil
	}
	if x.scope == "all" && row.grid != nil {
		if err := x.storeGrid(&row); err != nil {
			return err
		}
	}
	if s.history == nil {
		if !x.reserve(int(unsafe.Sizeof(spatialHistory{}))) {
			return errSpatialBudget
		}
		s.history = new(spatialHistory)
	}
	if err := s.history.insert(x, row); err != nil {
		return err
	}
	x.rows++
	if x.window > 0 {
		x.noteExpiry(row.time)
	}
	return nil
}

// The caller holds the directory lock. Several updates to the
// same key can arrive in any temporal order, including older backfills.
func (x *spatialIndex) replaceLatest(s *spatialSeries, row spatialRow) {
	if s.latest.lsn != 0 {
		if row.time <= s.latest.time {
			x.release(4 * len(row.grid))
			return
		}
		x.release(4 * len(s.latest.grid))
	} else {
		x.rows++
	}
	s.latest = row
	if x.points != nil && s.slot != 0 {
		x.points.place(s)
	}
}
