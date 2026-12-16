// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"hash/maphash"
	"math/bits"
	"sync"
	"unsafe"

	"go.uber.org/atomic"
)

const (
	cacheShards       = 16
	cacheWays         = 4
	cacheMaxFills     = 16
	cacheMaxFillBytes = 256 << 10
	cacheFixedCost    = 64 << 10
	cacheSlotCost     = 160
)

// The cache belongs to one store. A key is physical, so distinct queries,
// snapshots and row numbers may share bytes but never share query decisions.
// There are no pointers to mappings, schema objects or decoded observations.
type columnBlockKey struct {
	store, generation                              uint64
	page                                           diskPageRef
	descriptor, payload                            uint64
	ordinal, size, stored, descriptorCRC, checksum uint32
	flags                                          byte
}

func (k columnBlockKey) kind() int {
	if k.ordinal == 0 {
		return cacheHeader
	}
	return cacheValue
}

func (k columnBlockKey) score(heat uint8) int {
	return int(heat) * (1 + bits.OnesCount8(k.flags&(columnPacked|columnDelta|columnDecimal)))
}

// History stores a fingerprint only for admission. All hits compare the
// complete key. A retired slot keeps its charge until the last lease ends.
type columnSlot struct {
	key                  columnBlockKey
	data                 []byte
	touched, fingerprint uint64
	epoch                uint64 // Stored in the first slot of each four-way set.
	readers              uint32
	heat, history        uint8
	retired, building    bool
}

type columnShard struct {
	mu     sync.Mutex
	tick   uint64
	stride uint64
	slots  []columnSlot
	fills  [2]columnFill
}

// Each fill has a single owner from election to publication. Only the owner
// touches data. The target slot cannot be borrowed or evicted in this interval.
type columnFill struct {
	shard  *columnShard
	victim *columnSlot
	key    columnBlockKey
	data   []byte
	heat   uint8
	base   int
}

type columnCache struct {
	series         *seriesCache
	shards         [cacheShards]columnShard
	seed           maphash.Seed
	maxItem        int
	paused, active atomic.Bool
	// The coordinator owns the traversal. The ledger lock protects force.
	cursor, remaining int
	force             bool
}

type recentPages struct {
	cache *columnCache
	stats [2]queryBlockStats
	reads [4]atomic.Uint64
}

// Keep the budget independent of allocator growth. Check the bounds on the
// concrete Go types so new fields cannot silently outgrow the directory.
const (
	_ = uint(cacheFixedCost - int(unsafe.Sizeof(columnCache{})) - int(unsafe.Sizeof(recentPages{})))
	_ = uint(cacheSlotCost - int(unsafe.Sizeof(columnSlot{})))
)

func cacheSlots(limit int) int {
	if limit <= 0 {
		return 0
	}
	return 1 << (bits.Len(uint(min(65536, max(64, limit/4096)))) - 1)
}

func cacheDirectoryBytes(limit int) int {
	if limit <= 0 {
		return 0
	}
	return cacheFixedCost + cacheSlotCost*cacheSlots(limit)
}

func (b *ledger) directoryBytes() int {
	return cacheDirectoryBytes(b.accounts[cacheStage].limit)
}

func (b *ledger) initRecent() {
	limit := b.accounts[cacheStage].limit
	if limit == 0 {
		return
	}
	b.private(cacheStage, b.directoryBytes())
	c := &columnCache{seed: maphash.MakeSeed(), maxItem: min(64<<10, (limit-b.directoryBytes())/8)}
	for i := range c.shards {
		c.shards[i].slots = make([]columnSlot, cacheSlots(limit)/cacheShards)
		c.shards[i].stride = 4096 / uint64(len(c.shards[i].slots))
	}
	b.recent.cache = c
}

// A page read can admit a bounded number of blocks. Keep new entries
// private until the row, its projection and its locator have all validated.
type columnCacheRead struct {
	b     *ledger
	q     *Query
	page  columnBlockKey
	fills [cacheMaxFills]*columnFill
	n     int
}

type columnLease struct {
	shard  *columnShard
	slot   *columnSlot
	fill   *columnFill
	number uint64
	scalar bool
}

// Decay every 4096 shard accesses, staggered by set. Apply elapsed
// periods only on touching that set, so a hot lookup need not write to
// an unrelated cold cache line. Counts saturate at eight bits.
func (s *columnShard) group(base int) []columnSlot {
	group := s.slots[base : base+cacheWays]
	epoch := (s.tick + uint64(base)*s.stride) >> 12
	if elapsed := epoch - group[0].epoch; elapsed != 0 {
		group[0].epoch = epoch
		for i := range group {
			group[i].heat >>= elapsed
			group[i].history >>= elapsed
		}
	}
	return group
}

func (r *columnCacheRead) acquire(key columnBlockKey) columnLease {
	return r.lookup(key, -1)
}

// When a query needs just one dense numeric value, copy it before
// unlocking. No cache bytes escape and no second critical section is
// needed to return the reader. Other projections retain a short lease.
func (r *columnCacheRead) lookup(key columnBlockKey, scalar int) columnLease {
	c := r.b.recent.cache
	stats := &r.b.recent.stats[key.kind()]
	n := int(key.size)
	stats.add(blockRequest, n)
	switch {
	case c == nil:
		stats.add(blockDisabled, n)
		return columnLease{}
	case key.generation == 0:
		stats.add(blockUnmapped, n)
		return columnLease{}
	case n > c.maxItem:
		stats.add(blockTooLarge, n)
		return columnLease{}
	}
	h := maphash.Comparable(c.seed, key)
	s := &c.shards[h%cacheShards]
	if !s.mu.TryLock() {
		stats.add(blockBusy, n)
		return columnLease{}
	}
	defer s.mu.Unlock()
	s.tick++
	base := int(h/cacheShards) & (len(s.slots) - cacheWays)
	group := s.group(base)
	var victim *columnSlot
	for i := range group {
		p := &group[i]
		if p.retired || p.building {
			if p.key == key {
				stats.add(blockBusy, n)
				return columnLease{}
			}
			continue
		}
		if p.key == key {
			if p.heat < 255 {
				p.heat++
			}
			p.touched = s.tick
			stats.add(blockHit, n)
			if scalar >= 0 && scalar < len(p.data)/8 {
				return columnLease{number: little.Uint64(p.data[scalar*8:]), scalar: true}
			}
			p.readers++
			stats.borrowed.Add(1)
			return columnLease{shard: s, slot: p}
		}
		if p.readers != 0 {
			continue
		}
		if victim == nil || len(p.data) == 0 || len(victim.data) > 0 && p.weaker(victim) {
			victim = p
		}
	}
	stats.add(blockMiss, n)
	history := &group[(h/cacheShards)%cacheWays]
	for i := range group {
		if group[i].fingerprint == h {
			history = &group[i]
			break
		}
		if group[i].history < history.history {
			history = &group[i]
		}
	}
	if history.fingerprint != h || history.history == 0 {
		history.fingerprint, history.history = h, 1
		stats.add(blockCold, n)
		return columnLease{}
	}
	if history.history < 255 {
		history.history++
	}
	if r.q.cacheItems >= cacheMaxFills || n > cacheMaxFillBytes-r.q.cacheBytes {
		stats.add(blockQueryLimit, n)
		return columnLease{}
	}
	if c.paused.Load() {
		stats.add(blockPressure, n)
		return columnLease{}
	}
	if victim == nil {
		stats.add(blockPinned, n)
		return columnLease{}
	}
	if len(victim.data) > 0 {
		candidate := key.score(history.history) * len(victim.data)
		current := victim.key.score(victim.heat) * n
		if candidate < current || candidate == current && s.tick-victim.touched < 4096 {
			stats.add(blockConflict, n)
			return columnLease{}
		}
	}
	var fill *columnFill
	for i := range s.fills {
		f := &s.fills[i]
		if f.key == key {
			stats.add(blockBusy, n)
			return columnLease{}
		}
		if f.victim == nil {
			fill = f
		}
	}
	if fill == nil {
		stats.add(blockBusy, n)
		return columnLease{}
	}
	victim.building = true
	*fill = columnFill{shard: s, victim: victim, key: key, heat: history.history, base: base}
	r.fills[r.n] = fill
	r.n++
	r.q.cacheItems++
	r.q.cacheBytes += n
	stats.building.Add(1)
	return columnLease{fill: fill}
}

func (p *columnSlot) weaker(other *columnSlot) bool {
	a := p.key.score(p.heat) * len(other.data)
	b := other.key.score(other.heat) * len(p.data)
	return a < b || a == b && p.touched < other.touched
}

// Reserve the full retained capacity while any old slot is still live. A
// rejected fill never changes the row returned by the ordinary decode.
func (r *columnCacheRead) copy(f *columnFill, data []byte) {
	b := r.b
	n := len(data)
	stats := &b.recent.stats[f.key.kind()]
	b.mu.Lock()
	if b.pressureWaiters != 0 || b.free() < 0 || b.recent.cache.paused.Load() {
		b.mu.Unlock()
		stats.add(blockPressure, n)
		return
	}
	// When eviction and allocation cannot coexist, release an elected
	// unpinned victim before retrying. The slot stays unavailable during
	// this operation. Nothing is credited for a future release.
	if extra := n + b.accounts[cacheStage].used() - b.goal(cacheStage); extra > 0 && extra <= len(f.victim.data) {
		b.mu.Unlock()
		f.shard.mu.Lock()
		freed := f.victim.remove(b, blockEvict)
		f.shard.mu.Unlock()
		b.returnBlocks(freed)
		b.mu.Lock()
		if b.pressureWaiters != 0 || b.free() < 0 || b.recent.cache.paused.Load() {
			b.mu.Unlock()
			stats.add(blockPressure, n)
			return
		}
	}
	if !b.canGrow(cacheStage, n) {
		target := n > b.goal(cacheStage)-b.accounts[cacheStage].used()
		b.mu.Unlock()
		if target {
			stats.add(blockTarget, n)
		} else {
			stats.add(blockPressure, n)
		}
		return
	}
	b.promise(cacheStage, n)
	b.recent.cache.active.Store(true)
	b.commit(cacheStage)
	b.mu.Unlock()
	f.data = make([]byte, n)
	copy(f.data, data)
	if f.key.ordinal == 0 && f.key.flags&columnDelta != 0 {
		// The decoder has already checked every addition for overflow.
		// Only mutate this private copy, never the source mapping.
		var at uint64
		for i := int(f.key.page.count) * 8; i < int(f.key.page.count)*16; i += 8 {
			at += little.Uint64(f.data[i:])
			little.PutUint64(f.data[i:], at)
		}
	}
}

func (r *columnCacheRead) finish(ok bool) {
	b := r.b
	var n int
	for _, f := range r.fills[:r.n] {
		n += len(f.data)
	}
	if n > 0 {
		b.mu.Lock()
		ok = ok && b.pressureWaiters == 0 && b.free() >= 0 && b.accounts[cacheStage].used() <= b.goal(cacheStage)
		// The reservation becomes ownership before any reader can reach
		// the copy. Rejected copies are released after removing all links.
		b.promise(cacheStage, -n)
		b.private(cacheStage, n)
		b.commit(cacheStage)
		b.mu.Unlock()
	}
	var released int
	for _, f := range r.fills[:r.n] {
		s, p := f.shard, f.victim
		s.mu.Lock()
		stats := &b.recent.stats[f.key.kind()]
		if ok && f.data != nil && !b.recent.cache.paused.Load() {
			s.group(f.base)
			if p.data != nil {
				released += p.remove(b, blockEvict)
			}
			p.key, p.data, p.heat, p.touched = f.key, f.data, f.heat, s.tick
			stats.admitted(len(f.data))
		} else if f.data != nil {
			released += len(f.data)
			stats.add(blockCancelled, len(f.data))
		}
		p.building = false
		*f = columnFill{}
		stats.building.Add(-1)
		s.mu.Unlock()
	}
	b.returnBlocks(released)
}

func (p *columnSlot) remove(b *ledger, reason int) int {
	stats := &b.recent.stats[p.key.kind()]
	n := len(p.data)
	stats.add(reason, n)
	stats.resident.Add(-1)
	p.key, p.data, p.retired = columnBlockKey{}, nil, false
	return n
}

func (l columnLease) release(b *ledger) {
	l.shard.mu.Lock()
	p := l.slot
	p.readers--
	b.recent.stats[p.key.kind()].borrowed.Add(-1)
	n := 0
	if p.readers == 0 && p.retired {
		n = p.remove(b, blockTrim)
	}
	l.shard.mu.Unlock()
	b.returnBlocks(n)
}

func (b *ledger) returnBlocks(n int) {
	if n == 0 {
		return
	}
	b.mu.Lock()
	b.private(cacheStage, -n)
	b.commit(cacheStage)
	b.mu.Unlock()
	b.notifyCache()
}

func (b *ledger) notifyCache() {
	select {
	case b.wake <- struct{}{}:
	default:
	}
}

// Call with the ledger lock. A writer never acquires a shard or counts a
// future eviction towards its own request. Reclamation runs on the coordinator.
func (b *ledger) reclaimRecent(need int) {
	c := b.recent.cache
	if c == nil || c.force || b.accounts[cacheStage].used() <= b.directoryBytes() || need <= b.free() {
		return
	}
	c.force = true
	c.paused.Store(true)
	b.notifyCache()
}

// Called only by the coordinator, with no budget or index lock. Never retry
// the same pinned slots in a loop. The last reader triggers a wakeup.
func (b *ledger) trimRecent() {
	c := b.recent.cache
	if c == nil || !c.active.Load() {
		return
	}
	b.mu.Lock()
	goal := b.goal(cacheStage)
	if c.force || b.pressureWaiters != 0 || b.free() < 0 {
		goal = b.directoryBytes()
	}
	need := b.accounts[cacheStage].used() - goal
	if need <= 0 {
		c.remaining = 0
		c.force = false
		c.paused.Store(false)
		c.active.Store(b.accounts[cacheStage].used() > b.directoryBytes())
		b.mu.Unlock()
		return
	}
	c.paused.Store(true)
	b.mu.Unlock()
	if c.series != nil {
		if n := c.series.drop(); n != 0 {
			b.returnBlocks(n)
			if n >= need {
				return
			}
			need -= n
		}
	}
	total := len(c.shards[0].slots) * cacheShards
	if c.remaining == 0 {
		c.remaining = total
	}
	released := 0
	for range min(64, c.remaining) {
		i := c.cursor
		c.cursor = (i + 1) % total
		c.remaining--
		s := &c.shards[i%cacheShards]
		s.mu.Lock()
		p := &s.slots[i/cacheShards]
		if p.data != nil && !p.building {
			if p.readers == 0 {
				released += p.remove(b, blockTrim)
			} else {
				p.retired = true
			}
		}
		s.mu.Unlock()
		if released >= need {
			break
		}
	}
	b.returnBlocks(released)
	if c.remaining > 0 {
		b.notifyCache()
	}
}

// Called after the coordinator exits under exclusive filesMu and ledger.mu.
// Every projection has returned its leases and resolved its private fills.
func (b *ledger) closeRecent() {
	c := b.recent.cache
	if c == nil {
		return
	}
	for i := range c.shards {
		c.shards[i].slots = nil
	}
	for i := range b.recent.stats {
		b.recent.stats[i].resident.Store(0)
	}
	b.private(cacheStage, -b.accounts[cacheStage].owned)
	b.recent.cache = nil
	b.commit(cacheStage)
}
