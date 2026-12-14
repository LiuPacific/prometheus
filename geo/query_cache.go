// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"hash/maphash"
	"unsafe"
)

// recentPages is a disposable index. A hit can only name a previously
// published observation. A Part or a readable disk source already owns
// every row here. Neither persistence nor duplicate detection depends on it.
//
// The ledger lock protects the directories and all repurposed links.
// Eviction never needs the Store index lock, files, or a worker.
type recentPages struct {
	seed      maphash.Seed
	keys      []*headRow
	locations []*headPage
	order     pageList
	rows      int
	stats     cacheStats
}

type cacheStats struct {
	hits, misses, exact, skipped, evicted, pressure uint64
}

// Fixed-size hash directories have bounded retained capacity even after
// a burst. The locators, values and collision links are transferred from
// retired Head pages. The only new storage is these two pointer arrays.
func cacheSlots(limit int) (keys, locations int) {
	if limit <= 0 {
		return 0, 0
	}
	keys = min(1<<23, max(1, limit/1024))
	return keys, max(1, keys/16)
}

func cacheDirectoryBytes(limit int) int {
	keys, locations := cacheSlots(limit)
	return (keys + locations) * int(unsafe.Sizeof((*headPage)(nil)))
}

func (b *ledger) initRecent() {
	n, m := cacheSlots(b.accounts[cacheStage].limit)
	if n == 0 {
		return
	}
	b.private(cacheStage, b.directoryBytes())
	b.recent.seed = maphash.MakeSeed()
	b.recent.keys = make([]*headRow, n)
	b.recent.locations = make([]*headPage, m)
}

func (b *ledger) directoryBytes() int {
	return cacheDirectoryBytes(b.accounts[cacheStage].limit)
}

func (c *recentPages) location(n uint64) **headPage {
	return &c.locations[n/locationRows%uint64(len(c.locations))]
}

func (c *recentPages) key(id uint64, at int64) **headRow {
	h := maphash.Comparable(c.seed, struct {
		id uint64
		at int64
	}{id, at})
	return &c.keys[h%uint64(len(c.keys))]
}

// Only an exact timestamp can prove the latest answer without searching
// all newer windows. An older snapshot must ignore a later backfill.
func (c *recentPages) exact(id uint64, at int64, through uint64) uint64 {
	if c.rows == 0 {
		return 0
	}
	for e := *c.key(id, at); e != nil; e = e.older {
		v := &e.value
		if v.index.id == id && v.time == at && v.sequence <= through {
			c.stats.exact++
			return v.sequence
		}
	}
	return 0
}

func (c *recentPages) lookup(n uint64) *memoryPartRow {
	if c.rows != 0 {
		for p := *c.location(n); p != nil; p = p.prevLSN {
			if i := n - p.first; i < uint64(len(p.rows)) && p.rows[i].value.sequence == n {
				return &p.rows[i].value
			}
		}
	}
	return nil
}

// The old stage has already released its locator charge. Its page
// references stay valid until the caller transfers them in this same
// transaction. Never draw on protected installation or write capacity.
func (b *ledger) retainRecent(p *headPage) stage {
	c := &b.recent
	if len(c.keys) == 0 {
		return noStage
	}
	a := &b.accounts[cacheStage]
	cost := p.charge + p.payload
	if b.pressureWaiters != 0 || cost > a.limit-b.directoryBytes() {
		c.stats.skipped++
		return noStage
	}
	for c.order.first != nil && (cost > a.left() || p.charge > b.free()) {
		b.evictRecent(p.charge > b.free())
	}
	if p.charge > b.free() {
		c.stats.skipped++
		return noStage
	}
	// No link may retain a write buffer, another series' Head chain,
	// a mutable locator, or an unflushed sibling.
	p.unflushedPrev, p.unflushedNext = nil, nil
	p.buffer, p.nextBuffer = nil, nil
	head := c.location(p.first)
	p.nextLSN, p.prevLSN = nil, *head
	if p.prevLSN != nil {
		p.prevLSN.nextLSN = p
	}
	*head = p
	for i := range p.rows {
		e := &p.rows[i]
		k := c.key(e.value.index.id, e.value.time)
		e.newer, e.older = nil, *k
		if *k != nil {
			(*k).newer = e
		}
		*k = e
	}
	c.order.add(p)
	c.rows += len(p.rows)
	b.private(cacheStage, p.charge)
	return cacheStage
}

func (b *ledger) evictRecent(pressure bool) {
	c := &b.recent
	p := c.order.first
	c.order.remove(p)
	if p.nextLSN == nil {
		*c.location(p.first) = p.prevLSN
	} else {
		p.nextLSN.prevLSN = p.prevLSN
	}
	if p.prevLSN != nil {
		p.prevLSN.nextLSN = p.nextLSN
	}
	p.nextLSN, p.prevLSN = nil, nil
	for i := range p.rows {
		e := &p.rows[i]
		if e.newer == nil {
			*c.key(e.value.index.id, e.value.time) = e.older
		} else {
			e.newer.older = e.older
		}
		if e.older != nil {
			e.older.newer = e.newer
		}
		e.older, e.newer = nil, nil
	}
	c.rows -= len(p.rows)
	c.stats.evicted++
	if pressure {
		c.stats.pressure++
	}
	p.reference(b, noStage, cacheStage)
	b.private(cacheStage, -p.charge)
}

// Release only enough old pages to serve this request. A reader can
// still pin the data, in which case the charge moves to retiredStage.
func (b *ledger) reclaimRecent(need int) {
	if b.recent.rows == 0 || need <= b.free() {
		return
	}
	for b.recent.order.first != nil && need > b.free() {
		b.evictRecent(true)
	}
	b.commit(cacheStage, retiredStage)
}

func (b *ledger) closeRecent() {
	if len(b.recent.keys) == 0 {
		return
	}
	// Drop both directories as a whole. Readers pin the data pages,
	// never the locator links, so shutdown need not rehash every key.
	for p := b.recent.order.first; p != nil; p = p.next {
		p.reference(b, noStage, cacheStage)
		b.private(cacheStage, -p.charge)
	}
	b.private(cacheStage, -b.directoryBytes())
	b.recent = recentPages{}
	b.commit(cacheStage, retiredStage)
}
