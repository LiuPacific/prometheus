// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"math/bits"
	"unsafe"
)

// The backing arrays are still charged to D while idle. Only transient
// bytes, cleared descriptors and exclusively owned numeric blocks may enter
// this cache. The ledger mutex protects the entire cache.
type wireCache struct {
	input        decodeBuckets[Record]
	points       decodeBuckets[nativeObservation]
	dense        [memoryPointPageRows + 1][pointFields + 1]*memoryPage
	scans        [scanSizes][scanFields + 1]*memoryPage
	columnBytes  int
	columnWindow uint64
	slots        [8][16][]byte // 1 to 128 KiB classes
	count        [8]uint8
	bytes        int
}

// The eight sizes hold 8 to 1024 members, each with 0 to 4 numeric
// attributes. Capacity changes by whole blocks, never by resizing a slice.
const (
	pointFields = 2
	scanSizes   = 8
	scanFields  = 4
)

// Borrow at most count blocks. The caller has already reserved their full
// live size in D, so each hit cancels one idle charge in the same transaction.
func (b *ledger) takeScans(class, fields, count int) *memoryPage {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.scanRequested += uint64(count)
	b.wires.columnWindow = b.window
	slot := &b.wires.scans[class-1][fields]
	first := *slot
	if first == nil {
		return nil
	}
	size := first.bytes
	last := first
	used := 1
	for used < count && last.idleNext != nil {
		last = last.idleNext
		used++
	}
	*slot, last.idleNext = last.idleNext, nil
	b.wires.columnBytes -= size * used
	b.scanReused += uint64(used)
	b.private(decodeStage, -size*used)
	b.commit(decodeStage)
	return first
}

// The coordinator calls this at durable/staged handoff, under both the
// store index and ledger locks. If a reader outlives the part, the last
// reader discards its block normally. Never reuse storage visible to it.
func (b *ledger) dropPartPage(pg *memoryPage) {
	pg.share.drop(b, partStage, pg.bytes, 1)
	if pg.share.payer != noStage || pg.share.installing != 0 || b.pressureWaiters != 0 || b.wires.columnBytes >= b.goal(decodeStage)/2 {
		return
	}
	size := int(unsafe.Sizeof(*pg))
	var slot **memoryPage
	switch {
	case pg.reusablePoint:
		for i := range pg.point {
			pg.point[i].name = ""
		}
		size += 8*(cap(pg.x)+cap(pg.y)) + memoryAttributeBytes(pg.point)
		slot = &b.wires.dense[len(pg.x)][len(pg.point)]
		*pg = memoryPage{reusablePoint: true, x: pg.x, y: pg.y, point: pg.point}
	case pg.scan != nil && pg.scan.columns != nil && pg.scan.columns.sizeClass != 0:
		m := pg.scan.columns
		for i := range m.attrs {
			m.attrs[i].name = ""
		}
		size += m.resident() + int(unsafe.Sizeof(*pg.scan))
		slot = &b.wires.scans[m.sizeClass-1][len(m.attrs)]
		*pg.scan = nativeObservation{scan: true, columns: m}
		*pg = memoryPage{scan: pg.scan}
	default:
		return
	}
	if b.wires.columnBytes+size > b.goal(decodeStage)/2 || size > b.goal(decodeStage)-b.accounts[decodeStage].used() || size > b.free() {
		return
	}
	pg.bytes = size
	pg.idleNext, *slot = *slot, pg
	b.wires.columnBytes += size
	b.wires.columnWindow = b.window
	b.private(decodeStage, size)
}

// Point pages have at most 256 rows. Each bucket stores exactly one
// row count and attribute count, with no oversized backing array.
func (b *ledger) takePointPage(rows, fields int) *memoryPage {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.pointRequested++
	b.wires.columnWindow = b.window
	slot := &b.wires.dense[rows][fields]
	p := *slot
	if p != nil {
		*slot, p.idleNext = p.idleNext, nil
		b.wires.columnBytes -= p.bytes
		b.pointReused++
		b.private(decodeStage, -p.bytes)
		b.commit(decodeStage)
	}
	return p
}

func wireClass(n int) (int, int) {
	i := max(0, bits.Len(uint(n-1))-10)
	if n <= 0 || i >= len(wireCache{}.count) {
		return -1, 0
	}
	return i, 1024 << i
}

// The caller has already paid for n. On a cache hit, replace that
// reservation with the previously charged array, transferring any slack.
func (l *decodeLease) buffer(n int) []byte {
	i, size := wireClass(n)
	b := l.b
	if i < 0 || size > b.accounts[decodeStage].limit/16 {
		return make([]byte, n)
	}
	b.mu.Lock()
	cache := &b.wires
	if count := cache.count[i]; count > 0 {
		cache.count[i]--
		slot := &cache.slots[i][count-1]
		data := *slot
		*slot = nil
		cache.bytes -= size
		b.private(decodeStage, -n)
		b.commit(decodeStage)
		l.bytes += size - n
		b.mu.Unlock()
		return data[:n]
	}
	b.mu.Unlock()
	if size > n && l.grow(size-n) != nil {
		return make([]byte, n)
	}
	return make([]byte, n, size)
}

// Return scratch before queue admission to allow the next decoder to reuse
// it. Evict on demand under either the decode or the global limit.
func (l *decodeLease) recycle(data []byte) {
	i, size := wireClass(cap(data))
	b := l.b
	if i < 0 || cap(data) != size || size > b.accounts[decodeStage].limit/16 {
		l.bytes -= cap(data)
		b.take(decodeStage, -cap(data))
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	c := &b.wires
	if c.bytes+size > b.goal(decodeStage)/16 || int(c.count[i]) >= len(c.slots[i]) || b.free() < 0 {
		l.bytes -= size
		b.private(decodeStage, -size)
		b.commit(decodeStage)
		return
	}
	c.slots[i][c.count[i]] = data[:size]
	c.count[i]++
	c.bytes += size
	l.bytes -= size
}

// A full flush batch can release many equal-sized pages together.
// Retain up to half of D in these blocks, separate from the small
// transient wire buffers. Give it back after four idle windows.
func (b *ledger) trimColumnBlocks() {
	c := &b.wires
	if c.columnBytes == 0 || c.columnBytes <= b.goal(decodeStage)/2 && b.window-c.columnWindow < 4 {
		return
	}
	b.private(decodeStage, -c.columnBytes)
	c.columnBytes = 0
	clear(c.scans[:])
	clear(c.dense[:])
	b.commit(decodeStage)
}

func (b *ledger) dropScratch() {
	b.dropIndexes()
	b.dropBlocks()
	if b.wires.bytes+b.wires.columnBytes == 0 {
		return
	}
	b.private(decodeStage, -b.wires.bytes-b.wires.columnBytes)
	b.wires = wireCache{}
	b.commit(decodeStage)
}

// The decoder and queue trade only the short-lived descriptors of Point
// rows. The coordinates and sparse attributes live independently in their
// original pages. Never return a live geometry page to the decoder.
type decodeArray[T any] struct {
	rows []T
	next *decodeArray[T]
}

type decodeBuckets[T any] [memoryPointPageRows + 1]*decodeArray[T]

func (a *decodeArray[T]) bytes() int {
	return int(unsafe.Sizeof(*a)) + len(a.rows)*int(unsafe.Sizeof(a.rows[0]))
}

// Preflight paid for an exact-length array. Remove the separate idle charge
// when borrowing one, leaving just the new request's reservation in D.
func (buckets *decodeBuckets[T]) get(b *ledger, n int) *decodeArray[T] {
	b.mu.Lock()
	a := buckets[n]
	if a != nil {
		buckets[n], a.next = a.next, nil
		b.wires.bytes -= a.bytes()
		b.private(decodeStage, -a.bytes())
		b.commit(decodeStage)
	}
	b.mu.Unlock()
	if a == nil {
		a = &decodeArray[T]{rows: make([]T, n)}
	}
	return a
}

// Caller holds the ledger lock. Queue rows must have lost their last
// reference. Request rows have already been cleared during transfer.
func (buckets *decodeBuckets[T]) put(b *ledger, a *decodeArray[T]) bool {
	size := a.bytes()
	if b.wires.bytes+size > b.goal(decodeStage)/16 || size > b.goal(decodeStage)-b.accounts[decodeStage].used() || size > b.free() {
		return false
	}
	n := len(a.rows)
	a.next, buckets[n] = buckets[n], a
	b.wires.bytes += size
	b.private(decodeStage, size)
	return true
}

func (l *decodeLease) records(n int) []Record {
	if l == nil || n > memoryPointPageRows {
		return make([]Record, n)
	}
	l.input = l.b.wires.input.get(l.b, n)
	return l.input.rows
}

func (l *decodeLease) releaseRecords() {
	if l.input == nil {
		return
	}
	b := l.b
	b.mu.Lock()
	size := l.input.bytes()
	l.bytes -= size
	b.private(decodeStage, -size)
	b.wires.input.put(b, l.input)
	l.input = nil
	b.commit(decodeStage)
	b.mu.Unlock()
}
