// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"math/bits"
	"unsafe"
)

// The backing arrays are still charged to D while idle. Only transient
// bytes and cleared descriptors may enter this cache, never typed columns
// or strings retained by a write. The ledger mutex protects the entire cache.
type wireCache struct {
	input  decodeBuckets[Record]
	points decodeBuckets[nativeObservation]
	slots  [8][16][]byte // 1 to 128 KiB classes
	count  [8]uint8
	bytes  int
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

func (b *ledger) dropScratch() {
	b.dropBlocks()
	if b.wires.bytes == 0 {
		return
	}
	b.private(decodeStage, -b.wires.bytes)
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
