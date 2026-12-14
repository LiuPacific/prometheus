// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bufio"
	"bytes"
	"container/heap"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"math/bits"
	"os"
	"sort"
	"time"

	"github.com/prometheus/prometheus/tsdb/fileutil"
)

// Each part has a single writer for its LSN and time indexes.
type chunkWriter struct {
	packed                  *packedWriter
	dir                     string
	operation               string
	native                  *nativePartWriter
	files                   [4]*os.File
	out                     [4]*bufio.Writer
	count, min, max, offset uint64
	minID, maxID            uint64
	firstMS, lastMS         uint32
	dictPos                 uint64
	previous                chunkKey
	keyCount                uint64
	indexRow                [keyRowSize]byte
}

func (w *chunkWriter) abort() {
	if w.native != nil && w.native.mappedKeys != nil {
		w.native.mappedKeys.close()
	}
	if w.native != nil && w.native.segment != nil {
		w.native.segment.Close()
	}
	for _, f := range w.files {
		if f != nil {
			f.Close()
		}
	}
	if w.dir != "" {
		os.RemoveAll(w.dir)
	}
}

func (w *chunkWriter) beginFrame(n, id uint64, ts int64, size int) error {
	if n <= w.max {
		return errors.New("duplicate or unordered chunk LSN")
	}
	ms := windowOffset(ts)
	if w.count == 0 {
		w.firstMS = ms
		w.minID = id
		w.min = n
	}
	w.firstMS = min(w.firstMS, ms)
	w.lastMS = max(w.lastMS, ms)
	w.minID = min(w.minID, id)
	w.maxID = max(w.maxID, id)
	w.max = n
	w.count++
	b := w.indexRow[:16]
	little.PutUint64(b, n)
	little.PutUint64(b[8:], w.offset)
	if _, err := w.out[1].Write(b); err != nil {
		return err
	}
	w.offset += uint64(size)
	return nil
}

func (w *chunkWriter) key(k chunkKey) error {
	if w.keyCount > 0 && w.previous.compare(k) >= 0 {
		return errors.New("duplicate or unordered chunk key")
	}
	if w.keyCount == 0 || !bytes.Equal(k.series, w.previous.series) {
		if w.keyCount != 0 {
			w.dictPos += uint64(unsignedSize(uint64(len(w.previous.series))) + len(w.previous.series))
		}
		if w.native != nil && w.native.labelBudget >= len(k.series)+64 {
			w.native.labelBudget -= len(k.series) + 64
			w.native.labels[string(k.series)] = w.dictPos
		}
		prefix := binary.PutUvarint(w.indexRow[:], uint64(len(k.series)))
		if _, err := w.out[3].Write(w.indexRow[:prefix]); err != nil {
			return err
		}
		if _, err := w.out[3].Write(k.series); err != nil {
			return err
		}
	}
	b := w.indexRow[:]
	little.PutUint64(b, w.dictPos)
	little.PutUint32(b[8:], windowOffset(k.time))
	little.PutUint64(b[12:], k.lsn)
	little.PutUint32(b[20:], crc32.Update(crc32.Checksum(b[:20], checksums), checksums, k.series))
	if _, err := w.out[2].Write(b); err != nil {
		return err
	}
	w.previous = k
	w.keyCount++
	return nil
}

func (c *chunkDisk) syncPartDirectory(operation, dir string) error {
	f, err := fileutil.OpenDir(dir)
	if err != nil {
		return err
	}
	started := time.Now()
	err = f.Sync()
	elapsed := time.Since(started)
	c.metrics.observeStorageStageDuration(operation, "fsync", elapsed)
	if c.afterDirectorySync != nil {
		c.afterDirectorySync(operation, elapsed)
	}
	return errors.Join(err, f.Close())
}

// The manifest is durable even if retiring the covered WAL then fails.
// Only the publisher that installed that manifest receives the marker.
type walCleanupError struct{ error }

func (e walCleanupError) Unwrap() error { return e.error }

// All new records of a segment are certified by a distinct LSN before counting
// them. Windows may finish in any order. GC considers entire closed segments.
func (c *chunkDisk) publish(add []chunkPart, remove map[string]bool) error {
	if len(remove) > 0 && c.metrics != nil {
		c.metrics.compactPublishing.Store(true)
		defer c.metrics.compactPublishing.Store(false)
	}
	if c.publishError != nil {
		return c.publishError
	}
	m := c.catalog
	var gone []string
	for name := range remove {
		gone = append(gone, c.partDir(chunkPart{Name: name}))
	}
	catalogStarted := time.Now()
	m, err := m.withParts(add, remove, c.metrics)
	c.metrics.observeStorageStage("publish", "catalog", catalogStarted)
	if err != nil {
		return err
	}
	defer os.Remove(m.path)
	old := m.Retired
	if c.progress != nil && m.WALActive {
		if err = c.advanceCoverage(&m); err != nil {
			return err
		}
	}
	installed := time.Now()
	if err := c.install(m, gone, add...); err != nil {
		return err
	}
	c.metrics.observeStorageStage("publish", "install", installed)
	if c.metrics != nil {
		layout := "full"
		if m.BaseCount != 0 {
			layout = "incremental"
			c.metrics.catalogReused.Add(float64(m.BaseCount * catalogRowBytes * int64(catalogOrders)))
		}
		c.metrics.catalogWrites.WithLabelValues(layout).Inc()
		c.metrics.catalogBytes.WithLabelValues(layout).Add(float64((m.Count - m.BaseCount) * catalogRowBytes * int64(catalogOrders)))
	}
	if m.Retired > old {
		c.budget.retireReplay(m.Retired)
		if err = c.retireSegments(old+1, m.Retired); err != nil {
			c.catalogMu.Lock()
			c.publishError = err
			c.catalogMu.Unlock()
			return walCleanupError{err}
		}
	}
	return nil
}

type compactWindowPlan struct {
	window      int64
	counts      [65]uint8 // bits.Len64 is in [0, 64], including malformed zero.
	nonBaseTier int
	seen        bool
	hasNonBase  bool
}

func (p *compactWindowPlan) add(part chunkPart) {
	tier := bits.Len64(part.Count)
	if p.counts[tier] < 2 {
		p.counts[tier]++
	}
	if part.Kind != "base" && (!p.hasNonBase || tier < p.nonBaseTier) {
		p.nonBaseTier, p.hasNonBase = tier, true
	}
}

func (p *compactWindowPlan) tier() (int, bool) {
	for tier, count := range p.counts {
		if count >= 2 {
			return tier, true
		}
	}
	return p.nonBaseTier, p.hasNonBase
}

func (c *chunkDisk) pendingWindows(current int64) int {
	m, unpin := c.pin()
	defer unpin()
	var plan compactWindowPlan
	count := 0
	for p, err := range m.parts(byWindow, nil) {
		if err != nil {
			break
		}
		if p.Window >= current {
			break
		}
		if !plan.seen || p.Window != plan.window {
			if _, pending := plan.tier(); pending {
				count++
			}
			plan = compactWindowPlan{window: p.Window, seen: true}
		}
		plan.add(p)
	}
	if _, pending := plan.tier(); pending {
		count++
	}
	return count
}

type mergeRow struct {
	v *mappedChunk
	i int
	k chunkKey
}
type rowHeap struct {
	rows []mergeRow
	keys bool
}

func (h rowHeap) Len() int { return len(h.rows) }
func (h rowHeap) Less(i, j int) bool {
	if h.keys {
		return h.rows[i].k.compare(h.rows[j].k) < 0
	}
	return h.rows[i].v.n(h.rows[i].i) < h.rows[j].v.n(h.rows[j].i)
}
func (h rowHeap) Swap(i, j int) { h.rows[i], h.rows[j] = h.rows[j], h.rows[i] }
func (h *rowHeap) Push(x any)   { h.rows = append(h.rows, x.(mergeRow)) }
func (h *rowHeap) Pop() any {
	i := len(h.rows) - 1
	v := h.rows[i]
	h.rows = h.rows[:i]
	return v
}

func mergeChunkRows(vs []*mappedChunk, keys bool, emit func(mergeRow) error) error {
	h := rowHeap{keys: keys}
	for _, v := range vs {
		r := mergeRow{v: v}
		if keys {
			var err error
			r.k, err = v.key(0)
			if err != nil {
				return err
			}
		}
		h.rows = append(h.rows, r)
	}
	heap.Init(&h)
	for len(h.rows) > 0 {
		r := h.rows[0]
		if err := emit(r); err != nil {
			return err
		}
		r.i++
		if r.i >= int(r.v.p.Count) {
			heap.Pop(&h)
			continue
		}
		if keys {
			var err error
			r.k, err = r.v.key(r.i)
			if err != nil {
				return err
			}
		}
		h.rows[0] = r
		heap.Fix(&h, 0)
	}
	return nil
}

func (c *chunkDisk) compactWindow(current int64) (bool, error) {
	// A single compactor owns each input set. Flushes may construct and publish
	// unrelated new parts while this compactor retains its catalog generation.
	c.compactMu.Lock()
	defer c.compactMu.Unlock()
	c.sealMu.Lock()
	if c.publishError != nil {
		err := c.publishError
		c.sealMu.Unlock()
		return false, err
	}
	m, release := c.pin()
	c.sealMu.Unlock()
	defer release()
	var plan compactWindowPlan
	for p, err := range m.parts(byWindow, nil) {
		if err != nil {
			return false, err
		}
		if p.Window >= current {
			break
		}
		if !plan.seen || p.Window != plan.window {
			if _, pending := plan.tier(); pending {
				break
			}
			plan = compactWindowPlan{window: p.Window, seen: true}
		}
		plan.add(p)
	}
	tier, pending := plan.tier()
	if !pending {
		return false, nil
	}
	window := plan.window
	// Each opened source needs an index mapping, a column mapping and
	// cursor/merge state. Grow with actual fan-in, even with a huge NOFILE.
	limit := max(2, min((c.openFiles-8)/2, c.workBytes/4096))
	var inputs []chunkPart
	for p, err := range m.parts(byWindow, func(p chunkPart) bool { return p.Window >= window }) {
		if err != nil {
			return false, err
		}
		if p.Window != window {
			break
		}
		if bits.Len64(p.Count) == tier {
			inputs = append(inputs, p)
			if len(inputs) == limit {
				break
			}
		}
	}
	var vs []*mappedChunk
	defer func() {
		for _, v := range vs {
			v.close()
		}
	}()
	names := map[string]bool{}
	for _, p := range inputs {
		v, err := mapChunk(c.partDir(p), p)
		if err != nil {
			return false, err
		}
		vs = append(vs, v)
		names[p.Name] = true
	}
	var total uint64
	for _, v := range vs {
		total += v.p.Count
	}
	w, err := c.newPackedWriter(total)
	if err != nil {
		return false, err
	}
	defer w.abort()
	w.operation = "compact"
	out, err := c.buildCompactedPart(w, vs, window)
	if err != nil {
		return false, err
	}
	waited := time.Now()
	c.sealMu.Lock()
	defer c.sealMu.Unlock()
	c.metrics.observeStorageStage("publish", "wait", waited)
	if c.publishError != nil {
		return false, c.publishError
	}
	// Flush publication can advance the catalog while construction runs. Keep
	// its additions, and never replace an input that another operation removed.
	for _, input := range inputs {
		latest, found, err := c.catalog.named(input.Name)
		if err != nil {
			return false, err
		}
		if !found || latest != input {
			return false, os.RemoveAll(c.partDir(out))
		}
	}
	if err := c.publish([]chunkPart{out}, names); err != nil {
		return false, err
	}
	c.metrics.observePartPublication("compact", 1)
	return true, nil
}

func (c *chunkDisk) checkCoverage(m chunkCatalog, first, last uint64) error {
	pageSize := uint64(max(1, min(64<<10, c.workBytes/32)))
	bits := make([]byte, min((last-first)/8+1, pageSize))
	for lo := first; lo <= last; {
		hi := min(last, lo+uint64(len(bits))*8-1)
		clear(bits)
		var count uint64
		for p, err := range m.parts(byLSN, nil) {
			if err != nil {
				return err
			}
			if p.Min > hi {
				break
			}
			if p.Min > hi || p.Max < lo {
				continue
			}
			idx, rows, err := openLSNIndex(c.partDir(p), p)
			if err != nil {
				return err
			}
			if p.Count > math.MaxInt/16 || len(rows) != int(p.Count)*16 {
				idx.Close()
				return errors.New("invalid Geo coverage index size")
			}
			i := sort.Search(int(p.Count), func(i int) bool { return little.Uint64(rows[i*16:]) >= lo })
			for ; i < int(p.Count); i++ {
				n := little.Uint64(rows[i*16:])
				if n > hi {
					break
				}
				if n < lo {
					idx.Close()
					return errors.New("unordered coverage index")
				}
				delta := n - lo
				mask := byte(1 << (delta % 8))
				if bits[delta/8]&mask != 0 {
					idx.Close()
					return errors.New("overlapping Geo segment coverage")
				}
				bits[delta/8] |= mask
				count++
			}
			if err := idx.Close(); err != nil {
				return err
			}
		}
		if count != hi-lo+1 {
			return errors.New("incomplete Geo segment coverage")
		}
		lo = hi + 1
	}
	return nil
}

// Only segments containing first observations can carry WAL definitions.
// The row at each such LSN must preserve both the original ID and its labels
// in the catalog generation about to take ownership of this segment.
func (c *chunkDisk) checkDefinitionCoverage(m chunkCatalog, first, last uint64) error {
	c.mu.RLock()
	last = min(last, c.lastDefinedID)
	c.mu.RUnlock()
	if last < first {
		return nil
	}
	for p, err := range m.parts(byLSN, nil) {
		if err != nil {
			return err
		}
		if p.Min > last {
			break
		}
		if p.Max < first {
			continue
		}
		v, err := mapChunk(c.partDir(p), p)
		if err != nil {
			return err
		}
		err = c.checkChunkDefinitions(v, first, last)
		v.close()
		if err != nil {
			return err
		}
	}
	return nil
}

func (c *chunkDisk) checkChunkDefinitions(v *mappedChunk, first, last uint64) error {
	i := sort.Search(int(v.p.Count), func(i int) bool { return v.n(i) >= first })
	for ; i < int(v.p.Count); i++ {
		n := v.n(i)
		if n > last {
			break
		}
		c.mu.RLock()
		name := c.seriesNames[n]
		c.mu.RUnlock()
		if name == "" {
			continue
		}
		r, err := v.nativeRow(i, true)
		if err != nil {
			return err
		}
		if r.id != n || string(r.series) != name {
			return fmt.Errorf("uncovered Geo series ID %d at WAL reclamation", n)
		}
	}
	return nil
}
