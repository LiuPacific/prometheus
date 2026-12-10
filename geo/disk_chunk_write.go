// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bufio"
	"bytes"
	"container/heap"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"math/bits"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/prometheus/prometheus/tsdb/fileutil"
)

// Each part has a single writer for its LSN and time indexes.
type chunkWriter struct {
	dir                     string
	operation               string
	native                  *nativePartWriter
	files                   [4]*os.File
	out                     [4]*bufio.Writer
	count, min, max, offset uint64
	minID, maxID            uint64
	dictPos                 uint64
	previous                chunkKey
	keyCount                uint64
	indexRow                [keyRowSize]byte
}

func (c *chunkDisk) newWriter() (*chunkWriter, error) {
	path, err := os.MkdirTemp(filepath.Join(c.dir, "blocks"), ".build-")
	if err != nil {
		return nil, err
	}
	w := &chunkWriter{dir: path, operation: "flush"}
	for i, name := range []string{"data", "lsn", "keys.v1", "series"} {
		f, err := os.Create(filepath.Join(path, name))
		if err != nil {
			w.abort()
			return nil, err
		}
		w.files[i] = f
		w.out[i] = bufio.NewWriterSize(f, max(1, min(16<<10, c.workBytes/16)))
	}
	return w, nil
}

func (w *chunkWriter) abort() {
	if w.native != nil && w.native.mappedKeys != nil {
		w.native.mappedKeys.close()
	}
	if w.native != nil && w.native.points.file != nil {
		w.native.points.file.Close()
	}
	if w.native != nil && w.native.segment != nil {
		w.native.segment.Close()
	}
	for _, f := range w.files {
		if f != nil {
			f.Close()
		}
	}
	os.RemoveAll(w.dir)
}

func (w *chunkWriter) frame(n uint64, f []byte) error {
	if len(f) < frameHeader+16 {
		return errors.New("truncated input record")
	}
	if err := w.beginFrame(n, little.Uint64(f[frameHeader:]), len(f)); err != nil {
		return err
	}
	_, err := w.out[0].Write(f)
	return err
}

func (w *chunkWriter) beginFrame(n, id uint64, size int) error {
	if n <= w.max {
		return errors.New("duplicate or unordered chunk LSN")
	}
	if w.count == 0 {
		w.minID = id
		w.min = n
	}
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
		w.dictPos += uint64(len(w.previous.series))
		if w.native != nil && w.native.labelBudget >= len(k.series)+64 {
			w.native.labelBudget -= len(k.series) + 64
			w.native.labels[string(k.series)] = w.dictPos
		}
		if _, err := w.out[3].Write(k.series); err != nil {
			return err
		}
	}
	b := w.indexRow[:]
	little.PutUint64(b, w.dictPos)
	little.PutUint64(b[8:], uint64(len(k.series)))
	little.PutUint64(b[16:], uint64(k.time))
	little.PutUint64(b[24:], k.lsn)
	little.PutUint32(b[32:], crc32.Update(crc32.Checksum(b[:32], checksums), checksums, k.series))
	if _, err := w.out[2].Write(b); err != nil {
		return err
	}
	w.previous = k
	w.keyCount++
	return nil
}

func (c *chunkDisk) finishPart(w *chunkWriter, win int64, kind string, check func(*mappedChunk) error) (chunkPart, error) {
	if w.native != nil {
		if err := w.native.points.finishMeasured(func(stage string, elapsed time.Duration) {
			c.metrics.observeStorageStageDuration(w.operation, stage, elapsed)
		}); err != nil {
			return chunkPart{}, err
		}
	}
	if w.keyCount != w.count || w.count == 0 {
		return chunkPart{}, errors.New("incomplete Geo output")
	}
	if w.native != nil && w.native.segment != nil {
		encoded := time.Now()
		flushErr := w.native.buffer.Flush()
		c.metrics.observeStorageStage(w.operation, "encode", encoded)
		synced := time.Now()
		syncErr := w.native.segment.Sync()
		c.metrics.observeStorageStage(w.operation, "fsync", synced)
		if err := errors.Join(flushErr, syncErr, w.native.segment.Close()); err != nil {
			return chunkPart{}, err
		}
		w.native.segment = nil
	}
	for i, f := range w.files {
		encoded := time.Now()
		flushErr := w.out[i].Flush()
		c.metrics.observeStorageStage(w.operation, "encode", encoded)
		synced := time.Now()
		syncErr := f.Sync()
		c.metrics.observeStorageStage(w.operation, "fsync", synced)
		if err := errors.Join(flushErr, syncErr, f.Close()); err != nil {
			return chunkPart{}, err
		}
		w.files[i] = nil
	}
	validated := time.Now()
	name := "chunk-" + strings.TrimPrefix(filepath.Base(w.dir), ".build-")
	p := chunkPart{Name: name, Kind: kind, Window: win, Min: w.min, Max: w.max, Count: w.count, MinID: w.minID, MaxID: w.maxID}
	v, err := mapChunk(w.dir, p)
	if err != nil {
		return p, err
	}
	err = v.check(nil, nil)
	if err == nil {
		err = check(v)
	}
	v.close()
	c.metrics.observeStorageStage(w.operation, "validate", validated)
	if err != nil {
		return p, err
	}
	if err = c.syncPartDirectory(w.operation, w.dir); err != nil {
		return p, err
	}
	if c.afterSealStep != nil {
		c.afterSealStep("block-synced")
	}
	if err = os.Rename(w.dir, c.partDir(p)); err != nil {
		return p, err
	}
	if err = c.syncPartDirectory(w.operation, filepath.Dir(w.dir)); err != nil {
		return p, err
	}
	if c.afterSealStep != nil {
		c.afterSealStep("block-renamed")
	}
	return p, nil
}

func (c *chunkDisk) syncPartDirectory(operation, dir string) error {
	f, err := fileutil.OpenDir(dir)
	if err != nil {
		return err
	}
	started := time.Now()
	err = f.Sync()
	c.metrics.observeStorageStage(operation, "fsync", started)
	return errors.Join(err, f.Close())
}

type walView struct {
	first, count uint64
	data, index  *fileutil.MmapFile
}

func (v *walView) close() {
	if v.data != nil {
		v.data.Close()
	}
	if v.index != nil {
		v.index.Close()
	}
}

type walReader struct {
	c     *chunkDisk
	cache walView
}

func (r *walReader) frame(n uint64) ([]byte, error) {
	s := &r.cache
	if n < s.first || n-s.first >= s.count {
		s.close()
		*s = walView{}
		d := r.c.disk
		d.mu.RLock()
		pos := sort.Search(len(d.segments), func(i int) bool { return d.segments[i].first > n }) - 1
		if pos < 0 {
			d.mu.RUnlock()
			return nil, errors.New("missing source WAL")
		}
		seg := d.segments[pos]
		s.first, s.count = seg.first, seg.count
		var err error
		s.data, err = fileutil.OpenMmapFileWithSize(seg.path, int(seg.bytes))
		if err == nil {
			s.index, err = fileutil.OpenMmapFileWithSize(seg.locations.Name(), int(seg.count*8))
		}
		d.mu.RUnlock()
		if err != nil {
			return nil, err
		}
	}
	if n-s.first >= s.count {
		return nil, errors.New("unknown WAL LSN")
	}
	off := little.Uint64(s.index.Bytes()[(n-s.first)*8:])
	data := s.data.Bytes()
	if off > uint64(len(data)) || uint64(len(data))-off < frameHeader {
		return nil, errors.New("invalid WAL offset")
	}
	return walFrame(data[off:], n, r.c.compactWAL)
}

// GWL3 frames borrow the observation body from the mapped input. Recreate
// the self-describing GWL2 representation directly in the bounded output
// buffer, even when an entire MultiPoint exceeds the buffer.
func (c *chunkDisk) writeBlockFrame(w *chunkWriter, n uint64, f []byte) error {
	if len(f) >= frameHeader && string(f[:4]) == "GWL3" {
		r, err := c.decodeWALRecord("GWL3", n, f[frameHeader:])
		if err != nil {
			return err
		}
		if err = w.beginFrame(n, r.SeriesID, walRecordSize(r, true)); err != nil {
			return err
		}
		_, err = writeWALFrame(w.out[0], n, r, "GWL2", c.workBytes/16)
		return err
	}
	return w.frame(n, f)
}

// The output has already passed frame and index validation. Compare the
// complete logical observation against the source before publishing it.
func (c *chunkDisk) equalBlockFrame(src, out []byte, n uint64) bool {
	if string(src[:4]) == "GWL2" {
		return bytes.Equal(src, out)
	}
	a, err := c.decodeWALRecord("GWL3", n, src[frameHeader:])
	if err != nil {
		return false
	}
	b, err := unpackRecord(out[frameHeader:])
	return err == nil && a.SeriesID == b.SeriesID && a.Time == b.Time && a.Series == b.Series && a.CRS == b.CRS && bytes.Equal(a.Body, b.Body)
}

func (c *chunkDisk) writeSmall(lsns []uint64, win, current int64, read func(uint64) ([]byte, error)) (chunkPart, error) {
	slices.Sort(lsns)
	w, err := c.newWriter()
	if err != nil {
		return chunkPart{}, err
	}
	defer w.abort()
	// Body bytes go straight to the output. Keep only fixed-size references
	// into the stable output mapping while ordering the timestamp index.
	for _, n := range lsns {
		f, err := read(n)
		if err != nil {
			return chunkPart{}, err
		}
		if err = c.writeBlockFrame(w, n, f); err != nil {
			return chunkPart{}, err
		}
	}
	if err = w.out[0].Flush(); err != nil {
		return chunkPart{}, err
	}
	data, err := fileutil.OpenMmapFile(w.files[0].Name())
	if err != nil {
		return chunkPart{}, err
	}
	defer data.Close()
	frames := data.Bytes()
	keys := make([]chunkKey, 0, len(lsns))
	for _, n := range lsns {
		if len(frames) < frameHeader {
			return chunkPart{}, io.ErrUnexpectedEOF
		}
		size := little.Uint64(frames[12:])
		if size > uint64(len(frames)-frameHeader) {
			return chunkPart{}, io.ErrUnexpectedEOF
		}
		k, err := frameKey(frames[:frameHeader+size], n, true)
		if err != nil {
			return chunkPart{}, err
		}
		if geoWindow(k.time) != win {
			return chunkPart{}, errors.New("unexpected Geo window")
		}
		keys = append(keys, k)
		frames = frames[frameHeader+size:]
	}
	slices.SortFunc(keys, func(a, b chunkKey) int { return a.compare(b) })
	for _, k := range keys {
		if err = w.key(k); err != nil {
			return chunkPart{}, err
		}
	}
	kind := "small"
	if win < current {
		kind = "delta"
	}
	return c.finishPart(w, win, kind, func(v *mappedChunk) error {
		for i, n := range lsns {
			f, err := read(n)
			if err != nil {
				return err
			}
			out, err := v.frame(i)
			if err != nil {
				return err
			}
			if v.n(i) != n || !c.equalBlockFrame(f, out, n) {
				return errors.New("small block differs from input WAL")
			}
		}
		return nil
	})
}

func (c *chunkDisk) flushChunks(chunks []diskChunk, currentWindow int64) error {
	c.sealMu.Lock()
	defer c.sealMu.Unlock()
	if c.publishError != nil {
		return c.publishError
	}
	reader := walReader{c: c}
	defer reader.cache.close()
	limit := max(1, c.workBytes/256)
	batches := make(map[int64][]uint64)
	size := 0
	flush := func() error {
		var parts []chunkPart
		counts := map[uint64]uint64{}
		for win, ns := range batches {
			p, err := c.writeSmall(ns, win, currentWindow, reader.frame)
			if err != nil {
				return err
			}
			parts = append(parts, p)
			c.mu.RLock()
			for _, n := range ns {
				i := sort.Search(len(c.segments), func(i int) bool { return c.segments[i].first > n }) - 1
				if i < 0 {
					c.mu.RUnlock()
					return errors.New("WAL source reclaimed before publication")
				}
				counts[c.segments[i].first]++
			}
			c.mu.RUnlock()
		}
		if err := c.publish(parts, nil, counts); err != nil {
			return err
		}
		c.metrics.observePartPublication("flush", len(parts))
		clear(batches)
		size = 0
		return nil
	}
	for _, ch := range chunks {
		for _, n := range ch.LSNs {
			batches[ch.Window] = append(batches[ch.Window], n)
			size++
			if size >= limit {
				if err := flush(); err != nil {
					return err
				}
			}
		}
	}
	if size > 0 {
		return flush()
	}
	return nil
}

// All new records of a segment are certified by a distinct LSN before counting
// them. Windows may finish in any order. GC considers entire closed segments.
func (c *chunkDisk) publish(add []chunkPart, remove map[string]bool, counts map[uint64]uint64) error {
	if c.publishError != nil {
		return c.publishError
	}
	m := c.catalog
	var gone []string
	for name := range remove {
		gone = append(gone, filepath.Join(c.dir, "blocks", name))
	}
	catalogStarted := time.Now()
	m, err := m.withParts(add, remove, c.metrics)
	c.metrics.observeStorageStage("publish", "catalog", catalogStarted)
	if err != nil {
		return err
	}
	defer os.Remove(m.path)
	var certify [][2]uint64
	c.mu.RLock()
	for pos, s := range c.segments {
		if pos+1 == len(c.segments) {
			break
		}
		sum := c.covered[s.first] + counts[s.first]
		if sum > s.count {
			c.mu.RUnlock()
			return errors.New("duplicate WAL coverage")
		}
		if sum != s.count {
			break
		}
		m.Prefix = s.first + s.count - 1
		certify = append(certify, [2]uint64{s.first, m.Prefix})
	}
	c.mu.RUnlock()
	validated := time.Now()
	for _, seg := range certify {
		if err := c.checkDefinitionCoverage(m, seg[0], seg[1]); err != nil {
			return err
		}
		if err := c.checkCoverage(m, seg[0], seg[1]); err != nil {
			return err
		}
	}
	c.metrics.observeStorageStage("publish", "validate", validated)
	installed := time.Now()
	if err := c.install(m, gone); err != nil {
		return err
	}
	c.metrics.observeStorageStage("publish", "install", installed)
	for first, n := range counts {
		c.covered[first] += n
	}
	c.mu.Lock()
	var old []*walSegment
	for len(c.segments) > 1 {
		s := c.segments[0]
		if s.first+s.count-1 > m.Prefix {
			break
		}
		old = append(old, s)
		c.segments = c.segments[1:]
		delete(c.covered, s.first)
	}
	c.mu.Unlock()
	for _, s := range old {
		if c.metrics != nil {
			c.metrics.walBytes.Sub(float64(s.bytes))
		}
		if err := errors.Join(s.locations.Close(), os.Remove(s.locations.Name()), os.Remove(s.path)); err != nil {
			return err
		}
	}
	if len(old) > 0 {
		if c.afterSealStep != nil {
			c.afterSealStep("wal-removed")
		}
		return c.syncPartDirectory("publish", filepath.Join(c.dir, "wal"))
	}
	return nil
}

// Counts are immutable catalog metadata. Equal bit lengths form bounded size
// tiers without reading geometry or adding anything to the on-disk format.
// At most one base per tier is settled; a lone non-base still needs conversion.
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
	return count + int(m.LegacyCount)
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
	if c.catalog.LegacyCount > 0 {
		// Legacy migration also updates legacy-prefix metadata. Keep its older
		// recovery-compatible transaction serialized until it has been replaced.
		err := c.migrateLegacy()
		c.sealMu.Unlock()
		return true, err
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
	// Revisit only the chosen window, retaining at most 16 descriptors. A
	// large existing base never accompanies much smaller new deltas. Merging
	// two or more same-tier bases advances a tier, so repeated calls converge.
	inputs := make([]chunkPart, 0, 16)
	for p, err := range m.parts(byWindow, func(p chunkPart) bool { return p.Window >= window }) {
		if err != nil {
			return false, err
		}
		if p.Window != window {
			break
		}
		if bits.Len64(p.Count) == tier {
			inputs = append(inputs, p)
			if len(inputs) == cap(inputs) {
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
	w, err := c.newWriter()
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
	if err := c.publish([]chunkPart{out}, names, nil); err != nil {
		return false, err
	}
	c.metrics.observePartPublication("compact", 1)
	return true, nil
}

func (c *chunkDisk) buildCompactedPart(w *chunkWriter, vs []*mappedChunk, window int64) (chunkPart, error) {
	if c.nativeFormat {
		return c.compactNative(w, vs, window)
	}
	encoded := time.Now()
	if err := mergeChunkRows(vs, false, func(r mergeRow) error {
		f, err := r.v.frame(r.i)
		if err != nil {
			return err
		}
		return w.frame(r.v.n(r.i), f)
	}); err != nil {
		return chunkPart{}, err
	}
	if err := mergeChunkRows(vs, true, func(r mergeRow) error { return w.key(r.k) }); err != nil {
		return chunkPart{}, err
	}
	c.metrics.observeStorageStage("compact", "encode", encoded)
	return c.finishPart(w, window, "base", func(v *mappedChunk) error {
		i := 0
		err := mergeChunkRows(vs, false, func(r mergeRow) error {
			if i >= int(v.p.Count) || v.n(i) != r.v.n(r.i) {
				return errors.New("merged LSN set differs")
			}
			a, err := v.frame(i)
			if err != nil {
				return err
			}
			b, err := r.v.frame(r.i)
			if err != nil {
				return err
			}
			if !slices.Equal(a, b) {
				return errors.New("merged record differs")
			}
			i++
			return nil
		})
		if err == nil && i != int(v.p.Count) {
			return errors.New("extra merged record")
		}
		return err
	})
}

// Legacy blocks can span windows. Split one whole block into budgeted runs and
// replace its catalog entry only after every old row has an identical output.
func (c *chunkDisk) migrateLegacy() error {
	m := c.catalog
	last := legacyEnd(m)
	first := uint64(1)
	if m.LegacyCount > 1 {
		prev, e := m.legacyAt(m.LegacyCount - 2)
		if e != nil {
			return e
		}
		first = prev + 1
	}
	path := c.blockPath(first, last)
	v, err := openGeoBlock(path, last-first+1)
	if err != nil {
		return err
	}
	defer func() { _ = v.close() }()
	tmp, err := os.MkdirTemp(filepath.Join(c.dir, "blocks"), ".build-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	reader := legacyFrames{block: v, first: first, workBytes: c.workBytes, scratchDir: tmp}
	defer reader.closeFrame()
	read := reader.read
	parent := m
	defer func() {
		if m.path != "" {
			os.Remove(m.path)
		}
	}()
	var add []chunkPart
	outputs := 0
	limit := uint64(max(1, c.workBytes/256))
	for begin := first; begin <= last; {
		end := min(last, begin+limit-1)
		windows := map[int64][]uint64{}
		for n := begin; n <= end; n++ {
			r, err := v.legacyIdentity(n - first)
			if err != nil {
				return err
			}
			win := geoWindow(r.Time)
			windows[win] = append(windows[win], n)
		}
		for win, ns := range windows {
			p, err := c.writeSmall(ns, win, math.MinInt64, read)
			if err != nil {
				return err
			}
			add = append(add, p)
			outputs++
		}
		next, e := m.withParts(add, nil)
		if e != nil {
			return e
		}
		if m.path != "" {
			os.Remove(m.path)
		}
		m = next
		add = add[:0]
		begin = end + 1
	}
	m.LegacyCount = parent.LegacyCount - 1
	m.LegacyEnd = first - 1
	if err := c.install(m, []string{path}); err != nil {
		return err
	}
	c.metrics.observePartPublication("compact", outputs)
	return nil
}

// checkCoverage proves segment coverage from the actual sorted LSN indexes.
// Count alone cannot distinguish, for example, [1, 2, 2] from [1, 2, 3].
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
			idx, err := fileutil.OpenMmapFile(filepath.Join(c.partDir(p), "lsn"))
			if err != nil {
				return err
			}
			rows := idx.Bytes()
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
		if bytes.HasPrefix(v.data.Bytes(), []byte(nativeRowMagic)) {
			r, err := v.nativeRow(i, true)
			if err != nil {
				return err
			}
			if r.id != n || string(r.series) != name {
				return fmt.Errorf("uncovered Geo series ID %d at WAL reclamation", n)
			}
			continue
		}
		f, err := v.frame(i)
		if err != nil {
			return err
		}
		k, err := frameKey(f, n, true)
		if err != nil {
			return err
		}
		if little.Uint64(f[frameHeader:]) != n || string(k.series) != name {
			return fmt.Errorf("uncovered Geo series ID %d at WAL reclamation", n)
		}
	}
	return nil
}
