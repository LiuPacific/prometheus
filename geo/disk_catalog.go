// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bufio"
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"iter"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/prometheus/tsdb/fileutil"
)

const catalogRowBytes = 96

type catalogOrder int

const (
	byWindow catalogOrder = iota
	byLSN
	byName
	catalogOrders
)

// byLatest reads byWindow backwards without storing another directory.
const byLatest catalogOrder = -1

type chunkCatalog struct {
	BaseGeneration uint64 `json:"base_generation"`
	BaseCount      int64  `json:"base_count"`
	StoreID        uint64 `json:"store_id"`
	Tail           uint64 `json:"wal_tail"`
	Retired        uint64 `json:"wal_retired"`
	TailFirst      uint64 `json:"wal_first"`
	WALBase        uint64 `json:"wal_base,omitempty"`
	WALActive      bool   `json:"wal_active,omitempty"`
	Width          int64  `json:"width"`
	Prefix         uint64 `json:"prefix"`
	Generation     uint64 `json:"generation"`
	Count          int64  `json:"count"`
	dir            string
	path           string
	page           int
	readCache      *queryMappings // Only set on the pinned copy returned by pinReadable.
}

func (m chunkCatalog) file(gen uint64) string {
	return filepath.Join(m.dir, "catalog", fmt.Sprintf("%016x-%020d.idx", m.StoreID, gen))
}

func (m chunkCatalog) table() string {
	if m.path != "" {
		return m.path
	}
	return m.file(m.Generation)
}

func partCompare(a, b chunkPart, order catalogOrder) int {
	var cmpKey int
	switch order {
	case byLatest:
		return partCompare(b, a, byWindow)
	case byWindow:
		cmpKey = cmp.Compare(a.Window, b.Window)
		if cmpKey == 0 {
			cmpKey = cmp.Compare(a.LastMS, b.LastMS)
		}
	case byLSN:
		cmpKey = cmp.Compare(a.Min, b.Min)
	}
	if cmpKey != 0 {
		return cmpKey
	}
	return cmp.Compare(a.Name, b.Name)
}

func encodePart(p chunkPart) (b [catalogRowBytes]byte, err error) {
	if !strings.HasPrefix(p.Name, "chunk-") || len(p.Name) > 24 {
		return b, errors.New("invalid chunk name")
	}
	id, err := strconv.ParseUint(p.Name[6:], 10, 64)
	if err != nil || strconv.FormatUint(id, 10) != p.Name[6:] {
		return b, errors.New("invalid chunk name")
	}
	copy(b[:24], p.Name)
	if p.StoreID == 0 {
		return b, errors.New("missing Geo part identity")
	}
	little.PutUint64(b[80:], p.StoreID)
	if p.FirstMS > p.LastMS || int64(p.LastMS) >= geoWindowWidth {
		return b, errors.New("invalid Geo part time bounds")
	}
	little.PutUint32(b[28:], p.FirstMS)
	little.PutUint32(b[88:], p.LastMS)
	b[25] = 28
	switch p.Kind {
	case "small":
		b[24] = 1
	case "base":
		b[24] = 2
	case "delta":
		b[24] = 3
	default:
		return b, errors.New("invalid chunk kind")
	}
	for i, v := range [...]uint64{uint64(p.Window), p.Min, p.Max, p.Count, p.MinID, p.MaxID} {
		little.PutUint64(b[32+i*8:], v)
	}
	if p.Min == 0 || p.Max < p.Min || p.Count == 0 || p.Count > p.Max-p.Min+1 || p.MinID == 0 || p.MinID > p.MaxID || p.MaxID > p.Max {
		return b, errors.New("invalid chunk descriptor bounds")
	}
	little.PutUint32(b[92:], crc32.Checksum(b[:92], checksums))
	return b, nil
}

func readPart(b []byte) (chunkPart, error) {
	if little.Uint32(b[92:]) != crc32.Checksum(b[:92], checksums) {
		return chunkPart{}, errors.New("invalid catalog row checksum")
	}
	if b[25] != 28 {
		return chunkPart{}, errors.New("unsupported Geo part format")
	}
	kind := ""
	switch b[24] {
	case 1:
		kind = "small"
	case 2:
		kind = "base"
	case 3:
		kind = "delta"
	default:
		return chunkPart{}, errors.New("invalid catalog row kind")
	}
	lo, hi := little.Uint32(b[28:]), little.Uint32(b[88:])
	if lo > hi || int64(hi) >= geoWindowWidth {
		return chunkPart{}, errors.New("invalid Geo part time bounds")
	}
	return chunkPart{FirstMS: lo, LastMS: hi, StoreID: little.Uint64(b[80:]), Name: string(bytes.TrimRight(b[:24], "\x00")), Kind: kind, Window: int64(little.Uint64(b[32:])), Min: little.Uint64(b[40:]), Max: little.Uint64(b[48:]), Count: little.Uint64(b[56:]), MinID: little.Uint64(b[64:]), MaxID: little.Uint64(b[72:])}, nil
}

// The durable tables in a readable catalog are immutable and generation
// pinned. Reuse the same bounded mapping pool as packed data. All other
// readers (including validation before publication) use ordinary files.
type catalogReader struct {
	file   *os.File
	mapped *fileutil.MmapFile
	cache  *queryMappings
	count  int64
}

func (m chunkCatalog) openIndex() (catalogReader, error) {
	const stride = int64(catalogOrders) * catalogRowBytes
	if c := m.readCache; c != nil && len(c.entries) != 0 && m.Count <= int64(c.limit)/stride {
		f, err := c.openTable(m)
		if err != nil {
			return catalogReader{}, err
		}
		if int64(len(f.Bytes())) != m.Count*stride {
			return catalogReader{}, errors.Join(errors.New("catalog extent does not match root"), c.release(f))
		}
		return catalogReader{mapped: f, cache: c, count: m.Count}, nil
	}
	f, err := os.Open(m.table())
	return catalogReader{file: f, count: m.Count}, err
}

func (r catalogReader) close() error {
	if r.mapped != nil {
		return r.cache.release(r.mapped)
	}
	return r.file.Close()
}

func (r catalogReader) at(order catalogOrder, i int64) (chunkPart, error) {
	if order == byLatest {
		order, i = byWindow, r.count-1-i
	}
	off := (int64(order)*r.count + i) * catalogRowBytes
	if r.mapped != nil {
		return readPart(r.mapped.Bytes()[off : off+catalogRowBytes])
	}
	var row [catalogRowBytes]byte
	if _, err := r.file.ReadAt(row[:], off); err != nil {
		return chunkPart{}, err
	}
	return readPart(row[:])
}

// indexRows streams one sorted directory index with a single bounded page. Seek
// calls binary search on fixed-width disk rows without loading the directory.
func (m chunkCatalog) indexRows(order catalogOrder, seek func(chunkPart) bool) iter.Seq2[chunkPart, error] {
	return func(yield func(chunkPart, error) bool) {
		if m.Count == 0 {
			return
		}
		f, err := m.openIndex()
		if err != nil {
			yield(chunkPart{}, err)
			return
		}
		defer func() { _ = f.close() }()
		lo, hi := int64(0), m.Count
		if seek != nil {
			for lo < hi {
				mid := lo + (hi-lo)/2
				p, e := f.at(order, mid)
				if e != nil {
					yield(chunkPart{}, e)
					return
				}
				if seek(p) {
					hi = mid
				} else {
					lo = mid + 1
				}
			}
		}
		if f.mapped != nil || order == byLatest {
			for ; lo < m.Count; lo++ {
				p, e := f.at(order, lo)
				if !yield(p, e) || e != nil {
					return
				}
			}
			return
		}
		off := (int64(order)*m.Count + lo) * catalogRowBytes
		var r io.Reader = io.NewSectionReader(f.file, off, (m.Count-lo)*catalogRowBytes)
		if m.page >= catalogRowBytes {
			r = bufio.NewReaderSize(r, m.page)
		}
		var row [catalogRowBytes]byte
		for ; lo < m.Count; lo++ {
			if _, err = io.ReadFull(r, row[:]); err != nil {
				yield(chunkPart{}, err)
				return
			}
			p, e := readPart(row[:])
			if !yield(p, e) || e != nil {
				return
			}
		}
	}
}

func (m chunkCatalog) named(name string) (chunkPart, bool, error) {
	for p, err := range m.parts(byName, func(p chunkPart) bool { return p.Name >= name }) {
		return p, p.Name == name, err
	}
	return chunkPart{}, false, nil
}

const catalogMagic = "GM32"

func (c *chunkDisk) loadCatalog(root string) error {
	m := chunkCatalog{dir: c.dir, page: 4096}
	info, err := os.Lstat(root)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return errors.New("invalid Geo catalog file type")
	}
	f, err := os.Open(root)
	if err != nil {
		return err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, 1025))
	if err != nil {
		return err
	}
	if len(data) >= 4 && string(data[:4]) == "GM28" {
		return errors.New("unsupported Geo catalog GM28: use a new GM32 directory")
	}
	if len(data) < 8 || len(data) > 1024 || string(data[:4]) != catalogMagic || little.Uint32(data[len(data)-4:]) != crc32.Checksum(data[:len(data)-4], checksums) {
		return errors.New("missing or corrupt Geo catalog header")
	}
	dec := json.NewDecoder(bytes.NewReader(data[4 : len(data)-4]))
	dec.DisallowUnknownFields()
	if err = dec.Decode(&m); err != nil {
		return err
	}
	if err = dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return errors.New("trailing Geo catalog data")
	}
	if m.StoreID == 0 || m.Width != geoWindowWidth || m.Count < 0 || m.Count > math.MaxInt64/(catalogRowBytes*int64(catalogOrders)) ||
		m.Generation == 0 && m.Count != 0 || m.Retired > m.Tail || m.Tail == math.MaxUint64 || m.Prefix < m.WALBase || m.Prefix > math.MaxInt64/16 ||
		m.Retired < m.Tail && (!m.WALActive || m.TailFirst <= m.Prefix) || m.Retired == m.Tail && m.TailFirst != 0 {
		return errors.New("invalid Geo catalog root")
	}
	if m.Generation > 0 {
		dir, err := os.Lstat(filepath.Join(c.dir, "catalog"))
		if err != nil || !dir.IsDir() {
			return errors.New("invalid Geo catalog directory")
		}
	}
	if err = m.validate(); err != nil {
		return err
	}
	c.catalog = m
	c.storeID = m.StoreID
	c.reaped = m.oldestIndex()
	return nil
}

func (m chunkCatalog) validate() error {
	if err := m.validateIndexFiles(); err != nil {
		return err
	}
	if m.Count > 0 || m.Generation > 0 {
		for order := range catalogOrders {
			var prev chunkPart
			for p, err := range m.parts(order, nil) {
				if err != nil {
					return err
				}
				if p.StoreID != m.StoreID {
					return errors.New("foreign Geo part")
				}
				if _, err = encodePart(p); err != nil {
					return err
				}
				if prev.Name != "" && partCompare(prev, p, order) >= 0 {
					return errors.New("unsorted catalog index")
				}
				prev = p
				if order != byName {
					other, ok, err := m.named(p.Name)
					if err != nil {
						return err
					}
					if !ok || other != p {
						return errors.New("inconsistent catalog indexes")
					}
				}
			}
		}
	}
	return nil
}

func (c *chunkDisk) writeCatalog(m chunkCatalog) error {
	encoded := time.Now()
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	signature := catalogMagic
	raw := append([]byte(signature), b...)
	raw = little.AppendUint32(raw, crc32.Checksum(raw, checksums))
	f, err := os.CreateTemp(c.dir, ".manifest-"+storePrefix(m.StoreID))
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(raw)
	c.metrics.observeStorageStage("publish", "encode", encoded)
	synced := time.Now()
	err = errors.Join(err, f.Sync())
	c.metrics.observeStorageStage("publish", "fsync", synced)
	err = errors.Join(err, f.Close())
	if err != nil {
		return err
	}
	if c.afterSealStep != nil {
		c.afterSealStep("manifest-file-synced")
	}
	if err = os.Rename(f.Name(), filepath.Join(c.dir, "manifest")); err != nil {
		return err
	}
	if c.afterSealStep != nil {
		c.afterSealStep("manifest-renamed")
	}
	return c.syncPartDirectory("publish", c.dir)
}

// Changed inputs are bounded by the publication batch. Merge the three index
// orders into a temporary disk generation, never cloning all existing rows.
func (m chunkCatalog) mergeIndex(add []chunkPart, remove map[string]bool, stats ...*storeMetrics) (updated chunkCatalog, err error) {
	var metrics *storeMetrics
	if len(stats) != 0 {
		metrics = stats[0]
	}
	encoded := time.Now()
	f, err := os.CreateTemp(filepath.Join(m.dir, "catalog"), ".build-"+storePrefix(m.StoreID))
	if err != nil {
		return m, err
	}
	defer func() {
		err = errors.Join(err, f.Close())
		if err != nil {
			os.Remove(f.Name())
		}
	}()
	var w io.Writer = f
	flush := func() error { return nil }
	if m.page >= catalogRowBytes {
		bw := bufio.NewWriterSize(f, m.page)
		w = bw
		flush = bw.Flush
	}
	updated = m
	updated.path = f.Name()
	updated.Generation++
	updated.Count = 0
	updated.BaseCount, updated.BaseGeneration = 0, 0
	for order := range catalogOrders {
		slices.SortFunc(add, func(a, b chunkPart) int { return partCompare(a, b, order) })
		count := int64(0)
		emit := func(p chunkPart) error {
			b, e := encodePart(p)
			if e == nil {
				_, e = w.Write(b[:])
			}
			count++
			return e
		}
		i := 0
		for p, e := range m.parts(order, nil) {
			if e != nil {
				return m, e
			}
			if remove[p.Name] {
				continue
			}
			for i < len(add) && partCompare(add[i], p, order) < 0 {
				if err = emit(add[i]); err != nil {
					return m, err
				}
				i++
			}
			if err = emit(p); err != nil {
				return m, err
			}
		}
		for ; i < len(add); i++ {
			if err = emit(add[i]); err != nil {
				return m, err
			}
		}
		updated.Count = count
	}
	flushErr := flush()
	metrics.observeStorageStage("publish", "encode", encoded)
	synced := time.Now()
	err = errors.Join(flushErr, f.Sync())
	metrics.observeStorageStage("publish", "fsync", synced)
	return updated, err
}

func (c *chunkDisk) pin() (chunkCatalog, func()) {
	c.catalogMu.Lock()
	m := c.pinLocked()
	c.catalogMu.Unlock()
	return m, func() { c.unpin(m.oldestIndex(), nil) }
}

func (c *chunkDisk) pinLocked() chunkCatalog {
	m := c.catalog
	if c.pins == nil {
		c.pins = map[uint64]int{}
	}
	c.pins[m.oldestIndex()]++
	return m
}

func (c *chunkDisk) unpin(generation uint64, staged []*readableBatch) {
	c.catalogMu.Lock()
	for _, b := range staged {
		b.readers--
		if b.retired && b.readers == 0 {
			c.retiredReadable--
			c.budget.take(retiredStage, -b.bytes)
		}
	}
	c.pins[generation]--
	if c.pins[generation] == 0 {
		delete(c.pins, generation)
	}
	need := c.reaped < c.catalog.oldestIndex()
	c.catalogMu.Unlock()
	if need {
		c.reapCatalogs()
	}
}

func (c *chunkDisk) reapCatalogs() {
	c.reapMu.Lock()
	defer c.reapMu.Unlock()
	c.catalogMu.Lock()
	m := c.catalog
	limit := m.oldestIndex()
	for g := range c.pins {
		limit = min(limit, g)
	}
	start := c.reaped
	c.reaped = limit
	c.catalogMu.Unlock()
	for g := start; g < limit; g++ {
		path := m.file(g)
		gc := path + ".gc"
		f, err := os.Open(gc)
		if err == nil {
			r := bufio.NewReaderSize(f, 256)
			for {
				line, e := r.ReadString('\n')
				if e != nil {
					break
				}
				name := strings.TrimSuffix(line, "\n")
				if generatedName(name, storePrefix(m.StoreID)+"chunk-") {
					dir := filepath.Join(c.dir, "blocks", name)
					_ = c.mappings.retire(dir)
					_ = os.RemoveAll(dir)
				}
			}
			f.Close()
			os.Remove(gc)
		}
		_ = c.mappings.retire(path)
		os.Remove(path)
	}
}

func (c *chunkDisk) install(m chunkCatalog, gone []string, added ...chunkPart) error {
	if c.publishError != nil {
		return c.publishError
	}
	old := c.catalog
	m.Generation = old.Generation + 1
	// Persist the short retirement list before switching the root. Readers
	// pinned to any earlier generation still own these paths.
	gc, err := os.Create(old.file(old.Generation) + ".gc")
	if err != nil {
		return err
	}
	for _, p := range gone {
		if _, err = fmt.Fprintln(gc, filepath.Base(p)); err != nil {
			break
		}
	}
	err = errors.Join(err, gc.Close())
	if err != nil {
		return err
	}
	if c.afterSealStep != nil {
		c.afterSealStep("catalog-synced")
	}
	if err = os.Rename(m.path, m.file(m.Generation)); err != nil {
		return err
	}
	m.path = ""
	if c.afterSealStep != nil {
		c.afterSealStep("catalog-renamed")
	}
	if err = c.syncPartDirectory("publish", filepath.Join(c.dir, "catalog")); err != nil {
		return err
	}
	if c.afterSealStep != nil {
		c.afterSealStep("catalog-dir-synced")
	}
	if err = c.writeCatalog(m); err != nil {
		c.catalogMu.Lock()
		c.publishError = err
		c.catalogMu.Unlock()
		return err
	}
	if c.afterSealStep != nil {
		c.afterSealStep("manifest-synced")
	}
	c.catalogMu.Lock()
	c.catalog = m
	c.retireReadableLocked(added)
	c.catalogMu.Unlock()
	c.reapCatalogs()
	return nil
}

func (c *chunkDisk) sealedLSN() uint64 {
	c.catalogMu.Lock()
	defer c.catalogMu.Unlock()
	return c.catalog.Prefix
}

func eachEntry(dir string, visit func(os.DirEntry) error) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	for {
		entries, e := f.ReadDir(16)
		for _, v := range entries {
			if err = visit(v); err != nil {
				return err
			}
		}
		if errors.Is(e, io.EOF) {
			return nil
		}
		if e != nil {
			return e
		}
	}
}

// Remove only builder-owned objects after the complete catalog and WAL have
// been validated. Directory iteration and membership checks are both paged.
func (c *chunkDisk) cleanCatalogOrphans() error {
	m := c.catalog
	blocks := filepath.Join(c.dir, "blocks")
	err := eachEntry(blocks, func(e os.DirEntry) error {
		name := e.Name()
		prefix := storePrefix(m.StoreID)
		if !e.IsDir() || !generatedName(name, prefix+"chunk-") {
			return errors.New("unknown Geo block during cleanup")
		}
		_, ok, err := m.named(strings.TrimPrefix(name, prefix))
		if err != nil {
			return err
		}
		if !ok {
			return os.RemoveAll(filepath.Join(blocks, name))
		}
		return nil
	})
	if err != nil {
		return err
	}
	catalogDir := filepath.Join(c.dir, "catalog")
	if err = eachEntry(catalogDir, func(e os.DirEntry) error {
		name := e.Name()
		if m.Generation != 0 && (name == filepath.Base(m.table()) || m.BaseCount > 0 && name == filepath.Base(m.baseIndex().table())) {
			return nil
		}
		if e.Type().IsRegular() && m.ownsIndex(name) {
			return os.Remove(filepath.Join(catalogDir, name))
		}
		return nil
	}); err != nil {
		return err
	}
	return eachEntry(c.dir, func(e os.DirEntry) error {
		if e.Type().IsRegular() && generatedName(e.Name(), ".manifest-"+storePrefix(m.StoreID)) {
			return os.Remove(filepath.Join(c.dir, e.Name()))
		}
		return nil
	})
}
