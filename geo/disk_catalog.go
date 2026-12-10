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
)

const catalogRowBytes = 96

type catalogOrder int

const (
	byWindow catalogOrder = iota
	byLSN
	byName
	catalogOrders
)

type chunkCatalog struct {
	WALBase     uint64 `json:"wal_base,omitempty"`
	WALActive   bool   `json:"wal_active,omitempty"`
	Width       int64  `json:"width"`
	Prefix      uint64 `json:"prefix"`
	Generation  uint64 `json:"generation"`
	Count       int64  `json:"count"`
	LegacyCount int64  `json:"legacy_count"`
	LegacyEnd   uint64 `json:"legacy_end"`
	dir         string
	path        string
	page        int
}

func legacyEnd(m chunkCatalog) uint64 { return m.LegacyEnd }
func (m chunkCatalog) file(gen uint64) string {
	return filepath.Join(m.dir, "catalog", fmt.Sprintf("%020d.idx", gen))
}
func (m chunkCatalog) legacyFile() string { return filepath.Join(m.dir, "catalog", "legacy") }
func (m chunkCatalog) table() string {
	if m.path != "" {
		return m.path
	}
	return m.file(m.Generation)
}

func partCompare(a, b chunkPart, order catalogOrder) int {
	var cmpKey int
	switch order {
	case byWindow:
		cmpKey = cmp.Compare(a.Window, b.Window)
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
	return chunkPart{Name: string(bytes.TrimRight(b[:24], "\x00")), Kind: kind, Window: int64(little.Uint64(b[32:])), Min: little.Uint64(b[40:]), Max: little.Uint64(b[48:]), Count: little.Uint64(b[56:]), MinID: little.Uint64(b[64:]), MaxID: little.Uint64(b[72:])}, nil
}

func (m chunkCatalog) at(f *os.File, order catalogOrder, i int64) (chunkPart, error) {
	var row [catalogRowBytes]byte
	if _, err := f.ReadAt(row[:], (int64(order)*m.Count+i)*catalogRowBytes); err != nil {
		return chunkPart{}, err
	}
	return readPart(row[:])
}

// Parts streams one sorted directory index with a single bounded page. Seek
// calls binary search on fixed-width disk rows without loading the directory.
func (m chunkCatalog) parts(order catalogOrder, seek func(chunkPart) bool) iter.Seq2[chunkPart, error] {
	return func(yield func(chunkPart, error) bool) {
		if m.Count == 0 {
			return
		}
		f, err := os.Open(m.table())
		if err != nil {
			yield(chunkPart{}, err)
			return
		}
		defer f.Close()
		lo, hi := int64(0), m.Count
		if seek != nil {
			for lo < hi {
				mid := lo + (hi-lo)/2
				p, e := m.at(f, order, mid)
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
		off := (int64(order)*m.Count + lo) * catalogRowBytes
		var r io.Reader = io.NewSectionReader(f, off, (m.Count-lo)*catalogRowBytes)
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

func (m chunkCatalog) legacyAt(i int64) (uint64, error) {
	f, err := os.Open(m.legacyFile())
	if err != nil {
		return 0, err
	}
	defer f.Close()
	var b [8]byte
	_, err = f.ReadAt(b[:], 4+i*8)
	return little.Uint64(b[:]), err
}

func (m chunkCatalog) legacy() iter.Seq2[uint64, error] {
	return func(yield func(uint64, error) bool) {
		if m.LegacyCount == 0 {
			return
		}
		f, err := os.Open(m.legacyFile())
		if err != nil {
			yield(0, err)
			return
		}
		defer f.Close()
		r := bufio.NewReaderSize(io.NewSectionReader(f, 4, 8*m.LegacyCount), max(16, m.page))
		var b [8]byte
		for range m.LegacyCount {
			if _, err = io.ReadFull(r, b[:]); err != nil {
				yield(0, err)
				return
			}
			if !yield(little.Uint64(b[:]), nil) {
				return
			}
		}
	}
}

func (c *chunkDisk) loadCatalog(root string) error {
	m := chunkCatalog{dir: c.dir, page: max(16, min(4096, c.workBytes/64)), Width: geoWindowWidth}
	if err := os.MkdirAll(filepath.Join(c.dir, "catalog"), 0o750); err != nil {
		return err
	}
	f, err := os.Open(root)
	if err != nil {
		return err
	}
	defer f.Close()
	var sig [4]byte
	if _, err = io.ReadFull(f, sig[:]); err != nil {
		return err
	}
	switch string(sig[:]) {
	case "GMF2":
		s, err := f.Stat()
		if err != nil {
			return err
		}
		if s.Size() < 8 || (s.Size()-8)%8 != 0 {
			return errors.New("invalid legacy manifest size")
		}
		m.LegacyCount = (s.Size() - 8) / 8
		crc := crc32.New(checksums)
		crc.Write(sig[:])
		r := bufio.NewReaderSize(io.TeeReader(io.LimitReader(f, m.LegacyCount*8), crc), max(16, m.page))
		var b [8]byte
		for range m.LegacyCount {
			if _, err = io.ReadFull(r, b[:]); err != nil {
				return err
			}
			n := little.Uint64(b[:])
			if n <= m.LegacyEnd || n == math.MaxUint64 {
				return errors.New("invalid legacy manifest cuts")
			}
			m.LegacyEnd = n
		}
		if _, err = io.ReadFull(f, b[:4]); err != nil || little.Uint32(b[:4]) != crc.Sum32() {
			return errors.New("invalid legacy manifest checksum")
		}
		m.Prefix = m.LegacyEnd
		if m.LegacyCount > 0 {
			// The authoritative GMF2 inode remains intact until the GMF3 root
			// is durable. A previous interrupted import may have left a link.
			path := m.legacyFile()
			if err = os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
			if err = os.Link(root, path); err != nil {
				return err
			}
			if err = syncDirectory(filepath.Dir(path)); err != nil {
				return err
			}
		}
	case "GMF3", "GMF4", "GMF5":
		const maxCatalogBytes = 1024
		b, err := io.ReadAll(io.LimitReader(f, maxCatalogBytes-int64(len(sig))+1))
		if err != nil {
			return err
		}
		if len(b) < 4 || len(sig)+len(b) > maxCatalogBytes {
			return errors.New("invalid catalog root size")
		}
		crc := crc32.Update(crc32.Checksum(sig[:], checksums), checksums, b[:len(b)-4])
		if little.Uint32(b[len(b)-4:]) != crc {
			return errors.New("invalid Geo catalog checksum")
		}
		dec := json.NewDecoder(bytes.NewReader(b[:len(b)-4]))
		dec.DisallowUnknownFields()
		if err = dec.Decode(&m); err != nil {
			return err
		}
		if e := dec.Decode(&struct{}{}); !errors.Is(e, io.EOF) {
			return errors.New("trailing data in Geo catalog root")
		}
		if m.Width != geoWindowWidth || m.Count < 0 || m.Count > math.MaxInt64/(catalogRowBytes*int64(catalogOrders)) || m.LegacyCount < 0 || m.LegacyCount > (math.MaxInt64-8)/8 || m.LegacyEnd > m.Prefix || m.Generation == 0 && m.Count != 0 {
			return errors.New("invalid catalog root")
		}
		if err = m.validate(); err != nil {
			return err
		}
	default:
		return fmt.Errorf("unsupported GeoStore manifest signature %q", sig)
	}
	c.nativeFormat = string(sig[:]) == "GMF5"
	c.compactWAL = c.nativeFormat || string(sig[:]) == "GMF4"
	c.catalog = m
	c.reaped = m.Generation
	return nil
}

func (m chunkCatalog) validate() error {
	if m.Count > 0 || m.Generation > 0 {
		info, err := os.Stat(m.table())
		if err != nil {
			return err
		}
		if info.Size() != m.Count*catalogRowBytes*int64(catalogOrders) {
			return errors.New("catalog extent does not match root")
		}
		for order := range catalogOrders {
			var prev chunkPart
			for p, err := range m.parts(order, nil) {
				if err != nil {
					return err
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
	var prev uint64
	for cut, err := range m.legacy() {
		if err != nil {
			return err
		}
		if cut <= prev {
			return errors.New("invalid legacy cut")
		}
		prev = cut
	}
	if prev != m.LegacyEnd {
		return errors.New("invalid legacy tail")
	}
	return nil
}

func (c *chunkDisk) writeCatalog(m chunkCatalog) error {
	encoded := time.Now()
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	signature := "GMF4"
	if c.nativeFormat {
		signature = "GMF5"
	}
	raw := append([]byte(signature), b...)
	raw = little.AppendUint32(raw, crc32.Checksum(raw, checksums))
	f, err := os.CreateTemp(c.dir, ".manifest-")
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
	if err = os.Rename(f.Name(), filepath.Join(c.dir, "manifest")); err != nil {
		return err
	}
	return c.syncPartDirectory("publish", c.dir)
}

// Changed inputs are bounded by the publication batch. Merge the three index
// orders into a temporary disk generation, never cloning all existing rows.
func (m chunkCatalog) withParts(add []chunkPart, remove map[string]bool, stats ...*storeMetrics) (updated chunkCatalog, err error) {
	var metrics *storeMetrics
	if len(stats) != 0 {
		metrics = stats[0]
	}
	encoded := time.Now()
	f, err := os.CreateTemp(filepath.Join(m.dir, "catalog"), ".build-")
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
	m := c.catalog
	if c.pins == nil {
		c.pins = map[uint64]int{}
	}
	c.pins[m.Generation]++
	c.catalogMu.Unlock()
	return m, func() {
		c.catalogMu.Lock()
		c.pins[m.Generation]--
		if c.pins[m.Generation] == 0 {
			delete(c.pins, m.Generation)
		}
		need := c.reaped < c.catalog.Generation
		c.catalogMu.Unlock()
		if need {
			c.reapCatalogs()
		}
	}
}

func (c *chunkDisk) reapCatalogs() {
	c.reapMu.Lock()
	defer c.reapMu.Unlock()
	c.catalogMu.Lock()
	m := c.catalog
	limit := m.Generation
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
				if filepath.Base(name) == name {
					_ = os.RemoveAll(filepath.Join(c.dir, "blocks", name))
				}
			}
			f.Close()
			os.Remove(gc)
		}
		os.Remove(path)
	}
}

func (c *chunkDisk) install(m chunkCatalog, gone []string) error {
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
	if err = os.Rename(m.path, m.file(m.Generation)); err != nil {
		return err
	}
	m.path = ""
	if err = c.syncPartDirectory("publish", filepath.Join(c.dir, "catalog")); err != nil {
		return err
	}
	if err = c.writeCatalog(m); err != nil {
		c.publishError = err
		return err
	}
	if c.afterSealStep != nil {
		c.afterSealStep("manifest-synced")
	}
	c.catalogMu.Lock()
	c.catalog = m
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
		remove := strings.HasPrefix(name, ".build-")
		if strings.HasPrefix(name, "chunk-") {
			_, ok, err := m.named(name)
			if err != nil {
				return err
			}
			remove = !ok
		}
		a, b, found := strings.Cut(name, "-")
		if found {
			first, e1 := strconv.ParseUint(a, 10, 64)
			end, e2 := strconv.ParseUint(b, 10, 64)
			if e1 == nil && e2 == nil && a == walName(first) && b == walName(end) {
				lo, hi := int64(0), m.LegacyCount
				for lo < hi {
					mid := lo + (hi-lo)/2
					n, err := m.legacyAt(mid)
					if err != nil {
						return err
					}
					if n >= end {
						hi = mid
					} else {
						lo = mid + 1
					}
				}
				remove = true
				if lo < m.LegacyCount {
					n, err := m.legacyAt(lo)
					if err != nil {
						return err
					}
					var prev uint64
					if lo > 0 {
						prev, err = m.legacyAt(lo - 1)
						if err != nil {
							return err
						}
					}
					remove = n != end || first != prev+1
				}
			}
		}
		if remove {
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
		if name == "legacy" && m.LegacyCount != 0 || name == filepath.Base(m.table()) && m.Generation != 0 {
			return nil
		}
		if name == "legacy" || strings.HasPrefix(name, ".build-") || strings.HasSuffix(name, ".idx") || strings.HasSuffix(name, ".idx.gc") {
			return os.Remove(filepath.Join(catalogDir, name))
		}
		return nil
	}); err != nil {
		return err
	}
	return eachEntry(c.dir, func(e os.DirEntry) error {
		if !e.IsDir() && strings.HasPrefix(e.Name(), ".manifest-") {
			return os.Remove(filepath.Join(c.dir, e.Name()))
		}
		return nil
	})
}
