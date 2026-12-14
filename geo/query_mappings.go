// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"errors"
	"os"
	"strings"
	"sync"

	"github.com/cespare/xxhash/v2"

	"github.com/prometheus/prometheus/tsdb/fileutil"
)

// Only immutable files are shared. A reader owns its cursor, decoded
// columns and integrity checks, and pins the catalog until after release.
// File control records and short paths are paid from J. The separate
// address cap bounds retained mappings, not the operating system's RSS.
const (
	mappingControlBytes = 1024
	maxMappingPath      = 512
	maxMappingSlots     = 256
)

type queryMapping struct {
	file       *fileutil.MmapFile
	last       uint64
	generation uint64
	readers    int
	retired    bool
	next       uint16
	table      catalogIdentity
}

// The store and generation determine a catalog file only within one
// directory. Temporary catalog files have no such identity.
type catalogIdentity struct {
	dir               string
	store, generation uint64
}

type queryMappings struct {
	mu          sync.Mutex
	entries     []queryMapping
	heads       [maxMappingSlots]uint16
	tables      [2]*queryMapping // Last base and recent lookups, owned by entries.
	tick        uint64
	generation  uint64
	limit, size int
	closed      bool
	metrics     *storeMetrics
}

// A catalog lookup is common to both the time index and the LSN index.
// Reuse the mapping lease without formatting the same filename for every
// observation. Unlike a file pointer, a slot is stable until store close.
// Unlink clears its identity, and retirement excludes it immediately.
func (c *queryMappings) openTable(m chunkCatalog) (*fileutil.MmapFile, error) {
	if m.path != "" || m.dir == "" {
		return c.open(m.table())
	}
	id := catalogIdentity{dir: m.dir, store: m.StoreID, generation: m.Generation}
	c.mu.Lock()
	for _, entry := range c.tables {
		if entry == nil || entry.retired || entry.table != id {
			continue
		}
		c.tick++
		entry.last = c.tick
		entry.readers++
		f := entry.file
		c.mu.Unlock()
		if c.metrics != nil {
			c.metrics.mappingHits.Inc()
		}
		return f, nil
	}
	c.mu.Unlock()
	path := m.table()
	f, err := c.open(path)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	for j := *c.bucket(path); j != 0; {
		entry := &c.entries[j-1]
		if entry.file == f && !entry.retired {
			entry.table = id
			if c.tables[0] != entry {
				c.tables[0], c.tables[1] = entry, c.tables[0]
			}
			break
		}
		j = entry.next
	}
	c.mu.Unlock()
	return f, nil
}

// Bucket links are one-based slot numbers. Retired readers may still
// release an old mapping after a new inode is opened at the same path.
// Check the full path on acquire and the exact handle on release.
func (c *queryMappings) bucket(path string) *uint16 {
	return &c.heads[xxhash.Sum64String(path)%maxMappingSlots]
}

func (c *queryMappings) find(head uint16, path string) *queryMapping {
	for j := head; j != 0; {
		e := &c.entries[j-1]
		if !e.retired && e.file.File().Name() == path {
			c.tick++
			e.last = c.tick
			e.readers++
			return e
		}
		j = e.next
	}
	return nil
}

func (c *queryMappings) unlink(e *queryMapping) {
	for link := c.bucket(e.file.File().Name()); *link != 0; {
		slot := &c.entries[*link-1]
		if slot == e {
			*link = e.next
			c.size -= len(e.file.Bytes())
			*e = queryMapping{}
			return
		}
		link = &slot.next
	}
	panic("missing Geo mapping slot")
}

func (c *queryMappings) open(path string) (*fileutil.MmapFile, error) {
	m, _, err := c.openGeneration(path)
	return m, err
}

// Generation zero marks a private lease. Never wrap around and reuse an
// identity, even if all mappings with that generation have been retired.
func (c *queryMappings) openGeneration(path string) (*fileutil.MmapFile, uint64, error) {
	if c == nil || len(c.entries) == 0 || len(path) > maxMappingPath {
		m, err := fileutil.OpenMmapFile(path)
		return m, 0, err
	}
	head := c.bucket(path)
	c.mu.Lock()
	m := c.find(*head, path)
	c.mu.Unlock()
	if m != nil {
		if c.metrics != nil {
			c.metrics.mappingHits.Inc()
		}
		return m.file, m.generation, nil
	}
	if c.metrics != nil {
		c.metrics.mappingMisses.Inc()
	}
	// Never hold a shared lock during file I/O or unmapping.
	fresh, err := fileutil.OpenMmapFile(path)
	if err != nil || len(fresh.Bytes()) > c.limit {
		return fresh, 0, err
	}
	c.mu.Lock()
	if m = c.find(*head, path); m != nil {
		c.mu.Unlock()
		fresh.Close()
		return m.file, m.generation, nil
	}
	if c.closed {
		c.mu.Unlock()
		return fresh, 0, nil
	}
	// At most one victim per miss. If a large file would require several
	// evictions, use this mapping privately and make room incrementally.
	victim := -1
	fits := len(fresh.Bytes()) <= c.limit-c.size
	for i := range c.entries {
		e := &c.entries[i]
		if e.file == nil {
			if fits {
				victim = i
				break
			}
			continue
		}
		if e.readers == 0 && (victim < 0 || e.last < c.entries[victim].last) {
			victim = i
		}
	}
	var old *fileutil.MmapFile
	var generation uint64
	if victim >= 0 {
		slot := &c.entries[victim]
		old = slot.file
		if old != nil {
			c.unlink(slot)
		}
		if len(fresh.Bytes()) <= c.limit-c.size {
			c.tick++
			if c.generation != ^uint64(0) {
				c.generation++
				generation = c.generation
			}
			*slot = queryMapping{file: fresh, generation: generation, readers: 1, last: c.tick, next: *head}
			*head = uint16(victim + 1)
			c.size += len(fresh.Bytes())
		}
		c.observe()
	}
	c.mu.Unlock()
	if old != nil {
		old.Close()
	}
	return fresh, generation, nil
}

func (c *queryMappings) observe() {
	if c.metrics != nil {
		c.metrics.mappedBytes.Set(float64(c.size))
	}
}

func (c *queryMappings) release(m *fileutil.MmapFile) error {
	if c == nil || len(c.entries) == 0 {
		return m.Close()
	}
	head := c.bucket(m.File().Name())
	c.mu.Lock()
	for j := *head; j != 0; {
		e := &c.entries[j-1]
		j = e.next
		if e.file != m {
			continue
		}
		e.readers--
		if e.readers != 0 || !e.retired {
			c.mu.Unlock()
			return nil
		}
		c.unlink(e)
		c.observe()
		break
	}
	c.mu.Unlock()
	return m.Close()
}

// Called after the last pin on a retired part directory or index file, or with
// an empty directory when closing the store. Preserve any final lease.
func (c *queryMappings) retire(dir string) error {
	var pending []*fileutil.MmapFile
	prefix := dir + string(os.PathSeparator)
	c.mu.Lock()
	if dir == "" {
		c.closed = true
	}
	for i := range c.entries {
		e := &c.entries[i]
		if e.file == nil || dir != "" && e.file.File().Name() != dir && !strings.HasPrefix(e.file.File().Name(), prefix) {
			continue
		}
		if e.readers != 0 {
			e.retired = true
			continue
		}
		pending = append(pending, e.file)
		c.unlink(e)
	}
	c.observe()
	c.mu.Unlock()
	var err error
	for _, m := range pending {
		err = errors.Join(err, m.Close())
	}
	return err
}

// The caller holds a mapping lease. A retired lease may finish reading,
// but must not admit additional blocks for an inaccessible generation.
func (c *queryMappings) current(m *fileutil.MmapFile, generation uint64) bool {
	if c == nil || generation == 0 {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for j := *c.bucket(m.File().Name()); j != 0; {
		e := &c.entries[j-1]
		if e.file == m {
			return !e.retired && e.generation == generation
		}
		j = e.next
	}
	return false
}
