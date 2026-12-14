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
	file    *fileutil.MmapFile
	last    uint64
	readers int
	retired bool
	next    uint16
}

type queryMappings struct {
	mu          sync.Mutex
	entries     []queryMapping
	heads       [maxMappingSlots]uint16
	tick        uint64
	limit, size int
	closed      bool
	metrics     *storeMetrics
}

// Bucket links are one-based slot numbers. Retired readers may still
// release an old mapping after a new inode is opened at the same path.
// Check the full path on acquire and the exact handle on release.
func (c *queryMappings) bucket(path string) *uint16 {
	return &c.heads[xxhash.Sum64String(path)%maxMappingSlots]
}

func (c *queryMappings) find(head uint16, path string) *fileutil.MmapFile {
	for j := head; j != 0; {
		e := &c.entries[j-1]
		if !e.retired && e.file.File().Name() == path {
			c.tick++
			e.last = c.tick
			e.readers++
			return e.file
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
	if c == nil || len(c.entries) == 0 || len(path) > maxMappingPath {
		return fileutil.OpenMmapFile(path)
	}
	head := c.bucket(path)
	c.mu.Lock()
	m := c.find(*head, path)
	c.mu.Unlock()
	if m != nil {
		if c.metrics != nil {
			c.metrics.mappingHits.Inc()
		}
		return m, nil
	}
	if c.metrics != nil {
		c.metrics.mappingMisses.Inc()
	}
	// Never hold a shared lock during file I/O or unmapping.
	fresh, err := fileutil.OpenMmapFile(path)
	if err != nil || len(fresh.Bytes()) > c.limit {
		return fresh, err
	}
	c.mu.Lock()
	if m = c.find(*head, path); m != nil {
		c.mu.Unlock()
		fresh.Close()
		return m, nil
	}
	if c.closed {
		c.mu.Unlock()
		return fresh, nil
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
	if victim >= 0 {
		slot := &c.entries[victim]
		old = slot.file
		if old != nil {
			c.unlink(slot)
		}
		if len(fresh.Bytes()) <= c.limit-c.size {
			c.tick++
			*slot = queryMapping{file: fresh, readers: 1, last: c.tick, next: *head}
			*head = uint16(victim + 1)
			c.size += len(fresh.Bytes())
		}
		c.observe()
	}
	c.mu.Unlock()
	if old != nil {
		old.Close()
	}
	return fresh, nil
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
