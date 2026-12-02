// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"time"
)

// finishNativeOpen consumes the previous writer's recovery log regardless of
// the requested mode. Newly prepared parts do not become authoritative until
// the catalog replacement also records the next WAL interval.
func (c *chunkDisk) finishNativeOpen() error {
	if c.last > c.catalog.Prefix {
		started := time.Now()
		defer func() { c.startupCheckpoint = time.Since(started) }()
	}
	previousWAL := !c.nativeFormat || c.catalog.WALActive
	if previousWAL && c.maxPersisted > c.last {
		return errors.New("missing WAL beyond published prefix")
	}
	last := max(c.last, c.maxPersisted, c.catalog.LegacyEnd)
	if last == ^uint64(0) {
		return errors.New("geo publication sequence exhausted")
	}
	// Remove unpublished outputs of earlier failed opens. The old root and its
	// source WAL still have sole ownership while the replacement is prepared.
	if err := c.cleanCatalogOrphans(); err != nil {
		return err
	}
	added, err := c.replayParts()
	if err != nil {
		return err
	}
	prior := append([]*walSegment(nil), c.segments...)
	wantWAL := c.durability != "memory"
	var next *walSegment
	if wantWAL {
		if n := len(prior); n != 0 && prior[n-1].first == last+1 && prior[n-1].count == 0 {
			next = prior[n-1]
		} else {
			if err = c.newSegment(last + 1); err != nil {
				return err
			}
			next = c.segments[len(c.segments)-1]
		}
	}
	m := c.catalog
	m.WALBase, m.Prefix, m.WALActive = last, last, wantWAL
	c.nativeFormat, c.compactWAL = true, true
	if len(added) > 0 {
		m, err = m.withParts(added, nil)
		if err != nil {
			return err
		}
		defer os.Remove(m.path)
		if err = c.install(m, nil); err != nil {
			return err
		}
	} else {
		if err = c.writeCatalog(m); err != nil {
			return err
		}
		c.catalog = m
	}
	if next != nil && next.torn {
		// Reuse only the empty tail segment. Older segments are retired
		// whole, so their original bytes survive every pre-switch failure.
		if err = c.active.Truncate(next.bytes); err != nil {
			return err
		}
		if err = c.active.Sync(); err != nil {
			return err
		}
		next.torn = false
	}
	if !wantWAL && c.active != nil {
		err = c.active.Close()
		c.active = nil
		if err != nil {
			return err
		}
	}
	for _, s := range prior {
		if s == next {
			continue
		}
		if s.locations != nil {
			name := s.locations.Name()
			if err = errors.Join(s.locations.Close(), os.Remove(name)); err != nil {
				return err
			}
			s.locations = nil
		}
		c.staleWAL = append(c.staleWAL, s.path)
	}
	for _, path := range c.staleWAL {
		if err = os.Remove(path); err != nil {
			return err
		}
	}
	if len(c.staleWAL) > 0 {
		if err = syncDirectory(filepath.Join(c.dir, "wal")); err != nil {
			return err
		}
	}
	c.segments = nil
	if next != nil {
		c.segments = []*walSegment{next}
	}
	c.staleWAL = nil
	c.last = last
	return nil
}

func (c *chunkDisk) replayParts() ([]chunkPart, error) {
	reader := walReader{c: c}
	defer reader.cache.close()
	var rows []residentRow
	var parts []chunkPart
	bytesUsed := 0
	currentWindow := int64(-1 << 63)
	flush := func() error {
		if len(rows) == 0 {
			return nil
		}
		out, err := c.buildResidentParts(rows, currentWindow)
		if err != nil {
			return err
		}
		parts = append(parts, out...)
		clear(rows)
		rows = rows[:0]
		bytesUsed = 0
		return nil
	}
	for _, seg := range c.segments {
		for i := uint64(0); i < seg.count; i++ {
			n := seg.first + i
			stamp, err := c.stamp(n)
			if err != nil {
				return nil, err
			}
			if stamp != 0 || n <= c.catalog.LegacyEnd {
				continue
			}
			frame, err := reader.frame(n)
			if err != nil {
				return nil, err
			}
			r, err := c.decodeWALRecord(string(frame[:4]), n, frame[frameHeader:])
			if err != nil {
				return nil, err
			}
			// A later WAL segment may unmap the previous source.
			r = canonicalNativeRecord(r, c.workBytes/2)
			currentWindow = max(currentWindow, geoWindow(r.Time))
			if r.native == nil && len(r.Body) >= c.workBytes {
				// The frame may exceed the entire heap budget of the recovering
				// store. Publish it while its source mapping remains pinned.
				if err = flush(); err != nil {
					return nil, err
				}
				rows = append(rows, residentRow{n, r})
				if err = flush(); err != nil {
					return nil, err
				}
				continue
			}
			if r.native == nil {
				r.Body = bytes.Clone(r.Body)
			}
			rows = append(rows, residentRow{n, r})
			bytesUsed += r.size() + 64
			if bytesUsed >= c.workBytes {
				if err = flush(); err != nil {
					return nil, err
				}
			}
		}
	}
	if err := flush(); err != nil {
		return nil, err
	}
	return parts, nil
}
