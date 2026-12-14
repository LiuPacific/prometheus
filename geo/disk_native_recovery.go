// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

func (m chunkCatalog) ownsIndex(name string) bool {
	prefix := storePrefix(m.StoreID)
	if generatedName(name, ".build-"+prefix) {
		return true
	}
	suffix, ok := strings.CutPrefix(name, prefix)
	id := strings.TrimSuffix(strings.TrimSuffix(suffix, ".gc"), ".idx")
	return ok && validID(id) && (suffix == id+".idx" || suffix == id+".idx.gc")
}

func (c *chunkDisk) validateLayout() error {
	if err := eachEntry(c.dir, func(e os.DirEntry) error {
		name := e.Name()
		if e.IsDir() && (name == "catalog" || name == "wal" || name == "retired" || name == "blocks") {
			return nil
		}
		if e.Type().IsRegular() && (name == "manifest" || generatedName(name, ".manifest-"+storePrefix(c.storeID))) {
			return nil
		}
		return fmt.Errorf("unknown GeoStore entry %q", name)
	}); err != nil {
		return err
	}
	for _, kind := range []string{"wal", "retired", "catalog", "blocks"} {
		path := filepath.Join(c.dir, kind)
		if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
			if kind == "wal" && c.catalog.Retired < c.catalog.Tail || (kind == "blocks" || kind == "catalog") && c.catalog.Count != 0 {
				return fmt.Errorf("missing Geo %s", kind)
			}
			continue
		}
		if err := eachEntry(path, func(e os.DirEntry) error {
			name := e.Name()
			switch kind {
			case "catalog":
				if e.Type().IsRegular() && c.catalog.ownsIndex(name) {
					return nil
				}
			case "blocks":
				if !e.IsDir() || !generatedName(name, storePrefix(c.storeID)+"chunk-") {
					return fmt.Errorf("invalid Geo block %q", name)
				}
				return eachEntry(filepath.Join(path, name), func(child os.DirEntry) error {
					f := child.Name()
					number, e := strconv.ParseUint(strings.TrimPrefix(f, "columns-"), 10, 64)
					if !child.Type().IsRegular() || f != packedName && (e != nil || f != columnFile(number)) {
						return fmt.Errorf("unexpected Geo block file %q", f)
					}
					return nil
				})
			default:
				return c.validateSegmentEntry(path, kind, e)
			}
			return fmt.Errorf("invalid Geo %s entry %q", kind, name)
		}); err != nil {
			return err
		}
	}
	return nil
}

func validID(name string) bool {
	v, err := strconv.ParseUint(name, 10, 64)
	return err == nil && name == walName(v)
}

func (c *chunkDisk) validateSegmentEntry(parent, kind string, e os.DirEntry) error {
	name := e.Name()
	prep := fmt.Sprintf(".prepare-%016x-%s", c.storeID, walName(c.catalog.Tail+1))
	raw := name
	if kind == "retired" {
		var ok bool
		if raw, ok = strings.CutPrefix(name, storePrefix(c.storeID)); !ok {
			return errors.New("foreign Geo retirement directory")
		}
	}
	if !e.IsDir() || !validID(raw) && (kind != "wal" || name != prep) {
		return fmt.Errorf("unknown Geo %s entry %q", kind, name)
	}
	id, _ := strconv.ParseUint(raw, 10, 64)
	dir := filepath.Join(parent, name)
	pending := name == prep || id > c.catalog.Tail
	if name != prep && (id == 0 || id > c.catalog.Tail+1 || kind == "retired" && id > c.catalog.Retired) {
		return fmt.Errorf("unregistered Geo segment %q", name)
	}
	var header segmentHeader
	if name != prep {
		var err error
		header, err = c.readSegment(dir, id)
		if err != nil && (kind != "retired" || !errors.Is(err, os.ErrNotExist)) {
			return err
		}
	}
	return eachEntry(dir, func(f os.DirEntry) error {
		if !f.Type().IsRegular() {
			return errors.New("invalid Geo WAL file type")
		}
		if f.Name() == "header" {
			return nil
		}
		for lane := range 2 {
			if f.Name() != laneName(lane) {
				continue
			}
			if kind == "retired" && header.writers == 0 || header.writers != 0 && lane >= header.writers {
				return errors.New("extra Geo WAL lane")
			}
			if pending {
				st, err := f.Info()
				if err != nil {
					return err
				}
				if st.Size() != 0 {
					return errors.New("unregistered Geo WAL segment contains data")
				}
			}
			return nil
		}
		return fmt.Errorf("unexpected WAL file %q", f.Name())
	})
}

// The first walk is read-only. After it has verified all definitions and all
// duplicate coverage, the second walk only persists the uncovered rows. Each
// publication is restartable and the old root still names every needed lane.
func (c *chunkDisk) finishRecovery(last uint64) error {
	if last >= math.MaxInt64/16 {
		return errors.New("exhausted Geo LSN space")
	}
	start := time.Now()
	if c.catalog.WALActive && last > c.catalog.Prefix {
		c.replaying = true
		_, err := c.walkWAL(func(n uint64, r Record) error {
			existing, err := c.stamp(n)
			if err != nil || existing != 0 {
				return err
			}
			cost := r.size() + 512
			if len(c.replayRows) > 0 && (c.replayBytes+cost > c.workBytes/4 || geoWindow(r.Time) != geoWindow(c.replayRows[0].record.Time)) {
				if err = c.flushReplay(); err != nil {
					return err
				}
			}
			c.replayRows = append(c.replayRows, residentRow{lsn: n, record: r})
			c.replayBytes += cost
			if c.replayBytes >= c.workBytes/4 {
				return c.flushReplay()
			}
			return nil
		})
		if err != nil {
			return err
		}
		c.replaying = false
		c.startupCheckpoint = time.Since(start)
	}
	m := c.catalog
	if !m.WALActive {
		m.WALBase = last
	}
	m.WALActive = c.durability == "wal"
	m.Prefix = last
	m.Retired = m.Tail
	m.TailFirst = 0
	if m != c.catalog {
		if err := c.writeCatalog(m); err != nil {
			return err
		}
		c.catalog = m
	}
	c.last = last
	return nil
}

func (c *chunkDisk) flushReplay() error {
	rows := c.replayRows
	if len(rows) == 0 {
		return nil
	}
	err := c.flushResident(rows, geoWindow(rows[0].record.Time))
	clear(rows)
	c.replayRows = rows[:0]
	c.replayBytes = 0
	return err
}
