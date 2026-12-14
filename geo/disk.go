// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/prometheus/prometheus/tsdb/fileutil"
)

var (
	little    = binary.LittleEndian
	checksums = crc32.MakeTable(crc32.Castagnoli)
)

type walSegment struct {
	first, number uint64
	bytes         int64
}

type disk struct {
	dir                 string
	lock                *os.File
	storeID             uint64
	sealMu              sync.Mutex
	mu                  sync.RWMutex
	last, lastDefinedID uint64
	seriesNames         map[uint64]string
	metrics             *storeMetrics
	afterSealStep       func(string)
	afterDirectorySync  func(string, time.Duration)
}

// Charge each recovered dictionary entry before copying a borrowed
// name into the permanent map. WAL and block preflight share this gate.
func (b *ledger) recoverDefinition(n uint64, name string) error {
	if b == nil || !b.recovering {
		return nil
	}
	need := definitionBytes(name)
	if b.take(metadataStage, need) {
		return nil
	}
	b.mu.Lock()
	have := min(b.room(metadataStage), b.longRoom(metadataStage))
	b.mu.Unlock()
	return fmt.Errorf("%w: Geo recovery metadata at LSN %d needs %d bytes, have %d (short by %d)", ErrSeriesLimit, n, need, have, max(0, need-have))
}

// Lock the directory itself. Opening an unknown, damaged or locked directory
// must not create even a lock file or a scratch directory inside it.
func openGeoDisk(dir string, o StoreOptions, budget *ledger, recoverRecord func(uint64, Record) error) (_ *chunkDisk, err error) {
	if dir == "" {
		return nil, errors.New("empty GeoStore directory")
	}
	dir = filepath.Clean(dir)
	if err = createDirectory(dir); err != nil {
		return nil, err
	}
	lock, err := os.Open(dir)
	if err != nil {
		return nil, err
	}
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return nil, errors.Join(fmt.Errorf("lock GeoStore %s: %w", dir, err), lock.Close())
	}
	d := &disk{dir: dir, lock: lock, seriesNames: make(map[uint64]string)}
	c := &chunkDisk{disk: d, budget: budget, workBytes: o.FlushWorkBytes, openFiles: o.FlushOpenFiles, durability: o.Durability}
	c.parallelPartSync = o.FlushConcurrency > 1
	defer func() {
		if c.replaySource != nil {
			c.replaySource.close()
			c.replaySource = nil
		}
		c.replayRows = nil
		if c.replayExtra > 0 {
			budget.take(recoveryStage, -c.replayExtra)
			c.replayExtra = 0
		}
		if c.recovered != nil {
			err = errors.Join(err, c.recovered.Close())
			c.recovered = nil
			c.stamps = nil
		}
		if err != nil {
			err = errors.Join(err, c.close())
		}
	}()
	names, err := lock.Readdirnames(1)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	if len(names) == 0 {
		var id [8]byte
		if _, err = rand.Read(id[:]); err != nil {
			return nil, err
		}
		d.storeID = little.Uint64(id[:]) | 1
		c.catalog = chunkCatalog{StoreID: d.storeID, Width: geoWindowWidth, dir: dir, page: 4096, WALActive: o.Durability == "wal"}
		if err = c.writeCatalog(c.catalog); err != nil {
			return nil, err
		}
	} else {
		if err = c.loadCatalog(filepath.Join(dir, "manifest")); err != nil {
			return nil, fmt.Errorf("open Geo catalog: %w", err)
		}
	}
	if err = c.validateLayout(); err != nil {
		return nil, err
	}
	visit := func(n uint64, r Record) error {
		if n == 0 || r.SeriesID == 0 || r.SeriesID > n || r.Series == "" {
			return fmt.Errorf("invalid Geo identity at LSN %d", n)
		}
		name, ok := d.seriesNames[r.SeriesID]
		if ok && name != r.Series {
			return fmt.Errorf("inconsistent Geo series identity at LSN %d", n)
		}
		if !ok {
			if err := budget.recoverDefinition(n, r.Series); err != nil {
				return err
			}
			// A disk label is borrowed from mmap only for this visit.
			r.Series = strings.Clone(r.Series)
			d.seriesNames[r.SeriesID] = r.Series
			d.lastDefinedID = max(d.lastDefinedID, r.SeriesID)
		} else {
			r.Series = name
		}
		return recoverRecord(n, r)
	}
	if !budget.acquireWork(o.FlushWorkBytes, true) {
		return nil, errors.New("insufficient Geo recovery workspace")
	}
	defer budget.releaseWork(o.FlushWorkBytes)
	if err = c.validateParts(o, visit); err != nil {
		return nil, fmt.Errorf("validate Geo blocks: %w", err)
	}
	last, err := c.validateWAL(visit)
	if err != nil {
		return nil, fmt.Errorf("validate Geo WAL: %w", err)
	}
	// Only now may recovery publish new files, finish initialization or retire
	// known temporary files. Both passes read the same locked generation.
	for _, name := range []string{"blocks", "catalog", "wal", "retired"} {
		if err = createDirectory(filepath.Join(dir, name)); err != nil {
			return nil, err
		}
	}
	if err = c.finishRecovery(last); err != nil {
		return nil, err
	}
	if err = c.cleanCatalogOrphans(); err != nil {
		return nil, err
	}
	if err = c.cleanWAL(); err != nil {
		return nil, err
	}
	if c.catalog.WALActive {
		if c.progress, err = temporaryIndex(); err != nil {
			return nil, err
		}
		c.progressBase = c.catalog.Tail + 1
	}
	c.mappings.entries = make([]queryMapping, o.mappingSlots)
	c.mappings.limit = min(o.MemoryBytes, 1<<30)
	return c, nil
}

func temporaryIndex() (*os.File, error) {
	f, err := os.CreateTemp("", "geo-index-*")
	if err != nil {
		return nil, err
	}
	if err = os.Remove(f.Name()); err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return f, nil
}

func createDirectory(path string) error {
	if info, err := os.Stat(path); err == nil {
		if !info.IsDir() {
			return fmt.Errorf("%s is not a directory", path)
		}
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	parent := filepath.Dir(path)
	if err := createDirectory(parent); err != nil {
		return err
	}
	if err := os.Mkdir(path, 0o750); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	return syncDirectory(parent)
}

func syncDirectory(path string) error {
	f, err := fileutil.OpenDir(path)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}

func (c *chunkDisk) close() error {
	c.sealMu.Lock()
	defer c.sealMu.Unlock()
	c.catalogMu.Lock()
	for _, b := range c.staged {
		c.retireBatchLocked(b)
	}
	c.staged = nil
	c.catalogMu.Unlock()
	err := c.mappings.retire("")
	if c.progress != nil {
		err = errors.Join(err, c.progress.Close())
		c.progress = nil
	}
	if c.lock != nil {
		err = errors.Join(err, c.lock.Close())
		c.lock = nil
	}
	return err
}

func (d *disk) recordGroup(seg *walSegment, first uint64, rows []Record, size int64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for i, r := range rows {
		if r.SeriesID == first+uint64(i) {
			// A disk label is borrowed from mmap only for this visit.
			r.Series = strings.Clone(r.Series)
			d.seriesNames[r.SeriesID] = r.Series
			d.lastDefinedID = r.SeriesID
		}
	}
	d.last += uint64(len(rows))
	seg.bytes += size
	if m := d.metrics; m != nil {
		m.groupObservations.Observe(float64(len(rows)))
		m.groupBytes.Observe(float64(size))
	}
}

func consumeBytes(p []byte) ([]byte, []byte, error) {
	n, k := binary.Uvarint(p)
	if k <= 0 || n > uint64(len(p)-k) {
		return nil, nil, io.ErrUnexpectedEOF
	}
	return p[k : k+int(n)], p[k+int(n):], nil
}
