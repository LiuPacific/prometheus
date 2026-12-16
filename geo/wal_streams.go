// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

func walName(id uint64) string                { return fmt.Sprintf("%020d", id) }
func laneName(lane int) string                { return "lane-" + strconv.Itoa(lane) }
func (c *chunkDisk) walPath(id uint64) string { return filepath.Join(c.dir, "wal", walName(id)) }

const segmentHeaderBytes = 44

type segmentHeader struct {
	store, number, first, groups uint64
	writers                      int
}

func (h segmentHeader) bytes() [segmentHeaderBytes]byte {
	var data [segmentHeaderBytes]byte
	copy(data[:], "GS28")
	little.PutUint64(data[4:], h.store)
	little.PutUint64(data[12:], h.number)
	little.PutUint64(data[20:], h.first)
	little.PutUint64(data[28:], h.groups)
	little.PutUint32(data[36:], uint32(h.writers))
	little.PutUint32(data[40:], crc32.Checksum(data[:40], checksums))
	return data
}

func (c *chunkDisk) readSegment(dir string, id uint64) (segmentHeader, error) {
	var data [segmentHeaderBytes + 1]byte
	var empty segmentHeader
	path := filepath.Join(dir, "header")
	st, err := os.Lstat(path)
	if err != nil {
		return empty, err
	}
	if !st.Mode().IsRegular() {
		return empty, errors.New("invalid Geo WAL header type")
	}
	f, err := os.Open(path)
	if err != nil {
		return empty, err
	}
	n, e := io.ReadFull(f, data[:])
	if err = f.Close(); err != nil {
		return empty, err
	}
	h := segmentHeader{store: little.Uint64(data[4:]), number: little.Uint64(data[12:]), first: little.Uint64(data[20:]), groups: little.Uint64(data[28:]), writers: int(little.Uint32(data[36:]))}
	if n != segmentHeaderBytes || !errors.Is(e, io.ErrUnexpectedEOF) || string(data[:4]) != "GS28" || little.Uint32(data[40:]) != crc32.Checksum(data[:40], checksums) ||
		h.store != c.storeID || h.number != id || h.first == 0 || h.first > math.MaxInt64/16 || h.groups == 0 || h.groups > uint64(math.MaxInt/walSlotControlBytes) || h.writers < 1 || h.writers > 2 {
		return empty, fmt.Errorf("invalid Geo WAL segment %d", id)
	}
	return h, nil
}

func (c *chunkDisk) activateSegment(first uint64, o StoreOptions) (_ *walSegment, _ []*os.File, err error) {
	c.sealMu.Lock()
	defer c.sealMu.Unlock()
	if c.publishError != nil {
		return nil, nil, c.publishError
	}
	m := c.catalog
	if !m.WALActive || first <= m.Prefix || first <= m.TailFirst || m.Tail >= math.MaxUint64-1 {
		return nil, nil, errors.New("invalid Geo WAL rotation")
	}
	h := segmentHeader{c.storeID, m.Tail + 1, first, uint64(o.WALInflightGroups), o.WALWriters}
	dir := c.walPath(h.number)
	tmp := filepath.Join(c.dir, "wal", fmt.Sprintf(".prepare-%016x-%s", c.storeID, walName(h.number)))
	if err = os.Mkdir(tmp, 0o750); err != nil {
		return nil, nil, err
	}
	hdr, err := os.OpenFile(filepath.Join(tmp, "header"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o640)
	if err != nil {
		return nil, nil, err
	}
	data := h.bytes()
	_, err = hdr.Write(data[:])
	if err = errors.Join(err, hdr.Sync(), hdr.Close()); err != nil {
		return nil, nil, err
	}
	files := make([]*os.File, h.writers)
	defer func() {
		if err != nil {
			for _, f := range files {
				if f != nil {
					err = errors.Join(err, f.Close())
				}
			}
		}
	}()
	for i := range files {
		if files[i], err = os.OpenFile(filepath.Join(tmp, laneName(i)), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o640); err != nil {
			return nil, nil, err
		}
		if err = files[i].Sync(); err != nil {
			return nil, nil, err
		}
	}
	if err = syncDirectory(tmp); err != nil {
		return nil, nil, err
	}
	if err = os.Rename(tmp, dir); err != nil {
		return nil, nil, err
	}
	if err = syncDirectory(filepath.Dir(dir)); err != nil {
		return nil, nil, err
	}
	if err = c.writeProgress(h.number, segmentProgress{first: first}); err != nil {
		return nil, nil, err
	}
	m.Tail, m.TailFirst = h.number, first
	if err = c.writeCatalog(m); err != nil {
		return nil, nil, err
	}
	c.catalogMu.Lock()
	c.catalog = m
	c.catalogMu.Unlock()
	return &walSegment{first: first, number: h.number}, files, nil
}

// A temporary segment-level counter index is sufficient for scheduling GC.
// It is never authoritative. Every retirement is certified from the actual
// sorted LSN indexes and persisted atomically with the replacement catalog.
type segmentProgress struct{ first, covered uint64 }

func (c *chunkDisk) writeProgress(id uint64, s segmentProgress) error {
	var raw [16]byte
	little.PutUint64(raw[:], s.first)
	little.PutUint64(raw[8:], s.covered)
	_, err := c.progress.WriteAt(raw[:], int64(id-c.progressBase)*16)
	return err
}

func (c *chunkDisk) readProgress(id uint64) (segmentProgress, error) {
	var raw [16]byte
	_, err := c.progress.ReadAt(raw[:], int64(id-c.progressBase)*16)
	return segmentProgress{little.Uint64(raw[:]), little.Uint64(raw[8:])}, err
}

// The publication lock stabilizes the range. A single lookup is reused for
// every LSN in a contiguous segment of the sorted input.
func (c *chunkDisk) addCoverage(each func(func(uint64) error) error) error {
	m := c.catalog
	var cur segmentProgress
	var id, end, last uint64
	err := each(func(n uint64) error {
		if n <= m.Prefix || n <= last || m.Retired == m.Tail {
			return errors.New("invalid Geo WAL coverage order")
		}
		last = n
		if id == 0 || n >= end {
			if id != 0 {
				if err := c.writeProgress(id, cur); err != nil {
					return err
				}
			}
			lo, hi := m.Retired+1, m.Tail+1
			end = math.MaxUint64
			for lo < hi {
				mid := lo + (hi-lo)/2
				p, err := c.readProgress(mid)
				if err != nil {
					return err
				}
				if p.first <= n {
					lo = mid + 1
					cur = p
					id = mid
				} else {
					hi = mid
					end = p.first
				}
			}
			if id == 0 || cur.first > n {
				return errors.New("row outside Geo WAL segment")
			}
		}
		cur.covered++
		return nil
	})
	if err != nil {
		return err
	}
	if id == 0 {
		return errors.New("empty Geo WAL coverage")
	}
	return c.writeProgress(id, cur)
}

func (c *chunkDisk) advanceCoverage(m *chunkCatalog) error {
	start := m.Prefix + 1
	for m.Retired+1 < m.Tail {
		id := m.Retired + 1
		p, err := c.readProgress(id)
		if err != nil {
			return err
		}
		next, err := c.readProgress(id + 1)
		if err != nil {
			return err
		}
		if p.first != m.Prefix+1 || next.first <= p.first || p.covered > next.first-p.first {
			return errors.New("invalid Geo segment coverage")
		}
		if p.covered < next.first-p.first {
			break
		}
		m.Prefix = next.first - 1
		m.Retired = id
	}
	if start <= m.Prefix {
		if err := c.checkCoverage(*m, start, m.Prefix); err != nil {
			return err
		}
		return c.checkDefinitionCoverage(*m, start, m.Prefix)
	}
	return nil
}

func (c *chunkDisk) retireSegments(first, last uint64) error {
	if c.metrics != nil && first <= last {
		started := time.Now()
		defer func() { c.metrics.walSegment.WithLabelValues("retire").Observe(time.Since(started).Seconds()) }()
	}
	for id := first; id <= last; id++ {
		src, dst := c.walPath(id), filepath.Join(c.dir, "retired", storePrefix(c.storeID)+walName(id))
		if c.metrics != nil {
			h, err := c.readSegment(src, id)
			if err != nil {
				return err
			}
			for lane := range h.writers {
				st, err := os.Stat(filepath.Join(src, laneName(lane)))
				if err != nil {
					return err
				}
				c.metrics.walBytes.Sub(float64(st.Size()))
			}
		}
		if err := os.Rename(src, dst); err != nil {
			return err
		}
		if err := errors.Join(syncDirectory(filepath.Dir(src)), syncDirectory(filepath.Dir(dst))); err != nil {
			return err
		}
		if c.afterSealStep != nil {
			c.afterSealStep("wal-retired")
		}
		// The parent rename and durable root already prove retirement. Keep
		// the header until all lanes are removed, with a store-qualified
		// directory name even if interrupted after removing the header.
		for lane := range 2 {
			if err := os.Remove(filepath.Join(dst, laneName(lane))); err != nil {
				if errors.Is(err, os.ErrNotExist) {
					continue
				}
				return err
			}
			if c.afterSealStep != nil {
				c.afterSealStep("wal-removed-" + laneName(lane))
			}
		}
		if err := os.Remove(filepath.Join(dst, "header")); err != nil {
			return err
		}
		if err := os.Remove(dst); err != nil {
			return err
		}
	}
	if c.afterSealStep != nil {
		c.afterSealStep("wal-removed")
	}
	return syncDirectory(filepath.Join(c.dir, "retired"))
}

func (c *chunkDisk) cleanWAL() error {
	for _, kind := range []string{"wal", "retired"} {
		dir := filepath.Join(c.dir, kind)
		if err := eachEntry(dir, func(e os.DirEntry) error {
			if strings.HasPrefix(e.Name(), ".prepare-") {
				return os.RemoveAll(filepath.Join(dir, e.Name()))
			}
			raw := e.Name()
			if kind == "retired" {
				raw = strings.TrimPrefix(raw, storePrefix(c.storeID))
			}
			id, err := strconv.ParseUint(raw, 10, 64)
			if err != nil {
				return err
			}
			if kind == "retired" || id > c.catalog.Tail {
				return os.RemoveAll(filepath.Join(dir, e.Name()))
			}
			if id <= c.catalog.Retired {
				return c.retireSegments(id, id)
			}
			return nil
		}); err != nil {
			return err
		}
		if err := syncDirectory(dir); err != nil {
			return err
		}
	}
	return nil
}
