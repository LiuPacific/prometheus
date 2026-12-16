// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/prometheus/prometheus/tsdb/fileutil"
)

const (
	pointBody byte = 1
	scanBody  byte = 2
)

type nativePartWriter struct {
	columns     *diskColumnWriter
	dir         string
	bufferLimit int
	metrics     *storeMetrics
	storeID     uint64

	labelBudget       int
	mappedKeys        *mappedChunk
	labels            map[string]uint64
	links             map[uint64]struct{}
	segment           *os.File
	buffer            *bufio.Writer
	segmentID, offset uint64
	scratch           []byte
	row               []byte
}

type nativePartRow struct {
	column diskColumnRef
	id     uint64
	time   int64
	series []byte

	kind    byte
	payload []byte
}

func rowChecksum(n uint64, b []byte) uint32 {
	return crc32.Update(uint32(n)^uint32(n>>32), checksums, b)
}

func (v *mappedChunk) nativeRow(i int, verify bool) (nativePartRow, error) {
	var r nativePartRow
	raw, err := v.rawRow(i)
	if err != nil || len(raw) < 11 {
		return r, errNativePart
	}
	data := raw[:len(raw)-4]
	if verify && rowChecksum(v.n(i), data) != little.Uint32(raw[len(data):]) {
		return r, errNativePart
	}
	b := partCursor(data)
	if r.id, err = b.num(); err != nil || r.id == 0 || r.id > v.n(i) {
		return r, errNativePart
	}
	if len(b) < 4 {
		return r, errNativePart
	}
	if r.time, err = v.timestamp(little.Uint32(b)); err != nil {
		return r, err
	}
	b = b[4:]
	pos, err := b.num()
	if err != nil || len(b) == 0 {
		return r, errNativePart
	}
	if r.series, err = v.dictionaryEntry(pos); err != nil {
		return r, err
	}
	r.kind = b[0]
	r.payload = b[1:]
	if r.kind < pointBody || r.kind > multiLineBody || r.column.parse(r.payload, v.n(i)) != nil {
		return r, errNativePart
	}
	return r, nil
}

func (v *mappedChunk) checkNative(visit func(uint64, Record, uint64) error) (err error) {
	var at uint64
	defer func() {
		if err != nil {
			err = fmt.Errorf("part %s LSN %d: %w", v.p.Name, at, err)
		}
	}()
	var minID, maxID uint64
	var lo, hi uint32
	var prev chunkKey
	var validation columnValidation
	var checked diskPageRef
	for i := 0; i < int(v.p.Count); i++ {
		n := v.n(i)
		at = n
		if i == 0 && n != v.p.Min || i > 0 && n <= v.n(i-1) || i+1 == int(v.p.Count) && n != v.p.Max {
			return errNativePart
		}
		r, err := v.nativeRow(i, true)
		if err != nil {
			return err
		}
		ms := windowOffset(r.time)
		if i == 0 || ms < lo {
			lo = ms
		}
		hi = max(hi, ms)
		if i == 0 || r.id < minID {
			minID = r.id
		}
		maxID = max(maxID, r.id)
		if geoWindow(r.time) != v.p.Window {
			return errNativePart
		}
		page, err := v.columnPage(r.column.diskPageRef, true)
		if err != nil {
			return err
		}
		if visit != nil {
			if pagedColumnScan(page) {
				err = walkColumnScan(page, r, nil, true, nil)
			} else {
				ref := r.column
				if ref.diskPageRef != checked {
					if err = validation.validate(page); err != nil {
						return err
					}
					checked = ref.diskPageRef
				}
				key := &validation.rows[ref.index]
				if int(ref.count) != validation.n || key.id != r.id || key.at != r.time || r.kind > scanBody || key.scan != (r.kind == scanBody) {
					return errNativePart
				}
			}
			if err != nil {
				return err
			}
			rec := Record{SeriesID: r.id, Time: r.time, Series: borrowedHistoryText(r.series)}
			if err = visit(n, rec, little.Uint64(v.lsn[i*16+8:])); err != nil {
				return err
			}
		}
		k, err := v.key(i)
		if err != nil {
			return err
		}
		if i > 0 && prev.compare(k) >= 0 {
			return errNativePart
		}
		prev = k
		j := v.find(k.lsn)
		if j < 0 {
			return errNativePart
		}
		rr, err := v.nativeRow(j, false)
		if err != nil || rr.time != k.time || !bytes.Equal(rr.series, k.series) {
			return errNativePart
		}
	}
	if minID != v.p.MinID || maxID != v.p.MaxID || lo != v.p.FirstMS || hi != v.p.LastMS {
		return errNativePart
	}
	return nil
}

func (w *chunkWriter) startNative(c *chunkDisk, labelBudget int) {
	w.native = &nativePartWriter{dir: w.dir, storeID: c.storeID, metrics: c.metrics, bufferLimit: c.workBytes / 16, labelBudget: labelBudget, labels: make(map[string]uint64), links: make(map[uint64]struct{})}
	{
		limit := max(1, min(maxDiskPageRows, w.native.bufferLimit/512))
		w.native.columns = &diskColumnWriter{rows: make([]Record, 0, limit), locations: make([]diskRowLocation, 0, limit)}
	}
}

func (w *chunkWriter) writeNativeRow(n, id uint64, t int64, series string, kind byte, payload []byte) error {
	off, err := w.seriesOffset(series)
	if err != nil {
		return err
	}
	return w.writeRowAt(n, id, t, off, kind, payload)
}

func (w *chunkWriter) seriesOffset(series string) (uint64, error) {
	if off, ok := w.native.labels[series]; ok {
		return off, nil
	}
	return w.lookupSeriesOffset(series)
}

func (w *chunkWriter) writeRowAt(n, id uint64, t int64, off uint64, kind byte, payload []byte) error {
	// The part header identifies the format. A single shared dictionary
	// supplies lengths and the column payload already contains the CRS.
	b := binary.AppendUvarint(w.native.row[:0], id)
	b = little.AppendUint32(b, windowOffset(t))
	b = binary.AppendUvarint(b, off)
	b = append(b, kind)
	b = append(b, payload...)
	b = little.AppendUint32(b, rowChecksum(n, b))
	if err := w.beginFrame(n, id, t, len(b)); err != nil {
		return err
	}
	_, err := w.out[0].Write(b)
	w.native.row = b[:0]
	return err
}

func (w *chunkWriter) appendResident(n uint64, r Record, offset uint64) error {
	if r.native == nil {
		return errNativePart
	}
	return w.addColumnRow(n, r, offset)
}

// Direct and replay writes use the same packed index and column segments.
func (c *chunkDisk) flushResident(rows []residentRow, current int64) error {
	if len(rows) == 0 {
		return nil
	}
	inputs := []*memoryPart{buildMemoryPart(rows, time.Time{})}
	chunks, err := c.buildFlush(inputs, current)
	if err != nil {
		return err
	}
	for _, out := range chunks {
		defer out.close()
	}
	group := []*flushBatch{{chunks: chunks, rows: len(rows)}}
	if err = c.syncFlushGroup(group); err != nil {
		return err
	}
	return c.publishFlushGroup(group)
}

func (c *chunkDisk) canBuildParts() error {
	c.catalogMu.Lock()
	defer c.catalogMu.Unlock()
	return c.publishError
}

// Every publication rebases on the latest catalog. In particular, WAL coverage
// cannot be captured before construction: other workers may publish first.
func (c *chunkDisk) publishBuiltParts(parts []chunkPart, eachLSN func(func(uint64) error) error) error {
	waited := time.Now()
	c.sealMu.Lock()
	defer c.sealMu.Unlock()
	c.metrics.observeStorageStage("publish", "wait", waited)
	if c.publishError != nil {
		return c.publishError
	}
	if c.catalog.WALActive && c.progress != nil {
		if err := c.addCoverage(eachLSN); err != nil {
			return err
		}
	} else if len(parts) > 1 {
		if err := eachLSN(func(uint64) error { return nil }); err != nil {
			return err
		}
	}
	if err := c.publish(parts, nil); err != nil {
		return err
	}
	c.metrics.observePartPublication("flush", len(parts))
	return nil
}

func (c *chunkDisk) buildCompactedPart(w *chunkWriter, vs []*mappedChunk, window int64) (chunkPart, error) {
	started := time.Now()
	w.startNative(c, c.workBytes/4)
	if err := mergeChunkRows(vs, true, func(r mergeRow) error { return w.key(r.k) }); err != nil {
		return chunkPart{}, err
	}
	if err := errors.Join(w.out[2].Flush(), w.out[3].Flush()); err != nil {
		return chunkPart{}, err
	}
	dict := w.packed[packedSeries]
	w.packed[packedData].start = dict.start + dict.size
	err := mergeChunkRows(vs, false, func(m mergeRow) error {
		row, err := m.v.nativeRow(m.i, true)
		if err != nil {
			return err
		}
		return w.linkColumnRow(m.v, m.v.n(m.i), row)
	})
	if err != nil {
		return chunkPart{}, err
	}
	if w.native.mappedKeys != nil {
		w.native.mappedKeys.close()
		w.native.mappedKeys = nil
	}
	for _, buf := range w.out {
		if err = buf.Flush(); err != nil {
			return chunkPart{}, err
		}
	}
	if err = w.packed.finish(w.count, c.storeID); err != nil {
		return chunkPart{}, err
	}
	c.metrics.observeStorageStage("compact", "encode", started)
	part := chunkPart{StoreID: c.storeID, Name: strings.TrimPrefix(filepath.Base(w.dir), storePrefix(c.storeID)), Kind: "base", Window: window, Min: w.min, Max: w.max, Count: w.count, MinID: w.minID, MaxID: w.maxID, FirstMS: w.firstMS, LastMS: w.lastMS}
	v, err := mapChunk(w.dir, part)
	if err != nil {
		return chunkPart{}, err
	}
	defer v.close()
	if err = v.check(nil); err != nil {
		return chunkPart{}, err
	}
	staged := stagedChunk{part: part, files: [2]*os.File{w.files[0], nil}}
	if err = staged.sync(c); err != nil {
		return chunkPart{}, err
	}
	if err = c.syncPartDirectory("compact", filepath.Join(c.dir, "blocks")); err != nil {
		return chunkPart{}, err
	}
	w.files[0] = nil
	w.dir = ""
	return part, nil
}

func (w *chunkWriter) lookupSeriesOffset(series string) (uint64, error) {
	if w.native.mappedKeys == nil {
		if err := errors.Join(w.out[2].Flush(), w.out[3].Flush()); err != nil {
			return 0, err
		}
		v := &mappedChunk{p: chunkPart{Window: geoWindow(w.previous.time)}}
		w.native.mappedKeys = v
		var err error
		if v.files[0], err = fileutil.OpenMmapFile(w.files[0].Name()); err != nil {
			return 0, err
		}
		data := v.files[0].Bytes()
		keys, dict := w.packed[packedKeys], w.packed[packedSeries]
		if keys.start+keys.size > uint64(len(data)) || dict.start+dict.size > uint64(len(data)) {
			return 0, errNativePart
		}
		v.keys = data[keys.start : keys.start+keys.size]
		v.dict = data[dict.start : dict.start+dict.size]
	}
	v := w.native.mappedKeys
	lo, hi := 0, int(w.keyCount)
	for lo < hi {
		mid := lo + (hi-lo)/2
		row, err := v.key(mid)
		if err != nil {
			return 0, err
		}
		switch bytes.Compare(row.series, []byte(series)) {
		case 0:
			return little.Uint64(v.keys[mid*keyRowSize:]), nil
		case -1:
			lo = mid + 1
		default:
			hi = mid
		}
	}
	return 0, errNativePart
}
