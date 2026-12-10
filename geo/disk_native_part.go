// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bufio"
	"bytes"
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"syscall"
	"time"

	"github.com/prometheus/prometheus/tsdb/fileutil"
)

const nativeRowMagic = "GNP1"
const (
	opaqueBody byte = iota // Exact representation of a legacy or direct Store.Write record.
	pointBody
	scanBody
)

type nativePartWriter struct {
	dir               string
	bufferLimit       int
	metrics           *storeMetrics
	compressed        []byte
	points            pointColumnWriter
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
	id      uint64
	time    int64
	series  []byte
	crs     []byte
	kind    byte
	payload []byte
}

func scanFile(id uint64) string { return "scans-" + strconv.FormatUint(id, 10) }

func rowChecksum(n uint64, b []byte) uint32 {
	return crc32.Update(uint32(n)^uint32(n>>32), checksums, b)
}

func (v *mappedChunk) nativeRow(i int, verify bool) (nativePartRow, error) {
	var r nativePartRow
	raw, err := v.rawRow(i)
	if err != nil || len(raw) < 9 || string(raw[:4]) != nativeRowMagic {
		return r, errNativePart
	}
	data := raw[:len(raw)-4]
	if verify && rowChecksum(v.n(i), data) != little.Uint32(raw[len(data):]) {
		return r, errNativePart
	}
	b := partCursor(data[4:])
	if r.id, err = b.num(); err != nil || r.id == 0 || r.id > v.n(i) {
		return r, errNativePart
	}
	t, k := binary.Varint(b)
	if k <= 0 {
		return r, errNativePart
	}
	r.time = t
	b = b[k:]
	pos, err := b.num()
	if err != nil {
		return r, err
	}
	size, err := b.num()
	dict := v.dict.Bytes()
	if err != nil || pos > uint64(len(dict)) || size > uint64(len(dict))-pos {
		return r, errNativePart
	}
	r.series = dict[pos : pos+size]
	if r.crs, b, err = consumeBytes(b); err != nil || len(b) == 0 {
		return r, errNativePart
	}
	r.kind = b[0]
	r.payload = b[1:]
	if r.kind > scanBody || r.kind == scanBody && len(r.payload) != 28 {
		return r, errNativePart
	}
	return r, nil
}

// A scan reference owns a hard link in its index part. Renaming that
// directory publishes both together. Retiring an older catalog unlinks only
// its own handles, including when readers still hold an older generation.
func (v *mappedChunk) geometryBytes(r nativePartRow) ([]byte, error) {
	if r.kind != scanBody {
		return r.payload, nil
	}
	ref := r.payload
	id := little.Uint64(ref)
	pos := little.Uint64(ref[8:])
	size := little.Uint64(ref[16:])
	if id == 0 {
		return nil, errNativePart
	}
	if v.segment == nil || v.segmentID != id {
		if v.segment != nil {
			v.segment.Close()
			v.segment = nil
		}
		m, err := fileutil.OpenMmapFile(filepath.Join(v.dir, scanFile(id)))
		if err != nil {
			return nil, err
		}
		v.segment, v.segmentID = m, id
	}
	data := v.segment.Bytes()
	if pos > uint64(len(data)) || size > uint64(len(data))-pos {
		return nil, errNativePart
	}
	b := data[pos : pos+size]
	if crc32.Checksum(b, checksums) != little.Uint32(ref[24:]) {
		return nil, errNativePart
	}
	return b, nil
}

func (v *mappedChunk) materialize(r nativePartRow) (Record, error) {
	b, err := v.geometryBytes(r)
	if err != nil {
		return Record{}, err
	}
	out := Record{SeriesID: r.id, Time: r.time, Series: string(r.series), CRS: string(r.crs)}
	if r.kind == opaqueBody {
		out.Body = b
		return out, nil
	}
	out.native, err = v.decodePartGeometry(r, b, nil)
	if err == nil {
		out.Body, err = recordBody(out)
	}
	out.native = nil
	return out, err
}

// Legacy callers consume a self-describing frame. Compaction and hot
// queries use the native representation directly.
func (v *mappedChunk) frame(i int) ([]byte, error) {
	raw, err := v.rawRow(i)
	if err != nil || !bytes.HasPrefix(raw, []byte(nativeRowMagic)) {
		return raw, err
	}
	row, err := v.nativeRow(i, true)
	if err != nil {
		return nil, err
	}
	r, err := v.materialize(row)
	if err != nil {
		return nil, err
	}
	f := appendPackedRecord(make([]byte, frameHeader, frameHeader+walRecordSize(r, true)), r)
	putFrameHeader(f[:frameHeader], "GWL2", v.n(i), len(f)-frameHeader, crc32.Checksum(f[frameHeader:], checksums))
	return f, nil
}

func (v *mappedChunk) checkNative(visit func(uint64, Record, uint64) error, scratch *historyScratch) error {
	var minID, maxID uint64
	var prev chunkKey
	for i := 0; i < int(v.p.Count); i++ {
		n := v.n(i)
		if i == 0 && n != v.p.Min || i > 0 && n <= v.n(i-1) || i+1 == int(v.p.Count) && n != v.p.Max {
			return errNativePart
		}
		r, err := v.nativeRow(i, true)
		if err != nil {
			return err
		}
		if i == 0 || r.id < minID {
			minID = r.id
		}
		maxID = max(maxID, r.id)
		if geoWindow(r.time) != v.p.Window {
			return errNativePart
		}
		switch {
		case visit != nil:
			rec, err := v.recoveryRecord(r, scratch)
			if err != nil {
				return err
			}
			if err = visit(n, rec, little.Uint64(v.lsn.Bytes()[i*16+8:])); err != nil {
				return err
			}
		case r.kind == pointBody:
			if _, _, _, err = v.pointCoordinates(r.payload); err != nil {
				return err
			}
		case r.kind == scanBody:
			if _, err = v.geometryBytes(r); err != nil {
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
	if minID != v.p.MinID || maxID != v.p.MaxID {
		return errNativePart
	}
	return nil
}

func (w *chunkWriter) startNative(c *chunkDisk, labelBudget int) {
	w.native = &nativePartWriter{dir: w.dir, metrics: c.metrics, bufferLimit: c.workBytes / 16, labelBudget: labelBudget, labels: make(map[string]uint64), links: make(map[uint64]struct{})}
}

func (w *chunkWriter) writeNativeRow(n, id uint64, t int64, series, crs string, kind byte, payload []byte) error {
	off, err := w.seriesOffset(series)
	if err != nil {
		return err
	}
	return w.writeRowAt(n, id, t, off, len(series), crs, kind, payload)
}

func (w *chunkWriter) seriesOffset(series string) (uint64, error) {
	if off, ok := w.native.labels[series]; ok {
		return off, nil
	}
	return w.lookupSeriesOffset(series)
}

func (w *chunkWriter) writeRowAt(n, id uint64, t int64, off uint64, labelLen int, crs string, kind byte, payload []byte) error {
	if len(payload)+len(crs)+64 > w.native.bufferLimit {
		return w.streamRow(n, id, t, off, labelLen, crs, kind, len(payload), func(out *partStream) { out.bytes(payload) })
	}
	b := append(w.native.row[:0], nativeRowMagic...)
	b = binary.AppendUvarint(b, id)
	b = binary.AppendVarint(b, t)
	b = binary.AppendUvarint(b, off)
	b = binary.AppendUvarint(b, uint64(labelLen))
	b = appendDiskString(b, crs)
	b = append(b, kind)
	b = append(b, payload...)
	b = little.AppendUint32(b, rowChecksum(n, b))
	if err := w.beginFrame(n, id, len(b)); err != nil {
		return err
	}
	_, err := w.out[0].Write(b)
	w.native.row = b[:0]
	return err
}

func (w *chunkWriter) appendResident(n uint64, r Record, offset uint64) error {
	kind := opaqueBody
	payload := r.Body
	if r.native != nil {
		kind = pointBody
		s := w.native
		if !r.native.scan {
			slot, err := s.points.add(w.dir, r.native.point.x, r.native.point.y)
			if err != nil {
				return err
			}
			if r.wireBodySize()+len(r.CRS)+64 > s.bufferLimit {
				size := unsignedSize(slot) + diskAttrsSize(r.native.attrs) + diskAttrsSize(r.native.point.attrs)
				return w.streamRow(n, r.SeriesID, r.Time, offset, len(r.Series), r.CRS, pointBody, size, func(out *partStream) {
					out.number(slot)
					out.attrs(r.native.attrs)
					out.attrs(r.native.point.attrs)
				})
			}
			s.scratch = binary.AppendUvarint(s.scratch[:0], slot)
			s.scratch = appendDiskAttrs(s.scratch, r.native.attrs)
			s.scratch = appendDiskAttrs(s.scratch, r.native.point.attrs)
			payload = s.scratch
		} else {
			kind = scanBody
			if s.segment == nil {
				s.segmentID = n
				var err error
				s.segment, err = os.OpenFile(filepath.Join(w.dir, scanFile(n)), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o640)
				if err != nil {
					return err
				}
				s.buffer = bufio.NewWriter(s.segment)
			}
			ref := little.AppendUint64(nil, s.segmentID)
			ref = little.AppendUint64(ref, s.offset)
			size, sum, err := s.writeScan(r.native)
			if err != nil {
				return err
			}
			ref = little.AppendUint64(ref, size)
			ref = little.AppendUint32(ref, sum)
			payload = ref
		}
	}
	return w.writeRowAt(n, r.SeriesID, r.Time, offset, len(r.Series), r.CRS, kind, payload)
}

func (c *chunkDisk) writeResidentPart(rows []residentRow, window, current int64) (chunkPart, error) {
	w, err := c.newWriter()
	if err != nil {
		return chunkPart{}, err
	}
	defer w.abort()
	w.startNative(c, 0)
	// Sort small row references once per index. The label offset is captured
	// while writing the time index, so the LSN-ordered pass needs no dictionary lookup.
	type reference struct {
		index  int
		offset uint64
	}
	refs := make([]reference, len(rows))
	for i := range refs {
		refs[i].index = i
	}
	sorted := time.Now()
	slices.SortFunc(refs, func(a, b reference) int {
		l, r := &rows[a.index].record, &rows[b.index].record
		if c := cmp.Compare(l.Series, r.Series); c != 0 {
			return c
		}
		return cmp.Compare(l.Time, r.Time)
	})
	c.metrics.observeStorageStage("flush", "sort", sorted)
	encoded := time.Now()
	var lastSeries string
	var label []byte
	for i, ref := range refs {
		row := &rows[ref.index]
		if i == 0 || row.record.Series != lastSeries {
			lastSeries = row.record.Series
			label = []byte(lastSeries)
		}
		if err = w.key(chunkKey{label, row.record.Time, row.lsn}); err != nil {
			return chunkPart{}, err
		}
		refs[i].offset = w.dictPos
	}
	c.metrics.observeStorageStage("flush", "encode", encoded)
	sorted = time.Now()
	slices.SortFunc(refs, func(a, b reference) int { return cmp.Compare(rows[a.index].lsn, rows[b.index].lsn) })
	c.metrics.observeStorageStage("flush", "sort", sorted)
	encoded = time.Now()
	for _, ref := range refs {
		r := &rows[ref.index]
		if err = w.appendResident(r.lsn, r.record, ref.offset); err != nil {
			return chunkPart{}, err
		}
	}
	c.metrics.observeStorageStage("flush", "encode", encoded)
	kind := "small"
	if window < current {
		kind = "delta"
	}
	return c.finishPart(w, window, kind, func(*mappedChunk) error { return nil })
}

func (c *chunkDisk) buildResidentParts(rows []residentRow, current int64) ([]chunkPart, error) {
	sorted := time.Now()
	slices.SortFunc(rows, func(a, b residentRow) int { return cmp.Compare(geoWindow(a.record.Time), geoWindow(b.record.Time)) })
	c.metrics.observeStorageStage("flush", "sort", sorted)
	var parts []chunkPart
	for len(rows) > 0 {
		win := geoWindow(rows[0].record.Time)
		end := sort.Search(len(rows), func(i int) bool { return geoWindow(rows[i].record.Time) > win })
		p, err := retryPartBuild(func() (chunkPart, error) {
			return c.writeResidentPart(rows[:end], win, current)
		})
		if err != nil {
			return nil, err
		}
		parts = append(parts, p)
		rows = rows[end:]
	}
	return parts, nil
}

// Only construction runs here. No root has been installed, so a transient
// write failure can be retried against exactly the same immutable rows.
func retryPartBuild(build func() (chunkPart, error)) (chunkPart, error) {
	for attempt := 0; ; attempt++ {
		p, err := build()
		retry := errors.Is(err, syscall.EAGAIN) || errors.Is(err, syscall.EINTR) || errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.ETIMEDOUT)
		if !retry || attempt == 2 {
			return p, err
		}
		time.Sleep(time.Duration(attempt+1) * 25 * time.Millisecond)
	}
}

func (c *chunkDisk) flushResident(rows []residentRow, current int64) error {
	if len(rows) == 0 {
		return nil
	}
	if err := c.canBuildParts(); err != nil {
		return err
	}
	parts, err := c.buildResidentParts(rows, current)
	if err != nil {
		return err
	}
	return c.publishBuiltParts(parts, func(visit func(uint64) error) error {
		for _, row := range rows {
			if err := visit(row.lsn); err != nil {
				return err
			}
		}
		return nil
	})
}

// Part construction owns only new files. The caller must keep its immutable
// inputs and work reservation alive until the publication has completed.
func (c *chunkDisk) canBuildParts() error {
	c.sealMu.Lock()
	defer c.sealMu.Unlock()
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
	counts := make(map[uint64]uint64)
	c.mu.RLock()
	if c.catalog.WALActive {
		err := eachLSN(func(n uint64) error {
			i := sort.Search(len(c.segments), func(i int) bool { return c.segments[i].first > n }) - 1
			if i < 0 || n-c.segments[i].first >= c.segments[i].count {
				return errors.New("resident row outside WAL coverage")
			}
			counts[c.segments[i].first]++
			return nil
		})
		if err != nil {
			c.mu.RUnlock()
			return err
		}
	}
	c.mu.RUnlock()
	if err := c.publish(parts, nil, counts); err != nil {
		return err
	}
	c.metrics.observePartPublication("flush", len(parts))
	return nil
}

// Older stores could also accept opaque bytes through Store.Write. Convert
// only rows which will retain their exact historical retransmission identity.
func canonicalNativeRecord(r Record, budget int) Record {
	remaining := budget
	_, parsed, err := parseNativeBudget(r.Body, math.MaxInt, nil, func(n int) error {
		if n > remaining {
			return ErrTooLarge
		}
		remaining -= n
		return nil
	})
	if err != nil {
		return r
	}
	candidate := r
	candidate.Body, candidate.native = nil, parsed
	if recordMatchesWire(candidate, r.Body) {
		return candidate
	}
	return r
}

func (c *chunkDisk) compactNative(w *chunkWriter, vs []*mappedChunk, window int64) (chunkPart, error) {
	encoded := time.Now()
	w.startNative(c, c.workBytes/4)
	if err := mergeChunkRows(vs, true, func(r mergeRow) error { return w.key(r.k) }); err != nil {
		return chunkPart{}, err
	}
	copyLegacy := func(n uint64, r Record) error {
		offset, err := w.seriesOffset(r.Series)
		if err != nil {
			return err
		}
		return w.appendResident(n, canonicalNativeRecord(r, c.workBytes/2), offset)
	}
	err := mergeChunkRows(vs, false, func(m mergeRow) error {
		n := m.v.n(m.i)
		raw, err := m.v.rawRow(m.i)
		if err != nil {
			return err
		}
		if !bytes.HasPrefix(raw, []byte(nativeRowMagic)) {
			r, err := borrowedChunkRecord(raw, n)
			if err != nil {
				return err
			}
			return copyLegacy(n, r)
		}
		r, err := m.v.nativeRow(m.i, true)
		if err != nil {
			return err
		}
		if r.kind == opaqueBody {
			return copyLegacy(n, Record{SeriesID: r.id, Series: borrowedHistoryText(r.series), Time: r.time, CRS: borrowedHistoryText(r.crs), Body: r.payload})
		}
		if r.kind == pointBody {
			x, y, attrs, err := m.v.pointCoordinates(r.payload)
			if err != nil {
				return err
			}
			slot, err := w.native.points.add(w.dir, x, y)
			if err != nil {
				return err
			}
			if len(attrs)+len(r.crs)+64 > w.native.bufferLimit {
				off, err := w.seriesOffset(borrowedHistoryText(r.series))
				if err != nil {
					return err
				}
				return w.streamRow(n, r.id, r.time, off, len(r.series), borrowedHistoryText(r.crs), pointBody, unsignedSize(slot)+len(attrs), func(out *partStream) {
					out.number(slot)
					out.bytes(attrs)
				})
			}
			w.native.scratch = binary.AppendUvarint(w.native.scratch[:0], slot)
			w.native.scratch = append(w.native.scratch, attrs...)
			r.payload = w.native.scratch
		}
		if r.kind == scanBody {
			id := little.Uint64(r.payload)
			if _, ok := w.native.links[id]; !ok {
				name := scanFile(id)
				if err = os.Link(filepath.Join(m.v.dir, name), filepath.Join(w.dir, name)); err != nil {
					return fmt.Errorf("link scan segment: %w", err)
				}
				w.native.links[id] = struct{}{}
			}
		}
		return w.writeNativeRow(n, r.id, r.time, borrowedHistoryText(r.series), borrowedHistoryText(r.crs), r.kind, r.payload)
	})
	if err != nil {
		return chunkPart{}, err
	}
	c.metrics.observeStorageStage("compact", "encode", encoded)
	return c.finishPart(w, window, "base", func(*mappedChunk) error { return nil })
}

func (v *mappedChunk) decodePartGeometry(r nativePartRow, data []byte, q *Query) (*nativeObservation, error) {
	if r.kind == scanBody {
		return decodeScan(data, q)
	}
	x, y, b, err := v.pointCoordinates(data)
	if err != nil {
		return nil, err
	}
	if q != nil {
		if err = spend(&q.left.MaxMembers, 1, "members"); err != nil {
			return nil, err
		}
	}
	o := &nativeObservation{point: nativePoint{x: x, y: y}}
	if o.attrs, err = b.attrs(q); err != nil {
		return nil, err
	}
	if o.point.attrs, err = b.attrs(q); err != nil {
		return nil, err
	}
	if len(b) != 0 {
		return nil, errNativePart
	}
	o.finishSizes()
	return o, nil
}

// A high-cardinality merge can exceed the writer's dictionary cache. Look
// up the missing entry in the just-written, sorted on-disk key directory.
func (w *chunkWriter) lookupSeriesOffset(series string) (uint64, error) {
	if w.native.mappedKeys == nil {
		if err := errors.Join(w.out[2].Flush(), w.out[3].Flush()); err != nil {
			return 0, err
		}
		v := new(mappedChunk)
		w.native.mappedKeys = v
		var err error
		if v.keys, err = fileutil.OpenMmapFile(w.files[2].Name()); err != nil {
			return 0, err
		}
		if v.dict, err = fileutil.OpenMmapFile(w.files[3].Name()); err != nil {
			return 0, err
		}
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
			return little.Uint64(v.keys.Bytes()[mid*keyRowSize:]), nil
		case -1:
			lo = mid + 1
		default:
			hi = mid
		}
	}
	return 0, errNativePart
}
