// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"time"
)

const maxDiskPageRows = 256

func columnFile(id uint64) string { return "columns-" + strconv.FormatUint(id, 10) }

// The page belongs to this part or to a segment shared by hard links. Page
// offsets are local to that immutable segment and do not depend on the
// dictionary offsets of the publishing part. Only its row directory is rebuilt.
type diskPageRef struct {
	segment, offset, size uint64
	count                 uint16
	checksum              uint32
}

type diskColumnRef struct {
	diskPageRef
	index uint16
}

func (r diskColumnRef) appendTo(dst []byte) []byte {
	dst = binary.AppendUvarint(dst, r.segment)
	dst = binary.AppendUvarint(dst, r.offset)
	dst = binary.AppendUvarint(dst, r.size)
	dst = little.AppendUint16(dst, r.count)
	dst = little.AppendUint16(dst, r.index)
	return little.AppendUint32(dst, r.checksum)
}

func (r *diskColumnRef) parse(b partCursor, lsn uint64) error {
	var err error
	if r.segment, err = b.num(); err != nil || r.segment == 0 || r.segment > lsn {
		return errNativePart
	}
	if r.offset, err = b.num(); err != nil {
		return err
	}
	if r.size, err = b.num(); err != nil || r.size == 0 || len(b) != 8 {
		return errNativePart
	}
	r.count, r.index, r.checksum = little.Uint16(b), little.Uint16(b[2:]), little.Uint32(b[4:])
	if r.index >= r.count || r.count > maxDiskPageRows {
		return errNativePart
	}
	return nil
}

type diskPageCache struct {
	ref  diskPageRef
	rows []Record
}

// A mapped chunk is local to one reader. Its cache may borrow a single
// mapped extent. Changing the segment first drops every reference into it.
// Narrow projections validate their own column pages without touching the
// rest. Full validation and historical comparisons also verify the page CRC.
func (v *mappedChunk) columnPage(ref diskPageRef, verify bool) ([]byte, error) {
	if v.segment == nil || v.segmentID != ref.segment {
		v.columns = diskPageCache{}
		if v.segment != nil {
			previous := v.segment
			v.segment = nil
			if err := v.mappings.release(previous); err != nil {
				return nil, err
			}
		}
		m, generation, err := v.mappings.openGeneration(filepath.Join(v.dir, columnFile(ref.segment)))
		if err != nil {
			return nil, err
		}
		head := m.Bytes()
		if len(head) < 24 || string(head[:4]) != "GC28" || little.Uint64(head[4:]) != v.p.StoreID || little.Uint64(head[12:]) != ref.segment || little.Uint32(head[20:]) != crc32.Checksum(head[:20], checksums) {
			return nil, errors.Join(errNativePart, v.mappings.release(m))
		}
		v.segmentID, v.segment, v.segmentGeneration = ref.segment, m, generation
	}
	b := v.segment.Bytes()
	if ref.offset < 24 || ref.offset > uint64(len(b)) || ref.size > uint64(len(b))-ref.offset {
		return nil, errNativePart
	}
	b = b[ref.offset : ref.offset+ref.size]
	if pagedColumnScan(b) {
		if ref.count != 1 {
			return nil, errNativePart
		}
	} else if len(b) < 8 || string(b[:4]) != columnMagic || little.Uint32(b[4:]) != uint32(ref.count) {
		return nil, errNativePart
	}
	if verify && v.columns.ref != ref {
		if crc32.Checksum(b, checksums) != ref.checksum {
			return nil, errNativePart
		}
		v.columns = diskPageCache{ref: ref}
	}
	return b, nil
}

func checkColumnRecord(row nativePartRow, r Record) error {
	if r.SeriesID != row.id || r.Time != row.time || r.native == nil || r.native.bodyKind() != row.kind {
		return errNativePart
	}
	return nil
}

// Borrowed values are valid until this reader changes segments or closes.
// The caller must not return them from a query, a history lookup or recovery.
func (v *mappedChunk) borrowColumnRow(row nativePartRow) (Record, error) {
	ref := row.column
	b, err := v.columnPage(ref.diskPageRef, true)
	if err != nil {
		return Record{}, err
	}
	if pagedColumnScan(b) {
		return readColumnScan(b, row, nil)
	}
	if v.columns.rows == nil {
		rows, err := borrowDiskColumns(b)
		if err != nil || len(rows) != int(ref.count) {
			return Record{}, errors.Join(errNativePart, err)
		}
		v.columns.rows = rows
	}
	r := v.columns.rows[ref.index]
	if err := checkColumnRecord(row, r); err != nil {
		return Record{}, err
	}
	r.Series = borrowedHistoryText(row.series)
	return r, nil
}

func (v *mappedChunk) projectColumnRow(ctx context.Context, row nativePartRow, q *Query) (Record, int, error) {
	ref := row.column
	b, err := v.columnPage(ref.diskPageRef, false)
	if err != nil {
		return Record{}, 0, err
	}
	if q != nil {
		if err := spend(&q.left.MaxBytes, uint64(len(row.series)), "bytes"); err != nil {
			return Record{}, 0, err
		}
		if err := q.reserveRead(uint64(len(row.series))); err != nil {
			return Record{}, 0, err
		}
	}
	var r Record
	var read columnCacheRead
	switch {
	case pagedColumnScan(b):
		r, err = readColumnScan(b, row, q)
	case row.kind == pointBody && q != nil && q.archiveSeries != "" && q.view.s.budget != nil:
		read.b, read.q = q.view.s.budget, q
		read.page = columnBlockKey{store: v.p.StoreID, generation: v.segmentGeneration, page: ref.diskPageRef}
		var rows []Record
		rows, err = readColumnSlice(b, int(ref.index), int(ref.index)+1, columnReader{q: q, cache: &read})
		if err == nil {
			r = rows[0]
		}
	default:
		r, err = decodeColumnRow(b, int(ref.index), q)
	}
	if err == nil {
		err = checkColumnRecord(row, r)
	}
	if read.n != 0 {
		read.finish(err == nil && ctx.Err() == nil && v.mappings.current(v.segment, v.segmentGeneration))
	}
	if err != nil {
		return Record{}, 0, err
	}
	// A query already owns its candidate key. Only reuse it after checking
	// the mapped dictionary; a mismatch must still reach readCandidate.
	if q != nil && q.archiveSeries != "" && string(row.series) == q.archiveSeries {
		r.Series = q.archiveSeries
	} else {
		r.Series = string(row.series)
	}
	n, _ := r.nativeMemberCount()
	return r, n, nil
}

// A group owns references only until it has emitted all columns and their
// locators. A pending Point references a slot on its immutable input page.
type diskColumnWriter struct {
	rows           []Record
	locations      []diskRowLocation
	points         []nativeObservation
	bytes, members int
}

type diskRowLocation struct {
	lsn, dictionary uint64
}

func (w *chunkWriter) addColumnRow(n uint64, r Record, offset uint64) error {
	c := w.native.columns
	if r.native.topology() != nil || r.native.scan && c.members+r.native.memberCount() > scanPageMembers {
		if err := w.flushColumnPage(); err != nil {
			return err
		}
	}
	c.rows = append(c.rows, r)
	c.locations = append(c.locations, diskRowLocation{n, offset})
	c.bytes += columnWireSize(r) + len(r.CRS)
	c.members += r.native.memberCount()
	if r.native.topology() != nil || len(c.rows) >= cap(c.rows) || c.members >= scanPageMembers || c.bytes >= w.native.bufferLimit {
		return w.flushColumnPage()
	}
	return nil
}

type diskPageOutput struct {
	out      *bufio.Writer
	size     uint64
	checksum uint32
}

func (w *diskPageOutput) Write(b []byte) (int, error) {
	n, err := w.out.Write(b)
	w.checksum = crc32.Update(w.checksum, checksums, b[:n])
	w.size += uint64(n)
	return n, err
}

// One extent is either a group of observations or one scan spanning several
// column pages. Its locator is published only after every byte was written.
func (w *chunkWriter) writeColumnExtent(first uint64, count, logical int, encode func(*diskPageOutput) error) (diskColumnRef, error) {
	s := w.native
	if s.segment == nil {
		s.segmentID = first
		var err error
		s.segment, err = os.OpenFile(filepath.Join(w.dir, columnFile(s.segmentID)), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o640)
		if err != nil {
			return diskColumnRef{}, err
		}
		s.buffer = bufio.NewWriterSize(s.segment, max(1, min(16<<10, s.bufferLimit)))
		var header [24]byte
		copy(header[:], "GC28")
		little.PutUint64(header[4:], s.storeID)
		little.PutUint64(header[12:], first)
		little.PutUint32(header[20:], crc32.Checksum(header[:20], checksums))
		if _, err = s.buffer.Write(header[:]); err != nil {
			return diskColumnRef{}, err
		}
		s.offset = uint64(len(header))
	}
	out := diskPageOutput{out: s.buffer}
	if err := encode(&out); err != nil {
		return diskColumnRef{}, err
	}
	if logical > s.bufferLimit && s.metrics != nil {
		s.metrics.streamedRows.Add(float64(out.size))
	}
	ref := diskColumnRef{diskPageRef: diskPageRef{
		segment: s.segmentID, offset: s.offset, size: out.size, count: uint16(count), checksum: out.checksum,
	}}
	s.offset += out.size
	return ref, nil
}

func (w *chunkWriter) flushColumnPage() error {
	s := w.native
	if s == nil || s.columns == nil || len(s.columns.rows) == 0 {
		return nil
	}
	c := s.columns
	ref, err := w.writeColumnExtent(c.locations[0].lsn, len(c.rows), c.bytes, func(out *diskPageOutput) error {
		if c.members > scanPageMembers || c.rows[0].native.topology() != nil {
			return writeColumnScan(out, c.rows[0])
		}
		return writeDiskColumns(out, c.rows)
	})
	if err != nil {
		return err
	}
	for i, r := range c.rows {
		ref.index = uint16(i)
		s.scratch = ref.appendTo(s.scratch[:0])
		kind := r.native.bodyKind()
		at := c.locations[i]
		if err := w.writeRowAt(at.lsn, r.SeriesID, r.Time, at.dictionary, kind, s.scratch); err != nil {
			return err
		}
	}
	if c.points != nil {
		clear(c.points[:len(c.rows)])
	}
	clear(c.rows)
	c.rows, c.locations = c.rows[:0], c.locations[:0]
	c.bytes, c.members = 0, 0
	return nil
}

// Inputs are entire immutable parts. A new window may share their segments,
// but it must own every directory entry before publishing the replacement.
func (w *chunkWriter) linkColumnRow(v *mappedChunk, n uint64, row nativePartRow) error {
	if err := w.flushColumnPage(); err != nil {
		return err
	}
	id := row.column.segment
	if _, ok := w.native.links[id]; !ok {
		name := columnFile(id)
		from, to := filepath.Join(v.dir, name), filepath.Join(w.dir, name)
		if err := linkOrCopyColumnSegment(from, to, os.Link, w.native.metrics); err != nil {
			return err
		}
		w.native.links[id] = struct{}{}
	}
	return w.writeNativeRow(n, row.id, row.time, borrowedHistoryText(row.series), row.kind, row.payload)
}

// A hard link reuses an already durable segment. Only a copied segment has
// newly written bytes to synchronize before the containing directory.
func linkOrCopyColumnSegment(from, to string, link func(string, string) error, metrics *storeMetrics) error {
	if err := link(from, to); err != nil {
		if copyErr := copyColumnSegment(from, to, metrics); copyErr != nil {
			return fmt.Errorf("publish column segment: %w", errors.Join(err, copyErr))
		}
	}
	return nil
}

func copyColumnSegment(from, to string, metrics *storeMetrics) error {
	src, err := os.Open(from)
	if err != nil {
		return err
	}
	defer src.Close()
	dst, err := os.OpenFile(to, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o640)
	if err != nil {
		return err
	}
	if _, err = io.Copy(dst, src); err != nil {
		return errors.Join(err, dst.Close())
	}
	started := time.Now()
	err = dst.Sync()
	metrics.observeStorageStage("compact", "fsync", started)
	return errors.Join(err, dst.Close())
}
