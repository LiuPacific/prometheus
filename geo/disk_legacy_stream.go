// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"

	mmap "github.com/edsrzf/mmap-go"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/prometheus/prometheus/tsdb/fileutil"
)

// A legacy frame is valid until the reader advances. For large scans the
// transposition from member columns to protobuf uses file-backed scratch.
type legacyFrames struct {
	block       *blockFiles
	first       uint64
	workBytes   int
	scratchDir  string
	frameMap    mmap.MMap
	removeFrame func()
}

func (r *legacyFrames) closeFrame() {
	if r.frameMap != nil {
		_ = r.frameMap.Unmap()
		r.frameMap = nil
		r.removeFrame()
	}
}

func (r *legacyFrames) read(n uint64) ([]byte, error) {
	r.closeFrame()
	idx := n - r.first
	row, err := r.block.indexRow(idx)
	if err != nil {
		return nil, err
	}
	// Bound the ordinary decoder's coordinate objects and attribute maps.
	// Large rows use the same canonical bytes without a slice of all members.
	work := uint64(r.workBytes)
	if little.Uint64(row[8:]) <= work/128 && little.Uint64(row[24:]) <= work/512 && little.Uint64(row[40:]) <= work/256 {
		rec, err := r.block.read(idx)
		if err != nil {
			return nil, err
		}
		p := packRecord(rec)
		h := legacyFrameHeader(n, p)
		return append(h, p...), nil
	}
	return r.large(n, row)
}

func legacyFrameHeader(n uint64, p []byte) []byte {
	h := framePrefix(n)
	h = little.AppendUint64(h, uint64(len(p)))
	h = little.AppendUint32(h, crc32.Checksum(p, checksums))
	return little.AppendUint32(h, crc32.Checksum(h, checksums))
}

// Read-only views cover only this observation's extents. Validate extents
// against the file before mapping to avoid touching beyond the end of file.
type legacyExtents []mmap.MMap

func (v *legacyExtents) column(f *os.File, off, length uint64) ([]byte, error) {
	if length == 0 {
		return nil, nil
	}
	stat, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if off > uint64(stat.Size()) || length > uint64(stat.Size())-off {
		return nil, io.ErrUnexpectedEOF
	}
	pad := off % uint64(os.Getpagesize())
	if length > math.MaxInt-pad {
		return nil, errors.New("invalid legacy column size")
	}
	m, err := mmap.MapRegion(f, int(length+pad), mmap.RDONLY, 0, int64(off-pad))
	if err != nil {
		return nil, err
	}
	*v = append(*v, m)
	return m[pad:], nil
}

func (v legacyExtents) close() {
	for _, m := range v {
		_ = m.Unmap()
	}
}

// Each field's presence index and values have separate cursors. Visiting one
// sparse or dense column does not allocate a positions array.
func walkLegacyAttributes(raw []byte, members int, visit func(int, []byte, []byte) error) error {
	var previous []byte
	for len(raw) > 0 {
		name, rest, err := consumeBytes(raw)
		if err != nil || len(rest) == 0 || previous != nil && bytes.Compare(previous, name) >= 0 {
			return errors.New("invalid legacy field header")
		}
		previous = name
		mode, positions := rest[0], rest[1:]
		var values []byte
		var count int
		switch mode {
		case 1:
			n := (members + 7) / 8
			if len(positions) < n {
				return io.ErrUnexpectedEOF
			}
			values, positions = positions[n:], positions[:n]
			count = members
		case 0:
			k, l := binary.Uvarint(positions)
			if l <= 0 || k > uint64(members) {
				return errors.New("invalid sparse legacy field")
			}
			count = int(k)
			positions = positions[l:]
			values = positions
			for range count {
				_, l = binary.Uvarint(values)
				if l <= 0 {
					return io.ErrUnexpectedEOF
				}
				values = values[l:]
			}
		default:
			return errors.New("unknown legacy field mode")
		}
		prev := -1
		for i := 0; i < count; i++ {
			idx := i
			if mode == 1 {
				if positions[i/8]&(1<<uint(i%8)) == 0 {
					continue
				}
			} else {
				pos, l := binary.Uvarint(positions)
				if l <= 0 || pos >= uint64(members) || int(pos) <= prev {
					return errors.New("invalid sparse legacy index")
				}
				idx, prev, positions = int(pos), int(pos), positions[l:]
			}
			val, tail, err := consumeBytes(values)
			if err != nil {
				return err
			}
			if err = visit(idx, name, val); err != nil {
				return err
			}
			values = tail
		}
		raw = values
	}
	return nil
}

// Use a disk file for per-member lengths/offsets and for the output frame.
// Only the generated frame stays mapped until the consumer copies or checks it.
func legacyScratch(dir string, size int) (mmap.MMap, func(), error) {
	f, err := os.CreateTemp(dir, "row-")
	if err != nil {
		return nil, nil, err
	}
	path := f.Name()
	if err = fileutil.Preallocate(f, int64(size), true); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return nil, nil, err
	}
	m, err := mmap.Map(f, mmap.RDWR, 0)
	err = errors.Join(err, f.Close())
	if err != nil {
		if m != nil {
			_ = m.Unmap()
		}
		_ = os.Remove(path)
		return nil, nil, err
	}
	return m, func() { _ = os.Remove(path) }, nil
}

func (r *legacyFrames) large(n uint64, row [rowSize]byte) ([]byte, error) {
	var inputs legacyExtents
	defer func() { inputs.close() }()
	count := little.Uint64(row[24:])
	if count > (math.MaxInt-7)/32 || row[48] != 2 && (row[48] != 1 || count != 1) {
		return nil, errors.New("invalid legacy geometry")
	}
	b := r.block
	meta, err := inputs.column(b.meta, little.Uint64(row[:]), little.Uint64(row[8:]))
	if err != nil {
		return nil, err
	}
	if crc32.Checksum(meta, checksums) != little.Uint32(row[53:]) {
		return nil, errors.New("invalid legacy metadata checksum")
	}
	x, err := inputs.column(b.x, little.Uint64(row[16:]), count*8)
	if err != nil {
		return nil, err
	}
	y, err := inputs.column(b.y, little.Uint64(row[16:]), count*8)
	if err != nil {
		return nil, err
	}
	fields, err := inputs.column(b.attrs, little.Uint64(row[32:]), little.Uint64(row[40:]))
	if err != nil {
		return nil, err
	}
	table, remove, err := legacyScratch(r.scratchDir, max(1, int(count)*8))
	if err != nil {
		return nil, err
	}
	defer remove()
	defer func() { _ = table.Unmap() }()
	memberSize := func(i int) int { return 18 + int(little.Uint64(table[i*8:])) }
	entrySize := func(k, v []byte) int { return 2 + protowire.SizeBytes(len(k)) + protowire.SizeBytes(len(v)) }
	err = walkLegacyAttributes(fields, int(count), func(i int, k, v []byte) error {
		p := table[i*8:]
		add := 1 + protowire.SizeBytes(entrySize(k, v))
		old := little.Uint64(p)
		if old > uint64(math.MaxInt-18-add) {
			return errors.New("legacy member too large")
		}
		little.PutUint64(p, old+uint64(add))
		return nil
	})
	if err != nil {
		return nil, err
	}
	geom := 0
	for i := 0; i < int(count); i++ {
		size := memberSize(i)
		if row[48] == 2 {
			size = 1 + protowire.SizeBytes(size)
		}
		if size > math.MaxInt-geom {
			return nil, errors.New("legacy geometry too large")
		}
		geom += size
	}
	if int64(geom) > int64(math.MaxInt-frameHeader-11-len(meta)) {
		return nil, errors.New("legacy frame too large")
	}
	size := frameHeader + len(meta) + 1 + protowire.SizeBytes(geom)
	frame, removeFrame, err := legacyScratch(r.scratchDir, size)
	if err != nil {
		return nil, err
	}
	r.frameMap, r.removeFrame = frame, removeFrame
	pos := frameHeader + copy(frame[frameHeader:], meta)
	tag := protowire.Number(3)
	if row[48] == 2 {
		tag = 4
	}
	prefix := protowire.AppendTag(frame[pos:pos], tag, protowire.BytesType)
	prefix = protowire.AppendVarint(prefix, uint64(geom))
	pos += len(prefix)
	for i := 0; i < int(count); i++ {
		length := memberSize(i)
		if row[48] == 2 {
			p := protowire.AppendTag(frame[pos:pos], 1, protowire.BytesType)
			p = protowire.AppendVarint(p, uint64(length))
			pos += len(p)
		}
		p := frame[pos:pos]
		p = protowire.AppendTag(p, 1, protowire.Fixed64Type)
		p = append(p, x[i*8:i*8+8]...)
		p = protowire.AppendTag(p, 2, protowire.Fixed64Type)
		p = append(p, y[i*8:i*8+8]...)
		little.PutUint64(table[i*8:], uint64(pos+len(p)))
		pos += length
	}
	err = walkLegacyAttributes(fields, int(count), func(i int, k, v []byte) error {
		at := int(little.Uint64(table[i*8:]))
		p := protowire.AppendTag(frame[at:at], 3, protowire.BytesType)
		p = protowire.AppendVarint(p, uint64(entrySize(k, v)))
		p = protowire.AppendTag(p, 1, protowire.BytesType)
		p = protowire.AppendBytes(p, k)
		p = protowire.AppendTag(p, 2, protowire.BytesType)
		p = protowire.AppendBytes(p, v)
		little.PutUint64(table[i*8:], uint64(at+len(p)))
		return nil
	})
	if err != nil {
		return nil, err
	}
	h := legacyFrameHeader(n, frame[frameHeader:])
	if pos != len(frame) || little.Uint32(h[20:]) != little.Uint32(row[49:]) {
		return nil, errors.New("legacy observation checksum mismatch")
	}
	copy(frame, h)
	return frame, nil
}

// Reading the identity for legacy indexes does not require materializing the
// observation-level attributes, which can be as large as the entire scan.
func (b *blockFiles) legacyIdentity(idx uint64) (Record, error) {
	row, err := b.indexRow(idx)
	if err != nil {
		return Record{}, err
	}
	var ext legacyExtents
	defer func() { ext.close() }()
	var small [256]byte
	off, length := little.Uint64(row[:]), little.Uint64(row[8:])
	var meta []byte
	if length <= uint64(len(small)) && off <= math.MaxInt64 {
		meta = small[:length]
		_, err = b.meta.ReadAt(meta, int64(off))
	} else {
		meta, err = ext.column(b.meta, off, length)
	}
	if err != nil {
		return Record{}, err
	}
	if len(meta) < 16 || little.Uint32(row[53:]) != crc32.Checksum(meta, checksums) {
		return Record{}, errors.New("invalid legacy observation header")
	}
	series, _, err := consumeBytes(meta[16:])
	if err != nil {
		return Record{}, err
	}
	return Record{SeriesID: little.Uint64(meta), Time: int64(little.Uint64(meta[8:])), Series: string(series)}, nil
}

func (c *chunkDisk) walkLegacy(first, last uint64, visit func(uint64, Record) error) (retErr error) {
	dir := c.blockPath(first, last)
	b, err := openGeoBlock(dir, last-first+1)
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, b.close()) }()
	if err = verifyBlockKeys(dir, b, first, last); err != nil {
		return err
	}
	tmp, err := os.MkdirTemp(filepath.Join(c.dir, "blocks"), ".build-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	reader := legacyFrames{block: b, first: first, workBytes: c.workBytes, scratchDir: tmp}
	defer reader.closeFrame()
	for n := first; n <= last; n++ {
		f, err := reader.read(n)
		if err != nil {
			return err
		}
		rec, err := unpackRecord(f[frameHeader:])
		if err != nil {
			return err
		}
		// The callback consumes the borrowed body before the next file mapping.
		if err = visit(n, rec); err != nil {
			return err
		}
	}
	return nil
}
