// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bufio"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"math/bits"
	"unsafe"

	"github.com/golang/snappy"
)

func unsignedSize(n uint64) int { return max(1, (bits.Len64(n)+6)/7) }

func diskAttrsSize(attrs []nativeAttr) int {
	size := unsignedSize(uint64(len(attrs)))
	for _, a := range attrs {
		size += unsignedSize(uint64(len(a.name))) + len(a.name) + 1
		if a.isText {
			size += unsignedSize(uint64(len(a.text))) + len(a.text)
		} else {
			size += 8
		}
	}
	return size
}

// Used for the bounded encoding fallback; all large string and byte
// slices are written from their existing immutable owners.
type partStream struct {
	out          *bufio.Writer
	crc          uint32
	n            int
	err          error
	small        [binary.MaxVarintLen64]byte
	skipChecksum bool
}

func (s *partStream) bytes(p []byte) {
	if s.err != nil {
		return
	}
	if s.out != nil {
		_, s.err = s.out.Write(p)
	}
	if !s.skipChecksum {
		s.crc = crc32.Update(s.crc, checksums, p)
	}
	s.n += len(p)
}

func (s *partStream) number(n uint64) {
	k := binary.PutUvarint(s.small[:], n)
	s.bytes(s.small[:k])
}

func (s *partStream) tag(t byte) {
	s.small[0] = t
	s.bytes(s.small[:1])
}

func (s *partStream) text(t string) {
	s.number(uint64(len(t)))
	// io.Writer consumes but never mutates its input. Keep the field's
	// existing string storage for both checksum and write.
	s.bytes(unsafe.Slice(unsafe.StringData(t), len(t)))
}

func (s *partStream) attrs(a []nativeAttr) {
	s.number(uint64(len(a)))
	for _, v := range a {
		s.text(v.name)
		if v.isText {
			s.tag(1)
			s.text(v.text)
		} else {
			s.tag(0)
			little.PutUint64(s.small[:], v.bits)
			s.bytes(s.small[:8])
		}
	}
}

// The source mapping remains pinned throughout this callback.
func borrowedChunkRecord(f []byte, n uint64) (Record, error) {
	k, err := frameKey(f, n, true)
	if err != nil {
		return Record{}, err
	}
	p := f[frameHeader:]
	_, tail, err := consumeBytes(p[16:])
	if err != nil {
		return Record{}, err
	}
	crs, body, err := consumeBytes(tail)
	if err != nil {
		return Record{}, err
	}
	return Record{SeriesID: little.Uint64(p), Series: borrowedHistoryText(k.series), Time: k.time, CRS: borrowedHistoryText(crs), Body: body}, nil
}

func (w *chunkWriter) streamRow(n, id uint64, t int64, offset uint64, labelLen int, crs string, kind byte, payloadBytes int, body func(*partStream)) error {
	var buf [64]byte
	h := append(buf[:0], nativeRowMagic...)
	h = binary.AppendUvarint(h, id)
	h = binary.AppendVarint(h, t)
	h = binary.AppendUvarint(h, offset)
	h = binary.AppendUvarint(h, uint64(labelLen))
	size := len(h) + unsignedSize(uint64(len(crs))) + len(crs) + 1 + payloadBytes + 4
	if err := w.beginFrame(n, id, size); err != nil {
		return err
	}
	s := partStream{out: w.out[0], crc: uint32(n) ^ uint32(n>>32)}
	s.bytes(h)
	s.text(crs)
	s.tag(kind)
	body(&s)
	if s.err != nil {
		return s.err
	}
	if s.n != size-4 {
		return errors.New("incorrect streamed Geo row size")
	}
	little.PutUint32(s.small[:4], s.crc)
	_, err := w.out[0].Write(s.small[:4])
	if err == nil && w.native.metrics != nil {
		w.native.metrics.streamedRows.Add(float64(size))
	}
	return err
}

func (w *nativePartWriter) oversizedScanPage(page []nativePoint, rawSize int, emit func([]byte) error) error {
	compressedSize := snappy.MaxEncodedLen(rawSize)
	if compressedSize < 0 || rawSize > int(^uint(0)>>1)-compressedSize {
		return errors.New("geo scan page exceeds Snappy block limit")
	}
	// Allocate both Snappy input and worst-case output in one disposable
	// file. Both sub-slices have exact capacities; neither append nor Encode
	// can fall back to allocating an observation-sized Go slice.
	size := rawSize + compressedSize
	m, remove, err := legacyScratch(w.dir, size)
	if err != nil {
		return err
	}
	defer remove()
	defer func() { _ = m.Unmap() }()
	if w.metrics != nil {
		w.metrics.checkpointSpill.Add(float64(size))
		w.metrics.spilledPages.Add(float64(size))
		defer w.metrics.checkpointSpill.Sub(float64(size))
	}
	raw := appendScanPage(m[:0:rawSize], page)
	if len(raw) != rawSize {
		return errors.New("incorrect native scan page size")
	}
	compressed := snappy.Encode(m[rawSize:size:size], raw)
	return emitScanPage(compressed, emit)
}

func (s *partStream) fixedField(tag byte, value uint64) {
	s.tag(tag)
	little.PutUint64(s.small[:], value)
	s.bytes(s.small[:8])
}

func (s *partStream) wireAttrs(tag byte, attrs []nativeAttr) {
	for _, a := range attrs {
		s.tag(tag)
		s.number(uint64(a.wireEntrySize()))
		s.tag(0x0a)
		s.text(a.name)
		s.tag(0x12)
		s.number(uint64(a.wireValueSize()))
		if a.isText {
			s.tag(0x12)
			s.text(a.text)
		} else {
			s.fixedField(0x09, a.bits)
		}
	}
}

// Write exactly the deterministic protobuf used by appendNativeBody, borrowing
// all large string values. A first pass supplies the checksum in the GWL header.
func (s *partStream) walPayload(r Record, geometrySize int) {
	var prefix [16]byte
	little.PutUint64(prefix[:], r.SeriesID)
	little.PutUint64(prefix[8:], uint64(r.Time))
	s.bytes(prefix[:])
	s.text(r.Series)
	s.text(r.CRS)
	s.tag(0x08)
	s.number(uint64(r.Time))
	o := r.native
	s.wireAttrs(0x12, o.attrs)
	if o.scan {
		s.tag(0x22)
	} else {
		s.tag(0x1a)
	}
	s.number(uint64(geometrySize))
	for _, p := range o.points() {
		if o.scan {
			s.tag(0x0a)
			s.number(uint64(p.wireSize()))
		}
		s.fixedField(0x09, math.Float64bits(p.x))
		s.fixedField(0x11, math.Float64bits(p.y))
		s.wireAttrs(0x1a, p.attrs)
	}
}

func writeLargeNativeWALFrame(w *bufio.Writer, lsn uint64, r Record, version string, frameBytes int) (int, error) {
	geometry := r.native.geometrySize()
	var sum partStream
	sum.walPayload(r, geometry)
	if sum.n != frameBytes-frameHeader {
		return 0, errors.New("incorrect streamed WAL frame size")
	}
	var header [frameHeader]byte
	putFrameHeader(header[:], version, lsn, sum.n, sum.crc)
	if _, err := w.Write(header[:]); err != nil {
		return 0, err
	}
	out := partStream{out: w, skipChecksum: true}
	out.walPayload(r, geometry)
	return frameBytes, out.err
}
