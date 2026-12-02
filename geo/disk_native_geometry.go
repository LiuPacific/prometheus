// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"slices"

	"github.com/golang/snappy"
)

// Each page can be decoded independently; scans share a segment but keep an
// exact observation boundary. Encoding uses at most one member page of scratch.
const scanPageMembers = 256

func (w *nativePartWriter) writeScan(o *nativeObservation) (uint64, uint32, error) {
	start := w.offset
	var checksum uint32
	emit := func(p []byte) error {
		if _, err := w.buffer.Write(p); err != nil {
			return err
		}
		checksum = crc32.Update(checksum, checksums, p)
		w.offset += uint64(len(p))
		return nil
	}
	// wireFieldsBytes is cached before admission, and bounds our more compact
	// fields. Only observations whose entire wire form exceeds a buffer
	// slice's allowance need precise sizing of individual attribute pages.
	upper := o.wireFieldsBytes
	if upper == 0 {
		upper = o.measureWireFields()
	}
	measure := upper+32 > w.bufferLimit
	if measure && diskAttrsSize(o.attrs)+binary.MaxVarintLen64 > w.bufferLimit {
		stream := partStream{out: w.buffer, crc: checksum}
		stream.attrs(o.attrs)
		stream.number(uint64(len(o.members)))
		if stream.err != nil {
			return 0, 0, stream.err
		}
		checksum = stream.crc
		w.offset += uint64(stream.n)
	} else {
		w.scratch = appendDiskAttrs(w.scratch[:0], o.attrs)
		w.scratch = binary.AppendUvarint(w.scratch, uint64(len(o.members)))
		if err := emit(w.scratch); err != nil {
			return 0, 0, err
		}
	}
	for page := range slices.Chunk(o.members, scanPageMembers) {
		if measure {
			size := len(page) * 16
			for _, p := range page {
				size += diskAttrsSize(p.attrs)
			}
			if size > w.bufferLimit {
				if err := w.oversizedScanPage(page, size, emit); err != nil {
					return 0, 0, err
				}
				continue
			}
		}
		w.scratch = appendScanPage(w.scratch[:0], page)
		w.compressed = snappy.Encode(w.compressed[:cap(w.compressed)], w.scratch)
		if err := emitScanPage(w.compressed, emit); err != nil {
			return 0, 0, err
		}
	}

	return w.offset - start, checksum, nil
}

func appendScanPage(raw []byte, page []nativePoint) []byte {
	for _, p := range page {
		raw = little.AppendUint64(raw, math.Float64bits(p.x))
	}
	for _, p := range page {
		raw = little.AppendUint64(raw, math.Float64bits(p.y))
	}
	for _, p := range page {
		raw = appendDiskAttrs(raw, p.attrs)
	}
	return raw
}

func emitScanPage(compressed []byte, emit func([]byte) error) error {
	var prefix [binary.MaxVarintLen64]byte
	k := binary.PutUvarint(prefix[:], uint64(len(compressed)))
	if err := emit(prefix[:k]); err != nil {
		return err
	}
	return emit(compressed)
}

func appendDiskString(dst []byte, s string) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(s)))
	return append(dst, s...)
}

func appendDiskAttrs(dst []byte, attrs []nativeAttr) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(attrs)))
	for _, a := range attrs {
		dst = appendDiskString(dst, a.name)
		if a.isText {
			dst = appendDiskString(append(dst, 1), a.text)
		} else {
			dst = little.AppendUint64(append(dst, 0), a.bits)
		}
	}
	return dst
}

var errNativePart = errors.New("invalid native Geo part")

type partCursor []byte

func (b *partCursor) num() (uint64, error) {
	n, k := binary.Uvarint(*b)
	if k <= 0 {
		return 0, errNativePart
	}
	*b = (*b)[k:]
	return n, nil
}

func (b *partCursor) text() (string, error) {
	s, rest, err := consumeBytes(*b)
	if err != nil {
		return "", err
	}
	*b = rest
	return string(s), nil
}

func (b *partCursor) attrs(q *Query) ([]nativeAttr, error) {
	n, err := b.num()
	if err != nil || n > uint64(len(*b)/3) {
		return nil, errNativePart
	}
	if q != nil {
		if err = q.reserveRead(48 * n); err != nil {
			return nil, err
		}
	}
	var attrs []nativeAttr
	if n > 0 {
		attrs = make([]nativeAttr, int(n))
	}
	for i := range attrs {
		a := &attrs[i]
		a.name, err = b.text()
		if err != nil || len(*b) == 0 || (i > 0 && a.name <= attrs[i-1].name) {
			return nil, errNativePart
		}
		kind := (*b)[0]
		*b = (*b)[1:]
		switch kind {
		case 0:
			if len(*b) < 8 {
				return nil, errNativePart
			}
			a.bits = little.Uint64(*b)
			*b = (*b)[8:]
		case 1:
			a.isText = true
			if a.text, err = b.text(); err != nil {
				return nil, err
			}
		default:
			return nil, errNativePart
		}
	}
	return attrs, nil
}

func decodeScan(raw []byte, q *Query) (*nativeObservation, error) {
	b := partCursor(raw)
	o := &nativeObservation{scan: true}
	var err error
	o.attrs, err = b.attrs(q)
	if err != nil {
		return nil, err
	}
	count, err := b.num()
	// A Snappy COPY encodes at most 64 bytes. Even a compressed page
	// must contain enough input for the two coordinates of every member.
	if err != nil || count > uint64(len(b))*4 {
		return nil, errNativePart
	}
	if q != nil {
		if err = spend(&q.left.MaxMembers, count, "members"); err != nil {
			return nil, err
		}
		if err = q.reserveRead(40 * count); err != nil {
			return nil, err
		}
	}
	o.members = make([]nativePoint, int(count))
	var scratch []byte
	for page := range slices.Chunk(o.members, scanPageMembers) {
		packed, rest, err := consumeBytes(b)
		if err != nil {
			return nil, err
		}
		size, err := snappy.DecodedLen(packed)
		if err != nil || size < 17*len(page) || uint64(size) > 64*uint64(len(packed)) {
			return nil, errNativePart
		}
		if q != nil {
			// Account for strings retained from this page and growth of reusable scratch.
			if err = q.reserveRead(uint64(size + max(0, size-cap(scratch)))); err != nil {
				return nil, err
			}
		}
		scratch, err = snappy.Decode(scratch[:cap(scratch)], packed)
		if err != nil {
			return nil, err
		}
		data := partCursor(scratch)
		for i := range page {
			page[i].x = math.Float64frombits(little.Uint64(data))
			data = data[8:]
		}
		for i := range page {
			page[i].y = math.Float64frombits(little.Uint64(data))
			data = data[8:]
		}
		for i := range page {
			page[i].attrs, err = data.attrs(q)
			if err != nil {
				return nil, err
			}
		}
		if len(data) != 0 {
			return nil, errNativePart
		}
		b = rest
	}
	if len(b) != 0 {
		return nil, errNativePart
	}
	o.finishSizes()
	return o, nil
}
