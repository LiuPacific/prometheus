// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"unsafe"

	"github.com/golang/snappy"
)

// Cold tickets originate from published indexes. Their immutable parts are
// available in both durability modes, even after the corresponding WAL is gone.
func (c *chunkDisk) equalColdRecord(n uint64, want Record, budget int) (bool, error) {
	catalog, release := c.pin()
	defer release()
	first := uint64(1)
	for last, err := range catalog.legacy() {
		if err != nil {
			return false, err
		}
		if n >= first && n <= last {
			block, err := openGeoBlock(c.blockPath(first, last), last-first+1)
			if err != nil {
				return false, err
			}
			defer func() { _ = block.close() }()
			dir, err := os.MkdirTemp(filepath.Join(c.dir, "blocks"), ".build-")
			if err != nil {
				return false, err
			}
			defer os.RemoveAll(dir)
			// The file-backed transposition also handles a legacy scan larger
			// than the current instance's entire Head. Its body stays mapped.
			reader := legacyFrames{block: block, first: first, scratchDir: dir}
			defer reader.closeFrame()
			frame, err := reader.read(n)
			if err != nil {
				return false, err
			}
			return compareHistoricalFrame(frame, n, want)
		}
		first = last + 1
	}
	for p, err := range catalog.parts(byLSN, nil) {
		if err != nil {
			return false, err
		}
		if p.Min > n {
			break
		}
		if n > p.Max {
			continue
		}
		v, err := mapChunk(c.partDir(p), p)
		if err != nil {
			return false, err
		}
		i := v.find(n)
		if i < 0 {
			v.close()
			continue
		}
		defer v.close()
		raw, err := v.rawRow(i)
		if err != nil {
			return false, err
		}
		if !bytes.HasPrefix(raw, []byte(nativeRowMagic)) {
			return compareHistoricalFrame(raw, n, want)
		}
		r, err := v.nativeRow(i, true)
		if err != nil {
			return false, err
		}
		if r.time != want.Time || string(r.series) != want.Series {
			return false, errors.New("historical key and row disagree")
		}
		scratch := historyScratch{limit: budget, root: filepath.Join(c.dir, "blocks"), metrics: c.metrics}
		defer scratch.close()
		return v.matchesNativeBody(r, want, &scratch)
	}
	return false, fmt.Errorf("missing historical observation %d", n)
}

func (v *mappedChunk) matchesNativeBody(r nativePartRow, want Record, scratch *historyScratch) (bool, error) {
	if r.kind == opaqueBody {
		return recordMatchesWire(want, r.payload), nil
	}
	data, err := v.geometryBytes(r)
	if err != nil {
		return false, err
	}
	match := coldComparison{want: want.native, wire: canonicalCursor(want.Body)}
	if want.Body != nil {
		match.want = nil
	}
	if match.want == nil && !match.wire.varintField(0x08, uint64(want.Time)) {
		return false, nil
	}
	scan := r.kind == scanBody
	if match.want != nil && match.want.scan != scan {
		return false, nil
	}
	if !scan {
		x, y, attrs, err := v.pointCoordinates(data)
		if err != nil {
			return false, err
		}
		same, err := match.geometry(&attrs, false)
		if !same || err != nil {
			return same, err
		}
		var p *nativePoint
		if match.want != nil {
			p = &match.want.point
		}
		same, err = match.point(p, x, y, &attrs, false)
		return same && len(attrs) == 0, err
	}
	return match.scan(partCursor(data), scratch)
}

func compareHistoricalFrame(frame []byte, n uint64, want Record) (bool, error) {
	key, err := frameKey(frame, n, true)
	if err != nil {
		return false, err
	}
	if key.time != want.Time || string(key.series) != want.Series {
		return false, errors.New("historical key and frame disagree")
	}
	_, rest, err := consumeBytes(frame[frameHeader+16:])
	if err != nil {
		return false, err
	}
	_, body, err := consumeBytes(rest)
	if err != nil {
		return false, err
	}
	return recordMatchesWire(want, body), nil
}

type coldComparison struct {
	want *nativeObservation // The incoming row already owns these immutable fields.
	wire canonicalCursor    // Direct Store.Write can instead supply exact wire bytes.
}

// This borrowed string only lives for a single comparison with the mapped
// extent or decompression page still pinned. Neither side retains it.
func borrowedHistoryText(v []byte) string { return unsafe.String(unsafe.SliceData(v), len(v)) }

func (b *partCursor) borrowAttr() (nativeAttr, error) {
	var a nativeAttr
	name, rest, err := consumeBytes(*b)
	if err != nil || len(rest) == 0 {
		return a, errNativePart
	}
	a.name = borrowedHistoryText(name)
	kind := rest[0]
	*b = rest[1:]
	switch kind {
	case 0:
		if len(*b) < 8 {
			return a, errNativePart
		}
		a.bits = little.Uint64(*b)
		*b = (*b)[8:]
	case 1:
		a.isText = true
		value, rest, err := consumeBytes(*b)
		if err != nil {
			return a, err
		}
		a.text = borrowedHistoryText(value)
		*b = rest
	default:
		return a, errNativePart
	}
	return a, nil
}

func equalColdAttrs(b *partCursor, want []nativeAttr, raw *canonicalCursor, tag byte) (bool, error) {
	count, err := b.num()
	if err != nil || count > uint64(len(*b)/3) {
		return false, errNativePart
	}
	if raw == nil && count != uint64(len(want)) {
		return false, nil
	}
	for i := range count {
		a, err := b.borrowAttr()
		if err != nil {
			return false, err
		}
		if raw != nil {
			if !raw.attr(tag, a) {
				return false, nil
			}
		} else if want[i] != a {
			return false, nil
		}
	}
	return true, nil
}

func (d *coldComparison) geometry(attrs *partCursor, scan bool) (bool, error) {
	if d.want != nil {
		return equalColdAttrs(attrs, d.want.attrs, nil, 0)
	}
	same, err := equalColdAttrs(attrs, nil, &d.wire, 0x12)
	if !same || err != nil {
		return same, err
	}
	tag := byte(0x1a)
	if scan {
		tag = 0x22
	}
	g, ok := d.wire.message(tag)
	if !ok || len(d.wire) != 0 {
		return false, nil
	}
	d.wire = g
	return true, nil
}

func (d *coldComparison) point(want *nativePoint, x, y float64, attrs *partCursor, scan bool) (bool, error) {
	if want != nil {
		if want.x != x || want.y != y {
			return false, nil
		}
		return equalColdAttrs(attrs, want.attrs, nil, 0)
	}
	var p canonicalCursor
	if scan {
		var ok bool
		p, ok = d.wire.message(0x0a)
		if !ok {
			return false, nil
		}
	} else {
		p, d.wire = d.wire, nil
	}
	if !p.fixedField(0x09, math.Float64bits(x)) || !p.fixedField(0x11, math.Float64bits(y)) {
		return false, nil
	}
	same, err := equalColdAttrs(attrs, nil, &p, 0x1a)
	return same && len(p) == 0, err
}

func (d *coldComparison) scan(data partCursor, scratch *historyScratch) (bool, error) {
	same, err := d.geometry(&data, true)
	if !same || err != nil {
		return same, err
	}
	count, err := data.memberCount()
	if err != nil {
		return false, err
	}
	if d.want != nil && count != len(d.want.members) {
		return false, nil
	}
	matched, err := scratch.walkPages(data, count, func(first, size int, page []byte) (bool, error) {
		attrs := partCursor(page[size*16:])
		for j := range size {
			x := math.Float64frombits(little.Uint64(page[8*j:]))
			y := math.Float64frombits(little.Uint64(page[8*(size+j):]))
			var p *nativePoint
			if d.want != nil {
				p = &d.want.members[first+j]
			}
			same, err := d.point(p, x, y, &attrs, true)
			if !same || err != nil {
				return same, err
			}
		}
		if len(attrs) != 0 {
			return false, errNativePart
		}
		return true, nil
	})
	return matched && (d.want != nil || len(d.wire) == 0), err
}

type historyScratch struct {
	limit     int
	root, dir string
	heap      []byte
	metrics   *storeMetrics
}

func (s *historyScratch) close() {
	if s.dir != "" {
		os.RemoveAll(s.dir)
	}
}

func (s *historyScratch) comparePage(packed []byte, members int, compare func([]byte) (bool, error)) (bool, error) {
	size, err := snappy.DecodedLen(packed)
	if err != nil || size < 17*members || uint64(size) > 64*uint64(len(packed)) {
		return false, errNativePart
	}
	var target []byte
	if size <= s.limit {
		if s.heap == nil {
			s.heap = make([]byte, s.limit)
		}
		target = s.heap[:size]
	} else {
		if s.dir == "" {
			s.dir, err = os.MkdirTemp(s.root, ".build-")
			if err != nil {
				return false, err
			}
		}
		m, remove, err := legacyScratch(s.dir, size)
		if err != nil {
			return false, err
		}
		defer remove()
		defer func() { _ = m.Unmap() }()
		if s.metrics != nil {
			s.metrics.historySpill.Add(float64(size))
			defer s.metrics.historySpill.Sub(float64(size))
		}
		target = m
	}
	page, err := snappy.Decode(target, packed)
	if err != nil {
		return false, err
	}
	return compare(page)
}
