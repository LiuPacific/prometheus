// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bytes"
	"encoding/binary"
	"math"
)

// Equalities against an older wire body require the actual canonical bytes.
// Read its tags and minimal varints in order without allocating map entries,
// copying string values, or re-encoding the incoming observation.
type canonicalCursor []byte

func (b *canonicalCursor) tag(tag byte) bool {
	if len(*b) == 0 || (*b)[0] != tag {
		return false
	}
	*b = (*b)[1:]
	return true
}

func (b *canonicalCursor) number() (uint64, bool) {
	n, k := binary.Uvarint(*b)
	if k <= 0 || k > 1 && (*b)[k-1] == 0 {
		return 0, false
	}
	*b = (*b)[k:]
	return n, true
}

func (b *canonicalCursor) varintField(tag byte, want uint64) bool {
	if !b.tag(tag) {
		return false
	}
	v, ok := b.number()
	return ok && v == want
}

func (b *canonicalCursor) fixedField(tag byte, want uint64) bool {
	if !b.tag(tag) || len(*b) < 8 || little.Uint64(*b) != want {
		return false
	}
	*b = (*b)[8:]
	return true
}

func (b *canonicalCursor) message(tag byte) (canonicalCursor, bool) {
	if !b.tag(tag) {
		return nil, false
	}
	n, ok := b.number()
	if !ok || n > uint64(len(*b)) {
		return nil, false
	}
	value := (*b)[:n]
	*b = (*b)[n:]
	return value, true
}

func (b *canonicalCursor) attr(tag byte, a nativeAttr) bool {
	entry, ok := b.message(tag)
	if !ok {
		return false
	}
	name, ok := entry.message(0x0a)
	if !ok || string(name) != a.name {
		return false
	}
	value, ok := entry.message(0x12)
	if !ok || len(entry) != 0 {
		return false
	}
	if a.isText {
		text, ok := value.message(0x12)
		return ok && string(text) == a.text && len(value) == 0
	}
	return value.fixedField(0x09, a.bits) && len(value) == 0
}

func (b *canonicalCursor) attributes(tag byte, attrs []nativeAttr) bool {
	for _, a := range attrs {
		if !b.attr(tag, a) {
			return false
		}
	}
	return true
}

func recordMatchesWire(r Record, raw []byte) bool {
	if r.native == nil || r.Body != nil {
		return bytes.Equal(r.Body, raw)
	}
	if len(raw) != r.wireBodySize() {
		return false
	}
	b := canonicalCursor(raw)
	o := r.native
	if !b.varintField(0x08, uint64(r.Time)) || !b.attributes(0x12, o.attrs) {
		return false
	}
	tag := byte(0x1a)
	if o.scan {
		tag = 0x22
	}
	g, ok := b.message(tag)
	if !ok || len(b) != 0 {
		return false
	}
	for _, p := range o.points() {
		var member canonicalCursor
		if o.scan {
			member, ok = g.message(0x0a)
			if !ok {
				return false
			}
		} else {
			member, g = g, nil
		}
		if !member.fixedField(0x09, math.Float64bits(p.x)) || !member.fixedField(0x11, math.Float64bits(p.y)) || !member.attributes(0x1a, p.attrs) || len(member) != 0 {
			return false
		}
	}
	return len(g) == 0
}
