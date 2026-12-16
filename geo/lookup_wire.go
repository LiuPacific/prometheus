// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"encoding/binary"
	"fmt"
	"math"
	"unicode/utf8"
	"unsafe"

	"google.golang.org/protobuf/encoding/protowire"

	readv1 "github.com/prometheus/prometheus/geo/readpb/v1"
	"github.com/prometheus/prometheus/model/labels"
)

// Fields follow readpb/v1/types.proto. Sizing and emitting walk the same
// borrowed row. A single large geometry, column or string can span any
// number of result pages, without a contiguous marshal buffer or pointers
// into a pinned observation after this call.
type lookupRow struct {
	observation ObservationView
	point       PointView
	kind        readv1.Row_Kind
	evaluation  int64
	count       uint64
}

// Row, size pass, write pass and their fixed field scratch. This is
// independent of the member count. Only the encoded pages accumulate.
const lookupRowScratch = int(unsafe.Sizeof(lookupRow{})) + 2*int(unsafe.Sizeof(lookupWire{})) + 128

func (r *lookupRow) appendTo(out *EncodedResult) error {
	var size lookupWire
	r.encode(&size)
	if 1+protowire.SizeBytes(size.length) > DefaultQueryLimits().MaxBytes-out.size {
		return fmt.Errorf("%w: lookup response", ErrQueryLimit)
	}
	w := lookupWire{out: out}
	if w.message(1, size.length) {
		r.encode(&w)
	}
	return w.err
}

// A nil output is a sizing pass. All v1 tags fit in a single byte.
type lookupWire struct {
	out    *EncodedResult
	length int
	err    error
}

func (w *lookupWire) space(n int) bool {
	if w.err != nil {
		return false
	}
	p := w.out.tail
	if cap(p.data)-len(p.data) < n {
		w.err = w.out.addPage(resultPageBytes)
	}
	return w.err == nil
}

func (w *lookupWire) tagValue(tag byte, v uint64) {
	n := 1 + protowire.SizeVarint(v)
	if w.out == nil {
		w.length += n
	} else if w.space(n) {
		t := w.out.tail
		t.data = protowire.AppendVarint(append(t.data, tag), v)
		w.out.size += n
	}
}

func (w *lookupWire) number(field byte, v uint64) {
	if v != 0 {
		w.tagValue(field<<3, v)
	}
}

func (w *lookupWire) message(field byte, n int) bool {
	if w.out == nil {
		w.length += 1 + protowire.SizeBytes(n)
		return false
	}
	w.tagValue(field<<3|2, uint64(n))
	return w.err == nil
}

func (w *lookupWire) copyBytes(v []byte) {
	for len(v) > 0 && w.space(1) {
		t := w.out.tail
		n := min(len(v), cap(t.data)-len(t.data))
		t.data = append(t.data, v[:n]...)
		w.out.size += n
		v = v[n:]
	}
}

func nonemptySize(n int) int {
	if n == 0 {
		return 0
	}
	return 1 + protowire.SizeBytes(n)
}

func (w *lookupWire) text(field byte, v string, repeated bool) {
	if (repeated || v != "") && w.message(field, len(v)) {
		if !utf8.ValidString(v) {
			w.err = fmt.Errorf("%w: invalid lookup string", ErrQuery)
			return
		}
		w.copyBytes(columnStringBytes(v))
	}
}

// Borrow the native representation of pointer-free elements. Callers
// using this for wire bytes must have checked for a little-endian host.
func nativeVectorBytes[T uint32 | uint64 | float64](v []T) []byte {
	var zero T
	return unsafe.Slice((*byte)(unsafe.Pointer(unsafe.SliceData(v))), int(unsafe.Sizeof(zero))*len(v))
}

// All three packed vector element types have exactly their wire width
// in memory. Use a byte copy on little-endian hosts, as in columnEncoder.
func lookupVector[T uint32 | uint64 | float64](w *lookupWire, field byte, v []T) {
	var zero T
	width := int(unsafe.Sizeof(zero))
	if len(v) == 0 || !w.message(field, width*len(v)) {
		return
	}
	if binary.NativeEndian.Uint16([]byte{1, 0}) == 1 {
		w.copyBytes(nativeVectorBytes(v))
		return
	}
	for _, x := range v {
		if !w.space(width) {
			return
		}
		p := w.out.tail
		switch x := any(x).(type) {
		case float64:
			p.data = binary.LittleEndian.AppendUint64(p.data, math.Float64bits(x))
		case uint64:
			p.data = binary.LittleEndian.AppendUint64(p.data, x)
		case uint32:
			p.data = binary.LittleEndian.AppendUint32(p.data, x)
		}
		w.out.size += width
	}
}

func (w *lookupWire) attrs(field byte, a attributeView) {
	a.visit(func(x nativeAttr) {
		size := 1 + protowire.SizeBytes(8)
		if x.isText {
			size = 1 + protowire.SizeBytes(len(x.text))
		}
		if w.message(field, nonemptySize(len(x.name))+size) {
			w.text(1, x.name, false)
			if x.isText {
				w.text(5, x.text, true)
			} else {
				lookupVector(w, 4, []uint64{x.bits})
			}
		}
	})
}

func (w *lookupWire) column(c *memoryAttributeColumn) {
	n := nonemptySize(len(c.name)) + nonemptySize(4*len(c.positions)) + nonemptySize(8*len(c.present)) + nonemptySize(8*len(c.numbers))
	for _, v := range c.texts {
		n += 1 + protowire.SizeBytes(len(v))
	}
	if !w.message(9, n) {
		return
	}
	w.text(1, c.name, false)
	lookupVector(w, 2, c.positions)
	lookupVector(w, 3, c.present)
	lookupVector(w, 4, c.numbers)
	for _, v := range c.texts {
		w.text(5, v, true)
	}
}

func (r *lookupRow) encode(w *lookupWire) {
	v := &r.observation
	w.number(1, uint64(r.kind))
	v.Labels.Range(func(l labels.Label) {
		if w.message(2, nonemptySize(len(l.Name))+nonemptySize(len(l.Value))) {
			w.text(1, l.Name, false)
			w.text(2, l.Value, false)
		}
	})
	w.number(3, uint64(r.evaluation))
	w.number(4, uint64(v.Time))
	switch r.kind {
	case readv1.Row_COUNT:
		w.number(10, r.count)
	case readv1.Row_POINT:
		w.text(5, v.CRS, false)
		lookupVector(w, 6, []float64{r.point.X})
		lookupVector(w, 7, []float64{r.point.Y})
		w.attrs(8, v.attributeView)
		w.attrs(9, r.point.attributeView)
	case readv1.Row_MULTIPOINT:
		w.text(5, v.CRS, false)
		lookupVector(w, 6, v.columns.x)
		lookupVector(w, 7, v.columns.y)
		w.attrs(8, v.attributeView)
		for i := range v.columns.attrs {
			w.column(&v.columns.attrs[i])
		}
	}
}
