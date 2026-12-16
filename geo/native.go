// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"unsafe"

	"google.golang.org/protobuf/encoding/protowire"
)

// A Point borrows a slot in an immutable page or owns a single scalar.
// Variable-width records own their columns. Only MultiPoint sets scan.
// A line or area carries its own explicit type and boundaries in columns.shape.
type nativeObservation struct {
	point     nativePoint
	pointPage *memoryPage
	pointSlot uint32
	scan      bool
	// A transient reference to an already published identity. Only the
	// intake path sets it. The queue takes it before publishing the page.
	known   *seriesSummary
	columns *memberColumns
	attrs   []nativeAttr
	// Fixed before publication. The wire prefix for the timestamp is supplied by Record.
	retainedBytes, wireFieldsBytes int
}

type nativePoint struct {
	x, y  float64
	attrs []nativeAttr
}

// Names are interned against the schema generation at ingestion. Attribute
// arrays are sorted and only contain present fields. bits preserves NaN payloads.
type nativeAttr struct {
	name, text string
	bits       uint64
	isText     bool
}

func (o *nativeObservation) points() []nativePoint {
	if o.pointPage != nil {
		return []nativePoint{o.memberAt(0, nil)}
	}
	if o.columns != nil {
		out := make([]nativePoint, o.memberCount())
		for i := range out {
			out[i] = o.memberAt(i, nil)
		}
		return out
	}
	return unsafe.Slice(&o.point, 1)
}

func (r Record) nativeMemberCount() (int, bool) {
	if r.native == nil {
		return 0, false
	}
	return r.native.memberCount(), r.native.scan
}

func attrsBytes(a []nativeAttr) int {
	n := cap(a) * int(unsafe.Sizeof(nativeAttr{}))
	for _, v := range a {
		n += len(v.name) + len(v.text)
	}
	return n
}

func (r Record) nativeBytes() int {
	o := r.native
	if o == nil {
		return 0
	}
	if o.retainedBytes != 0 {
		return o.retainedBytes
	}
	return o.measureResident()
}

func (o *nativeObservation) measureResident() int {
	n := int(unsafe.Sizeof(*o)) + attrsBytes(o.attrs)
	if o.columns != nil {
		return n + o.columns.resident()
	}
	for _, p := range o.points() {
		n += attrsBytes(p.attrs)
	}
	return n
}

func recordsEqual(a, b Record) bool {
	if a.native == nil || b.native == nil {
		return false
	}
	x, y := a.native.expandedPoint(), b.native.expandedPoint()
	if a.Time != b.Time || x.bodyKind() != y.bodyKind() || !sameTopology(x.topology(), y.topology()) || !slices.Equal(x.attrs, y.attrs) {
		return false
	}
	if x.memberCount() != y.memberCount() {
		return false
	}
	var sx, sy []nativeAttr
	for i := range x.memberCount() {
		l, r := x.memberAt(i, sx), y.memberAt(i, sy)
		if l.x != r.x || l.y != r.y || !slices.Equal(l.attrs, r.attrs) {
			return false
		}
		if x.columns != nil {
			sx = l.attrs
		}
		if y.columns != nil {
			sy = r.attrs
		}
	}
	return true
}

// A field carries either a scalar, or a borrowed view of a length-delimited
// payload. Unknown wire fields (including groups) are skipped as a unit.
type nativeField struct {
	num   protowire.Number
	typ   protowire.Type
	value uint64
	data  []byte
}

func nextField(raw *[]byte) (nativeField, error) {
	b := *raw
	num, typ, tag := protowire.ConsumeTag(b)
	var f nativeField
	if tag < 0 {
		return f, protowire.ParseError(tag)
	}
	if num > protowire.MaxValidNumber {
		return f, errors.New("invalid protobuf field number")
	}
	f.num, f.typ = num, typ
	b = b[tag:]
	var n int
	switch typ {
	case protowire.VarintType:
		f.value, n = protowire.ConsumeVarint(b)
	case protowire.Fixed64Type:
		f.value, n = protowire.ConsumeFixed64(b)
	case protowire.BytesType:
		f.data, n = protowire.ConsumeBytes(b)
	default:
		n = protowire.ConsumeFieldValue(num, typ, b)
	}
	if n < 0 {
		return f, protowire.ParseError(n)
	}
	*raw = b[n:]
	return f, nil
}

type nativeLayout struct {
	observation, point map[string]string
}

func internFields(fields map[string]string) map[string]string {
	intern := make(map[string]string, len(fields)+1)
	for name := range fields {
		intern[name] = name
	}
	return intern
}

type nativeReservation func(int) error

func (reserve nativeReservation) take(n int) error {
	if reserve == nil || n == 0 {
		return nil
	}
	return reserve(n)
}

// Growing explicitly allows the receiver to reserve backing storage before
// allocating, including the transient old allocation during a resize.
func growNative[T any](values []T, reserve nativeReservation) ([]T, error) {
	if len(values) < cap(values) {
		return values, nil
	}
	size := max(1, 2*cap(values))
	if cap(values) > 1024 {
		size = cap(values) + cap(values)/4
	}
	var v T
	if err := reserve.take(size * int(unsafe.Sizeof(v))); err != nil {
		return nil, err
	}
	out := make([]T, len(values), size)
	copy(out, values)
	_ = reserve.take(-cap(values) * int(unsafe.Sizeof(v)))
	return out, nil
}

func normalizeAttrs(attrs []nativeAttr) []nativeAttr {
	if len(attrs) <= 1 {
		return attrs
	}
	slices.SortStableFunc(attrs, func(a, b nativeAttr) int { return strings.Compare(a.name, b.name) })
	n := 0
	for i := range attrs {
		if i+1 < len(attrs) && attrs[i].name == attrs[i+1].name {
			continue
		}
		attrs[n] = attrs[i]
		n++
	}
	clear(attrs[n:])
	return attrs[:n]
}

func validateNativeAttrs(attrs []nativeAttr, fields map[string]string, observation bool) error {
	for i := range attrs {
		a := &attrs[i]
		expected := fields[a.name]
		if observation && a.name == "crs" {
			expected = "string"
		}
		if (a.isText && (a.bits != 0 || expected != "string")) || (!a.isText && expected != "float64") {
			return fmt.Errorf("undeclared or incorrectly typed attribute %q", a.name)
		}
	}
	return nil
}

func (a nativeAttr) wireValueSize() int {
	if a.isText {
		return 1 + protowire.SizeBytes(len(a.text))
	}
	return 9
}

func (a nativeAttr) wireEntrySize() int {
	return 2 + protowire.SizeBytes(len(a.name)) + protowire.SizeBytes(a.wireValueSize())
}

func wireAttrsSize(attrs []nativeAttr) int {
	size := 0
	for _, a := range attrs {
		size += 1 + protowire.SizeBytes(a.wireEntrySize())
	}
	return size
}

func (p *nativePoint) wireSize() int { return 18 + wireAttrsSize(p.attrs) }

func (o *nativeObservation) geometrySize() int {
	if o.columns == nil {
		return o.point.wireSize()
	}
	return o.columns.wireGeometrySize()
}

func (o *nativeObservation) measureWireFields() int {
	return 2 + wireAttrsSize(o.attrs) + protowire.SizeBytes(o.geometrySize())
}

// finishSizes runs while the row still belongs exclusively to the decoder.
func (o *nativeObservation) finishSizes() {
	o.retainedBytes = o.measureResident()
	o.wireFieldsBytes = o.measureWireFields()
}

func (r Record) wireBodySize() int {
	fields := r.native.wireFieldsBytes
	if fields == 0 {
		fields = r.native.measureWireFields()
	}
	return protowire.SizeVarint(uint64(r.Time)) + fields
}

func findNativeAttr(attrs []nativeAttr, name string) (*nativeAttr, bool) {
	// A small member often stores its queried field first. Avoid a binary
	// search and copying comparator arguments when it already matches.
	if len(attrs) > 0 && attrs[0].name == name {
		return &attrs[0], true
	}
	i, ok := sort.Find(len(attrs), func(i int) int { return strings.Compare(name, attrs[i].name) })
	if !ok {
		return nil, false
	}
	return &attrs[i], true
}
