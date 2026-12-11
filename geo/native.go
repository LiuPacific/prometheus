// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"
	"unicode/utf8"
	"unsafe"

	"google.golang.org/protobuf/encoding/protowire"
)

// A point has no member-array allocation. A scan owns one ordered array even
// when two members have identical coordinates. Its empty array is significant.
type nativeObservation struct {
	point   nativePoint
	members []nativePoint
	attrs   []nativeAttr
	scan    bool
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
	if o.scan {
		return o.members
	}
	return unsafe.Slice(&o.point, 1)
}

func (r Record) nativeMemberCount() (int, bool) {
	if r.native == nil {
		return 0, false
	}
	return len(r.native.points()), r.native.scan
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
	n := int(unsafe.Sizeof(*o)) + attrsBytes(o.attrs) + cap(o.members)*int(unsafe.Sizeof(nativePoint{}))
	for _, p := range o.points() {
		n += attrsBytes(p.attrs)
	}
	return n
}

func recordsEqual(a, b Record) bool {
	if a.native == nil || a.Body != nil {
		return recordMatchesWire(b, a.Body)
	}
	if b.native == nil || b.Body != nil {
		return recordMatchesWire(a, b.Body)
	}
	x, y := a.native, b.native
	if a.Time != b.Time || x.scan != y.scan || !slices.Equal(x.attrs, y.attrs) {
		return false
	}
	return slices.EqualFunc(x.points(), y.points(), func(l, r nativePoint) bool {
		return l.x == r.x && l.y == r.y && slices.Equal(l.attrs, r.attrs)
	})
}

func nativeFromBody(body []byte) (*nativeObservation, error) {
	_, o, err := parseNative(body, math.MaxInt, nil)
	return o, err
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

// A missing map value or missing oneof is represented provisionally by a
// sentinel and checked after the entire message has merged duplicate fields.
const unsetNativeBits = 1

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

func parseAttr(raw []byte, intern map[string]string, reserve nativeReservation) (nativeAttr, error) {
	var a nativeAttr
	hasValue := false
	for len(raw) > 0 {
		f, err := nextField(&raw)
		if err != nil {
			return a, err
		}
		if f.typ != protowire.BytesType {
			continue
		}
		switch f.num {
		case 1:
			if !utf8.Valid(f.data) {
				return a, errors.New("invalid UTF-8 attribute name")
			}
			if name, ok := intern[string(f.data)]; ok {
				a.name = name
			} else {
				if err := reserve.take(len(f.data)); err != nil {
					return a, err
				}
				a.name = string(f.data)
			}
		case 2:
			value := f.data
			for len(value) > 0 {
				v, err := nextField(&value)
				if err != nil {
					return a, err
				}
				switch {
				case v.num == 1 && v.typ == protowire.Fixed64Type:
					a.bits = v.value
					if a.bits == 1<<63 {
						a.bits = 0
					}
					a.isText = false
					a.text = ""
					hasValue = true
				case v.num == 2 && v.typ == protowire.BytesType:
					if !utf8.Valid(v.data) {
						return a, errors.New("invalid UTF-8 attribute value")
					}
					if err := reserve.take(len(v.data)); err != nil {
						return a, err
					}
					a.text = string(v.data)
					a.isText = true
					a.bits = 0
					hasValue = true
				}
			}
		}
	}
	if !hasValue {
		a.isText = true
		a.bits = unsetNativeBits
	}
	return a, nil
}

func addAttr(attrs []nativeAttr, a nativeAttr, reserve nativeReservation) ([]nativeAttr, error) {
	// Small attribute sets stay in order during decode. Larger sets use a
	// stable sort once at the end to bound worst-case work on unordered keys.
	pos := len(attrs)
	if pos < 16 {
		i, ok := slices.BinarySearchFunc(attrs, a.name, func(v nativeAttr, name string) int { return strings.Compare(v.name, name) })
		if ok {
			attrs[i] = a
			return attrs, nil
		}
		pos = i
	}
	attrs, err := growNative(attrs, reserve)
	if err != nil {
		return nil, err
	}
	return slices.Insert(attrs, pos, a), nil
}

func normalizeAttrs(attrs []nativeAttr) []nativeAttr {
	if len(attrs) <= 16 {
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

func parseNativePoint(raw []byte, p *nativePoint, intern map[string]string, reserve nativeReservation) error {
	for len(raw) > 0 {
		f, err := nextField(&raw)
		if err != nil {
			return err
		}
		switch {
		case (f.num == 1 || f.num == 2) && f.typ == protowire.Fixed64Type:
			v := math.Float64frombits(f.value)
			if v == 0 {
				v = 0
			}
			if f.num == 1 {
				p.x = v
			} else {
				p.y = v
			}
		case f.num == 3 && f.typ == protowire.BytesType:
			a, err := parseAttr(f.data, intern, reserve)
			if err != nil {
				return err
			}
			p.attrs, err = addAttr(p.attrs, a, reserve)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

func emptyNativePoint() nativePoint { return nativePoint{x: math.NaN(), y: math.NaN()} }

func parseNative(raw []byte, maxMembers int, layout *nativeLayout) (int64, *nativeObservation, error) {
	return parseNativeBudget(raw, maxMembers, layout, nil)
}

func parseNativeBudget(raw []byte, maxMembers int, layout *nativeLayout, reserve nativeReservation) (int64, *nativeObservation, error) {
	if err := reserve.take(int(unsafe.Sizeof(nativeObservation{}))); err != nil {
		return 0, nil, err
	}
	o := new(nativeObservation)
	var of, pf map[string]string
	if layout != nil {
		of, pf = layout.observation, layout.point
	}
	var ts int64
	var hasTime, hasGeometry bool
	count := 0
	for len(raw) > 0 {
		f, err := nextField(&raw)
		if err != nil {
			return 0, nil, err
		}
		switch {
		case f.num == 1 && f.typ == protowire.VarintType:
			ts = int64(f.value)
			hasTime = true
		case f.num == 2 && f.typ == protowire.BytesType:
			a, err := parseAttr(f.data, of, reserve)
			if err != nil {
				return 0, nil, err
			}
			o.attrs, err = addAttr(o.attrs, a, reserve)
			if err != nil {
				return 0, nil, err
			}
		case f.num == 3 && f.typ == protowire.BytesType:
			if !hasGeometry || o.scan {
				o.point = emptyNativePoint()
				o.members = nil
			}
			hasGeometry = true
			o.scan = false
			if err := parseNativePoint(f.data, &o.point, pf, reserve); err != nil {
				return 0, nil, err
			}
		case f.num == 4 && f.typ == protowire.BytesType:
			if !hasGeometry || !o.scan {
				o.point = nativePoint{}
				o.members = nil
			}
			hasGeometry = true
			o.scan = true
			scan := f.data
			for len(scan) > 0 {
				m, err := nextField(&scan)
				if err != nil {
					return 0, nil, err
				}
				if m.num != 1 || m.typ != protowire.BytesType {
					continue
				}
				count++
				if count > maxMembers {
					return 0, nil, ErrTooLarge
				}
				p := emptyNativePoint()
				if err := parseNativePoint(m.data, &p, pf, reserve); err != nil {
					return 0, nil, err
				}
				o.members, err = growNative(o.members, reserve)
				if err != nil {
					return 0, nil, err
				}
				o.members = append(o.members, p)
			}
		}
	}
	if !hasTime {
		return 0, nil, errors.New("missing observation timestamp_ms")
	}
	if !hasGeometry {
		return 0, nil, errors.New("missing geometry")
	}
	o.attrs = normalizeAttrs(o.attrs)
	points := o.points()
	for i := range points {
		p := &points[i]
		p.attrs = normalizeAttrs(p.attrs)
		if math.IsNaN(p.x) || math.IsInf(p.x, 0) || math.IsNaN(p.y) || math.IsInf(p.y, 0) {
			return 0, nil, errors.New("point requires finite x and y")
		}
	}
	o.finishSizes()
	return ts, o, nil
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

func (o *nativeObservation) validate(schema MetricSchema) error {
	if o.scan != (schema.Geometry == "multipoint") {
		return fmt.Errorf("observation shape conflicts with declared %s", schema.Geometry)
	}
	if err := validateNativeAttrs(o.attrs, schema.ObservationAttributes, true); err != nil {
		return err
	}
	for _, p := range o.points() {
		if err := validateNativeAttrs(p.attrs, schema.PointAttributes, false); err != nil {
			return err
		}
	}
	return nil
}

func wireStringField(dst []byte, tag protowire.Number, value string) []byte {
	dst = protowire.AppendTag(dst, tag, protowire.BytesType)
	return protowire.AppendString(dst, value)
}

func sizedWireHeader(dst []byte, tag protowire.Number, size int) []byte {
	dst = protowire.AppendTag(dst, tag, protowire.BytesType)
	return protowire.AppendVarint(dst, uint64(size))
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

func appendWireAttrs(dst []byte, tag protowire.Number, attrs []nativeAttr) []byte {
	for _, a := range attrs {
		dst = sizedWireHeader(dst, tag, a.wireEntrySize())
		dst = wireStringField(dst, 1, a.name)
		dst = sizedWireHeader(dst, 2, a.wireValueSize())
		if a.isText {
			dst = wireStringField(dst, 2, a.text)
		} else {
			dst = protowire.AppendTag(dst, 1, protowire.Fixed64Type)
			dst = protowire.AppendFixed64(dst, a.bits)
		}
	}
	return dst
}

func (p *nativePoint) wireSize() int { return 18 + wireAttrsSize(p.attrs) }

func (p *nativePoint) appendWire(dst []byte) []byte {
	dst = protowire.AppendTag(dst, 1, protowire.Fixed64Type)
	dst = protowire.AppendFixed64(dst, math.Float64bits(p.x))
	dst = protowire.AppendTag(dst, 2, protowire.Fixed64Type)
	dst = protowire.AppendFixed64(dst, math.Float64bits(p.y))
	return appendWireAttrs(dst, 3, p.attrs)
}

func (o *nativeObservation) geometrySize() int {
	if !o.scan {
		return o.point.wireSize()
	}
	size := 0
	for i := range o.members {
		size += 1 + protowire.SizeBytes(o.members[i].wireSize())
	}
	return size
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
	if r.Body != nil || r.native == nil {
		return len(r.Body)
	}
	fields := r.native.wireFieldsBytes
	if fields == 0 {
		fields = r.native.measureWireFields()
	}
	return protowire.SizeVarint(uint64(r.Time)) + fields
}

// recordBody reconstructs the 011 deterministic encoding only at a wire/WAL
// boundary. A memory write and a resident query both use the native fields.
func recordBody(r Record) ([]byte, error) {
	if r.Body != nil || r.native == nil {
		return r.Body, nil
	}
	return r.appendNativeBody(make([]byte, 0, r.wireBodySize())), nil
}

func (r Record) appendNativeBody(dst []byte) []byte {
	o := r.native
	dst = protowire.AppendTag(dst, 1, protowire.VarintType)
	dst = protowire.AppendVarint(dst, uint64(r.Time))
	dst = appendWireAttrs(dst, 2, o.attrs)
	if !o.scan {
		dst = sizedWireHeader(dst, 3, o.point.wireSize())
		return o.point.appendWire(dst)
	}
	dst = sizedWireHeader(dst, 4, o.geometrySize())
	for i := range o.members {
		p := &o.members[i]
		dst = sizedWireHeader(dst, 1, p.wireSize())
		dst = p.appendWire(dst)
	}
	return dst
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
