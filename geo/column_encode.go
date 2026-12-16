// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"math"
	"math/bits"
	"slices"
	"sync"
	"unsafe"

	"github.com/golang/snappy"
	"google.golang.org/protobuf/encoding/protowire"
)

// Shared column payload for Geo WAL frames and packed disk pages. The row order is the
// LSN order supplied by the caller. A column is identified by scope, name and
// type. Different metrics may share a physical column without sharing a schema.
const (
	columnCRS byte = iota
	columnX
	columnY
	columnObservation
	columnMember
	columnText    byte = 8
	columnPacked  byte = 16
	columnDelta   byte = 32
	columnDecimal byte = 64
	columnFixed   byte = 128
	columnMagic        = "CP32"
)

var errColumnPage = errors.New("invalid Geo column page")

// A source borrows either one row attribute, one packed Point value, or a
// whole column (index = -1). No span outlives the encoding call.
type columnSource struct {
	base  int
	index int
	attr  *nativeAttr
	col   *memoryAttributeColumn
}

type columnKey struct {
	kind byte
	name string
}

type pageColumn struct {
	columnKey
	count, size, spans int
	sources            []columnSource
}

func (c *pageColumn) add(s columnSource) {
	c.spans++
	switch {
	case s.attr != nil:
		c.count++
		c.size += len(s.attr.text)
	case s.index >= 0:
		c.count++
		if s.col.isText {
			c.size += len(s.col.texts[s.index])
		}
	case s.col.isText:
		c.count += len(s.col.texts)
		for _, v := range s.col.texts {
			c.size += len(v)
		}
	default:
		c.count += len(s.col.numbers)
	}
}

// Small schemas avoid a map allocation. Wide schemas index field identities
// and collect spans in one more pass, avoiding rows × all field names scans.
const linearColumnLimit = 8

type columnPlan struct {
	rows          []Record
	members       int
	topologyBytes int
	delta         bool
	fields        []pageColumn
	lookup        map[columnKey]int
}

func (p *columnPlan) field(key columnKey) *pageColumn {
	if p.lookup == nil {
		for i := range p.fields {
			if p.fields[i].columnKey == key {
				return &p.fields[i]
			}
		}
		if len(p.fields) == linearColumnLimit {
			p.lookup = make(map[columnKey]int, 2*linearColumnLimit)
			for i := range p.fields {
				p.lookup[p.fields[i].columnKey] = i
			}
		}
	} else if i, ok := p.lookup[key]; ok {
		return &p.fields[i]
	}
	n := len(p.fields)
	if p.lookup != nil {
		p.lookup[key] = n
	}
	p.fields = append(p.fields, pageColumn{columnKey: key})
	return &p.fields[n]
}

func (p *columnPlan) length(kind byte) int {
	switch kind & 7 {
	case columnX, columnY, columnMember:
		return p.members
	}
	return len(p.rows)
}

func (p *columnPlan) measure(rows []Record) (int, error) {
	if len(rows) == 0 || len(rows) > math.MaxUint32 {
		return 0, errColumnPage
	}
	p.rows = rows
	p.delta = true
	prev := rows[0].Time
	for i := range rows {
		r := &rows[i]
		if (r.Time > prev && r.Time-prev < 0) || (r.Time < prev && r.Time-prev > 0) {
			p.delta = false
		}
		prev = r.Time
		if r.CRS != "" {
			c := p.field(columnKey{kind: columnCRS | columnText})
			c.count++
			c.size += len(r.CRS)
		}
		o := r.native
		if o == nil || o.scan != (o.columns != nil && o.columns.shape == nil) {
			return 0, errColumnPage
		}
		n := o.memberCount()
		if n > math.MaxUint32-p.members {
			return 0, errColumnPage
		}
		p.members += n
		if t := o.topology(); t != nil {
			if !t.valid(n) || len(o.columns.attrs) != 0 || len(t.data) > math.MaxUint32-p.topologyBytes {
				return 0, errColumnPage
			}
			p.topologyBytes += len(t.data)
		}
		if m := o.columns; m != nil && (len(m.x) != m.len() || len(m.y) != m.len()) {
			return 0, errColumnPage
		}
		if pg := o.pointPage; pg != nil && (o.columns != nil || int(o.pointSlot) >= len(pg.x) || len(pg.x) != len(pg.y)) {
			return 0, errColumnPage
		}
	}
	if p.members > 0 {
		p.field(columnKey{kind: columnX}).count = p.members
		p.field(columnKey{kind: columnY}).count = p.members
	}
	visitAttributeSpans(rows, func(key columnKey, s columnSource) { p.field(key).add(s) })
	size := 24 + 25*len(rows)
	if p.topologyBytes > 0 {
		size += 4*(len(rows)+2) + p.topologyBytes
	}
	for i := range p.fields {
		c := &p.fields[i]
		length := p.length(c.kind)
		if c.count <= 0 || c.count > length || len(c.name) > math.MaxUint32 {
			return 0, errColumnPage
		}
		if c.kind&columnText != 0 {
			size += 4 * (c.count + 1)
		} else {
			c.size = 8 * c.count
		}
		if c.size > math.MaxUint32 {
			return 0, errColumnPage
		}
		if c.count < length {
			size += min(4*c.count, (length+7)/8)
		}
		size += 25 + len(c.name) + c.size
	}
	return size, nil
}

// A whole, ordered Point page can be encoded from its original packed values.
// After queue reordering, deduplication or a frame cut use the individual
// source slots. Two columns may have the same name but different types.
func completePointPage(rows []Record, pg *memoryPage) bool {
	if len(rows) < len(pg.x) {
		return false
	}
	for j := range pg.x {
		o := rows[j].native
		if o == nil || o.pointPage != pg || int(o.pointSlot) != j {
			return false
		}
	}
	return true
}

type visitColumnSpan func(columnKey, columnSource)

func visitAttributeSpans(rows []Record, visit visitColumnSpan) {
	base := 0
	for i := 0; i < len(rows); i++ {
		o := rows[i].native
		if o == nil {
			continue
		}
		if pg := o.pointPage; pg != nil {
			slot := int(o.pointSlot)
			n := 1
			if slot == 0 && completePointPage(rows[i:], pg) {
				slot = -1
				n = len(pg.x)
			}
			visitMemorySpans(columnObservation, i, pg.observation, slot, visit)
			visitMemorySpans(columnMember, base, pg.point, slot, visit)
			base += n
			i += n - 1
			continue
		}
		visitScalarSpans(columnObservation, i, o.attrs, visit)
		if m := o.columns; m != nil {
			visitMemorySpans(columnMember, base, m.attrs, -1, visit)
		} else {
			for j, point := range o.points() {
				visitScalarSpans(columnMember, base+j, point.attrs, visit)
			}
		}
		base += o.memberCount()
	}
}

func visitScalarSpans(kind byte, base int, attrs []nativeAttr, visit visitColumnSpan) {
	for j := range attrs {
		a := &attrs[j]
		key := columnKey{kind, a.name}
		if a.isText {
			key.kind |= columnText
		}
		visit(key, columnSource{base: base, attr: a})
	}
}

func visitMemorySpans(kind byte, base int, cols []memoryAttributeColumn, slot int, visit visitColumnSpan) {
	for j := range cols {
		c := &cols[j]
		if len(c.numbers)+len(c.texts) == 0 {
			continue
		}
		k := -1
		if slot >= 0 {
			var ok bool
			k, ok = c.lookup(uint32(slot))
			if !ok {
				continue
			}
		}
		key := columnKey{kind, c.name}
		if c.isText {
			key.kind |= columnText
		}
		visit(key, columnSource{base: base, index: k, col: c})
	}
}

func (p *columnPlan) indexSpans() {
	if p.lookup == nil {
		return
	}
	total := 0
	for i := range p.fields {
		total += p.fields[i].spans
	}
	all := make([]columnSource, total)
	for i := range p.fields {
		c := &p.fields[i]
		c.sources = all[:0:c.spans]
		all = all[c.spans:]
	}
	visitAttributeSpans(p.rows, func(key columnKey, s columnSource) {
		c := &p.fields[p.lookup[key]]
		c.sources = append(c.sources, s)
	})
}

func columnRowsSize(rows []Record) (int, error) {
	scratch := columnScratches.Get().(*columnScratch)
	defer scratch.release()
	p := columnPlan{fields: scratch.fields[:0]}
	return p.measure(rows)
}

func writeWALColumns(w io.Writer, rows []Record) error { return writeColumnPage(w, rows, false) }

func writeDiskColumns(w io.Writer, rows []Record) error { return writeColumnPage(w, rows, true) }

func encodeColumnRows(dst []byte, rows []Record) ([]byte, error) {
	buf := bytes.NewBuffer(dst)
	err := writeWALColumns(buf, rows)
	return buf.Bytes(), err
}

func encodeDiskColumns(dst []byte, rows []Record) ([]byte, error) {
	buf := bytes.NewBuffer(dst)
	err := writeDiskColumns(buf, rows)
	return buf.Bytes(), err
}

// A pooled encoder owns bounded byte scratch and a small field table.
// Never retain references to observation data or file mappings in the pool.
type columnScratch struct {
	fields      [linearColumnLimit]pageColumn
	block       [4096]byte
	raw, packed []byte
}

var columnScratches = sync.Pool{New: func() any { return new(columnScratch) }}

func (s *columnScratch) release() {
	clear(s.fields[:])
	columnScratches.Put(s)
}

func writeColumnPage(w io.Writer, rows []Record, disk bool) error {
	scratch := columnScratches.Get().(*columnScratch)
	defer scratch.release()
	p := columnPlan{fields: scratch.fields[:0]}
	if _, err := p.measure(rows); err != nil {
		return err
	}
	p.indexSpans()
	slices.SortFunc(p.fields, func(a, b pageColumn) int {
		if d := cmp.Compare(a.kind&7, b.kind&7); d != 0 {
			return d
		}
		if d := cmp.Compare(a.name, b.name); d != 0 {
			return d
		}
		return cmp.Compare(a.kind, b.kind)
	})
	e := columnEncoder{columnScratch: scratch, plan: &p, out: w, disk: disk}
	if err := e.header(); err != nil {
		return err
	}
	for i := range p.fields {
		if err := e.writeColumn(&p.fields[i]); err != nil {
			return err
		}
	}
	return e.err
}

type columnEncoder struct {
	*columnScratch
	plan        *columnPlan
	out         io.Writer
	disk        bool
	err         error
	buf         []byte
	crc         uint32
	hash, write bool
}

// These byte views are used synchronously for checksum and Write only.
func columnStringBytes(s string) []byte { return unsafe.Slice(unsafe.StringData(s), len(s)) }

func (e *columnEncoder) begin(write, hash bool) {
	e.buf = e.block[:0]
	e.crc, e.write, e.hash = 0, write, hash
}

func (e *columnEncoder) emit(b []byte) {
	for len(b) > 0 && e.err == nil {
		chunk := b[:min(len(b), 64<<10)]
		if e.hash {
			e.crc = crc32.Update(e.crc, checksums, chunk)
		}
		if e.write {
			n, err := e.out.Write(chunk)
			if err == nil && n != len(chunk) {
				err = io.ErrShortWrite
			}
			e.err = err
		} else if !e.hash {
			e.err = errColumnPage
		}
		b = b[len(chunk):]
	}
}

func (e *columnEncoder) flush() {
	e.emit(e.buf)
	e.buf = e.buf[:0]
}

func (e *columnEncoder) octet(b byte) {
	if len(e.buf) == cap(e.buf) {
		e.flush()
	}
	e.buf = append(e.buf, b)
}

func (e *columnEncoder) word(v uint32) {
	if cap(e.buf)-len(e.buf) < 4 {
		e.flush()
	}
	e.buf = little.AppendUint32(e.buf, v)
}

func (e *columnEncoder) number(v uint64) {
	if cap(e.buf)-len(e.buf) < 8 {
		e.flush()
	}
	e.buf = little.AppendUint64(e.buf, v)
}

func (e *columnEncoder) bytes(b []byte) {
	if len(b) > cap(e.buf)-len(e.buf) {
		e.flush()
	}
	if len(b) > cap(e.buf) {
		e.emit(b)
		return
	}
	e.buf = append(e.buf, b...)
}

func (e *columnEncoder) finishChecksum() {
	e.crc = crc32.Update(e.crc, checksums, e.buf)
	e.hash = false
	e.word(e.crc)
	e.flush()
}

// A slice of an existing Point page may not carry a cached wire length.
// Compute its logical charge from the selected column slots only.
func columnWireSize(r Record) int {
	o := r.native
	if o == nil || o.pointPage == nil || o.wireFieldsBytes != 0 {
		return r.wireBodySize()
	}
	fields := func(cols []memoryAttributeColumn) int {
		n := 0
		for i := range cols {
			if a, ok := cols[i].at(o.pointSlot); ok {
				n += 1 + protowire.SizeBytes(a.wireEntrySize())
			}
		}
		return n
	}
	return protowire.SizeVarint(uint64(r.Time)) + 2 + fields(o.pointPage.observation) + protowire.SizeBytes(18+fields(o.pointPage.point))
}

func (e *columnEncoder) header() error {
	p := e.plan
	delta := e.disk && p.delta
	var flags uint32
	if delta {
		flags = uint32(columnDelta)
	}
	// Only disk pages have a bounded row count. Reuse the same scratch
	// used for value columns, and never change the WAL's seekable header.
	var body []byte
	if n := len(p.rows); e.disk && n >= 16 && n <= maxDiskPageRows {
		size := 4 + 25*n
		if cap(e.raw) < size {
			e.raw = make([]byte, 0, size)
		}
		e.begin(false, false)
		e.buf = e.raw[:0:size]
		if err := e.headerBody(delta); err != nil {
			return err
		}
		if len(e.buf) != size {
			return errColumnPage
		}
		body = e.buf
		e.packed = snappy.Encode(e.packed[:cap(e.packed)], body)
		if len(e.packed)+4 < len(body) {
			body = e.packed
			flags |= uint32(columnPacked)
		}
	}
	e.begin(true, true)
	e.bytes(columnStringBytes(columnMagic))
	e.word(uint32(len(p.rows)))
	e.word(uint32(len(p.fields)))
	if p.topologyBytes > 0 {
		flags |= 1 << 8
	}
	e.word(flags)
	if body == nil {
		if err := e.headerBody(delta); err != nil {
			return err
		}
	} else {
		if flags&uint32(columnPacked) != 0 {
			e.word(uint32(len(body)))
		}
		e.bytes(body)
	}
	e.finishChecksum()
	if p.topologyBytes > 0 {
		e.writeTopology()
	}
	return e.err
}

func (e *columnEncoder) headerBody(delta bool) error {
	p := e.plan
	for _, r := range p.rows {
		e.number(r.SeriesID)
	}
	var prev int64
	for _, r := range p.rows {
		ts := r.Time
		if delta {
			ts -= prev
		}
		e.number(uint64(ts))
		prev = r.Time
	}
	for _, r := range p.rows {
		size := columnWireSize(r)
		if size > math.MaxUint32 {
			return errColumnPage
		}
		e.word(uint32(size))
	}
	for _, r := range p.rows {
		e.octet(r.native.bodyKind())
	}
	e.word(0)
	members := uint32(0)
	for _, r := range p.rows {
		members += uint32(r.native.memberCount())
		e.word(members)
	}
	return e.err
}

const (
	columnDataPass = iota
	columnOffsetPass
	columnPositionPass
)

type columnPass struct {
	e         *columnEncoder
	mode      int
	offset    uint32
	indexed   bool
	byteIndex int
	mask      byte
}

func (p *columnPass) position(pos int) {
	if p.indexed {
		p.e.word(uint32(pos))
		return
	}
	for p.byteIndex < pos/8 {
		p.e.octet(p.mask)
		p.mask = 0
		p.byteIndex++
	}
	p.mask |= 1 << (pos % 8)
}

func (p *columnPass) text(pos int, b []byte) {
	switch p.mode {
	case columnPositionPass:
		p.position(pos)
	case columnOffsetPass:
		p.offset += uint32(len(b))
		p.e.word(p.offset)
	case columnDataPass:
		p.e.bytes(b)
	}
}

func (p *columnPass) span(s columnSource) {
	if p.mode == columnPositionPass {
		if s.attr != nil || s.index >= 0 {
			p.position(s.base)
			return
		}
		switch {
		case len(s.col.positions) > 0:
			for _, j := range s.col.positions {
				p.position(s.base + int(j))
			}
		case len(s.col.present) > 0:
			for j, w := range s.col.present {
				for w != 0 {
					p.position(s.base + 64*j + bits.TrailingZeros64(w))
					w &= w - 1
				}
			}
		default:
			for j := range len(s.col.numbers) + len(s.col.texts) {
				p.position(s.base + j)
			}
		}
		return
	}
	switch {
	case s.attr != nil:
		if s.attr.isText {
			p.text(s.base, columnStringBytes(s.attr.text))
		} else {
			p.e.number(s.attr.bits)
		}
	case s.index >= 0:
		if s.col.isText {
			p.text(s.base, columnStringBytes(s.col.texts[s.index]))
		} else {
			p.e.number(s.col.numbers[s.index])
		}
	case s.col.isText:
		for _, v := range s.col.texts {
			p.text(s.base, columnStringBytes(v))
		}
	default:
		emitColumnNumbers(p.e, s.col.numbers)
	}
}

// The source remains immutable until the synchronous Write returns. Emit
// numeric columns as-is on little endian machines, converting otherwise.
func emitColumnNumbers[T uint64 | float64](e *columnEncoder, v []T) {
	if binary.NativeEndian.Uint16([]byte{1, 0}) == 1 {
		e.bytes(unsafe.Slice((*byte)(unsafe.Pointer(unsafe.SliceData(v))), 8*len(v)))
		return
	}
	for i := range v {
		e.number(*(*uint64)(unsafe.Pointer(&v[i])))
	}
}

func (e *columnEncoder) coordinates(y bool) {
	for i := 0; i < len(e.plan.rows); i++ {
		r := &e.plan.rows[i]
		o := r.native
		if o == nil {
			continue
		}
		switch {
		case o.pointPage != nil:
			pg := o.pointPage
			v := pg.x
			if y {
				v = pg.y
			}
			if o.pointSlot == 0 && completePointPage(e.plan.rows[i:], pg) {
				emitColumnNumbers(e, v)
				i += len(v) - 1
			} else {
				e.number(math.Float64bits(v[o.pointSlot]))
			}
		case o.columns != nil:
			v := o.columns.x
			if y {
				v = o.columns.y
			}
			emitColumnNumbers(e, v)
		default:
			for _, p := range o.points() {
				v := p.x
				if y {
					v = p.y
				}
				e.number(math.Float64bits(v))
			}
		}
	}
}

func (e *columnEncoder) visit(c *pageColumn, mode int) {
	length := e.plan.length(c.kind)
	p := columnPass{e: e, mode: mode, indexed: 4*c.count < (length+7)/8}
	if mode == columnOffsetPass {
		e.word(0)
	}
	switch c.kind & 7 {
	case columnCRS:
		for i, r := range e.plan.rows {
			if r.CRS != "" {
				p.text(i, columnStringBytes(r.CRS))
			}
		}
	case columnX, columnY:
		e.coordinates(c.kind == columnY)
	default:
		if c.sources != nil {
			for _, s := range c.sources {
				p.span(s)
			}
		} else {
			visitAttributeSpans(e.plan.rows, func(key columnKey, s columnSource) {
				if key == c.columnKey {
					p.span(s)
				}
			})
		}
	}
	if mode == columnPositionPass && !p.indexed {
		for ; p.byteIndex < (length+7)/8; p.byteIndex++ {
			e.octet(p.mask)
			p.mask = 0
		}
	}
}

func (e *columnEncoder) writeColumn(c *pageColumn) error {
	kind := c.kind
	stored := c.size
	var data []byte
	var sum uint32
	// Only a small column needs contiguous scratch for optional compression.
	// Large values take one checksum pass and one output pass over borrowed
	// input. Positions, bitmaps and string offsets stream through block.
	stream := c.size > 64<<10 || !e.disk && c.size > 8<<10 || e.disk && kind&columnText != 0 && c.size > maxPackedText
	if buf, ok := e.out.(*walBuffer); ok && buf.fit && kind&columnText == 0 && c.size >= 512 {
		// The planner reserves the full binary representation. Materialize
		// directly at its final offset in the existing WAL block. Metadata
		// precedes the values and is emitted after their checksum is known.
		offset := buf.used + 25 + len(c.name)
		if n := e.plan.length(c.kind); c.count < n {
			offset += min(4*c.count, (n+7)/8)
		}
		if offset > len(buf.data)-c.size {
			return errColumnPage
		}
		end := offset + c.size
		buf.observePeak(end)
		e.begin(false, false)
		e.buf = buf.data[offset:offset:end]
		e.visit(c, columnDataPass)
		if e.err != nil || len(e.buf) != c.size {
			return errColumnPage
		}
		var fixed bool
		data, fixed = packFixedColumn(e.buf)
		if fixed {
			stored = len(data)
			buf.saved += c.size - stored
			kind |= columnFixed
		}
		sum = crc32.Checksum(data, checksums)
		stream = false
	} else if stream {
		e.begin(false, true)
		e.visit(c, columnDataPass)
		e.flush()
		sum = e.crc
	} else {
		if cap(e.raw) < c.size {
			e.raw = make([]byte, 0, max(c.size, 256))
		}
		e.begin(false, false)
		e.buf = e.raw[:0:c.size]
		e.visit(c, columnDataPass)
		if len(e.buf) != c.size || e.err != nil {
			return errColumnPage
		}
		data = e.buf
		if e.disk && c.size >= 32 {
			var decimal bool
			if kind&columnText == 0 {
				e.packed, decimal = decimalDeltas(e.packed, data)
			}
			if decimal {
				data = e.packed
				kind |= columnDecimal
				// Repeated deltas are common in quantized tracks. The raw
				// scratch is now dead, so try to pack the delta stream in
				// place of those input bytes, without a third buffer.
				if len(data) >= 256 && snappy.MaxEncodedLen(len(data)) <= cap(e.raw) {
					compressed := snappy.Encode(e.raw[:cap(e.raw)], data)
					if len(compressed) < len(data)*7/8 {
						data = compressed
						kind |= columnPacked
					}
				}
			} else {
				e.packed = snappy.Encode(e.packed[:cap(e.packed)], data)
				if len(e.packed) < len(data) {
					data = e.packed
					kind |= columnPacked
				}
			}
			stored = len(data)
		}
		sum = crc32.Checksum(data, checksums)
	}
	e.begin(true, true)
	e.octet(kind)
	e.word(uint32(len(c.name)))
	e.word(uint32(c.count))
	e.word(uint32(c.size))
	e.word(uint32(stored))
	e.word(sum)
	e.bytes(columnStringBytes(c.name))
	if c.count < e.plan.length(c.kind) {
		e.visit(c, columnPositionPass)
	}
	if c.kind&columnText != 0 {
		e.visit(c, columnOffsetPass)
	}
	e.finishChecksum()
	if stream {
		e.begin(true, false)
		e.visit(c, columnDataPass)
		e.flush()
	} else {
		e.emit(data)
	}
	return e.err
}
