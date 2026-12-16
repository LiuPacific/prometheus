// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"fmt"
	"hash/crc32"
	"math"
	"math/bits"
	"slices"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/golang/snappy"
)

type columnProjection struct {
	// Regional counts need explicit coverage even on an empty archived scan.
	observations map[string]bool
	first        string
	fields       map[string]bool
	xy           bool
	schema       MetricSchema
}

// A numeric count or attribute projection usually needs zero or one
// column. Build a map only when a second distinct field is requested.
func (p *columnProjection) include(name string) {
	if p.first == "" {
		p.first = name
		return
	}
	if name != p.first {
		if p.fields == nil {
			p.fields = make(map[string]bool)
		}
		p.fields[name] = true
	}
}

func (p *columnProjection) wants(name string) bool {
	return p.first != "" && p.first == name || p.fields[name]
}

type columnReadStats struct{ columns, values, bytes, skipped int }

func decodeColumnRows(raw []byte) ([]Record, error) {
	return readColumnPage(raw, -1, nil, false)
}

func borrowDiskColumns(raw []byte) ([]Record, error) {
	return readColumnPage(raw, -1, nil, true)
}

func decodeColumnRow(raw []byte, index int, q *Query) (Record, error) {
	if index < 0 {
		return Record{}, errColumnPage
	}
	rows, err := readColumnPage(raw, index, q, false)
	if err != nil {
		return Record{}, err
	}
	return rows[0], nil
}

type shapeReadPage struct {
	row     [1]Record
	body    nativeObservation
	columns memberColumns
}

type columnReader struct {
	shape       *shapeReadPage
	cache       *columnCacheRead
	page        *columnReadPage
	match       *historyComparison
	validation  *columnValidation
	q           *Query
	borrow      bool
	n, m, first int
	rows        []Record
}

func (d *columnReader) reserve(n int) error {
	if d.q == nil {
		return nil
	}
	return d.q.reserveRead(uint64(n))
}

// Offsets may borrow a small stack buffer. Keep them separate from the
// result receiver, whose rows and query state can outlive this call.
type memberOffsets []byte

func (p memberOffsets) at(i int) int { return int(little.Uint32(p[4*i:])) }

func readColumnPage(raw []byte, index int, q *Query, borrow bool) ([]Record, error) {
	start, end := index, index+1
	if index < 0 {
		start = 0
		end = math.MaxInt
	}
	return readColumnRange(raw, start, end, q, borrow)
}

func readColumnRange(raw []byte, start, through int, q *Query, borrow bool) ([]Record, error) {
	return readColumnSlice(raw, start, through, columnReader{q: q, borrow: borrow})
}

func readColumnSlice(raw []byte, start, through int, d columnReader) ([]Record, error) {
	q, borrow, match := d.q, d.borrow, d.match
	if len(raw) < 24 || string(raw[:4]) != columnMagic || raw[12]&^(columnDelta|columnPacked) != 0 || raw[13] > 1 || raw[14] != 0 || raw[15] != 0 {
		return nil, errColumnPage
	}
	n, num := int(little.Uint32(raw[4:])), int(little.Uint32(raw[8:]))
	if n == 0 || start >= n || start < 0 || through <= start {
		return nil, errColumnPage
	}
	packed := raw[12]&columnPacked != 0
	end := 20 + 25*n
	if packed {
		// Expansion is bounded before allocation, including for hostile
		// files that advertise a larger inner length or a wrapped count.
		size := int(little.Uint32(raw[16:]))
		if borrow && q != nil || n > maxDiskPageRows || size >= 25*n || size > len(raw)-24 {
			return nil, errColumnPage
		}
		end = 20 + size
	} else if n > (len(raw)-24)/25 {
		return nil, errColumnPage
	}
	if crc32.Checksum(raw[:end], checksums) != little.Uint32(raw[end:]) {
		return nil, errColumnPage
	}
	topo, rest, err := readTopologyBlock(raw[end+4:], n, raw[13])
	if err != nil {
		return nil, err
	}
	if topo.offsets != nil && (d.page != nil || d.validation != nil || d.cache != nil || match != nil) {
		return nil, errColumnPage
	}
	count := min(through, n) - start
	d.n, d.first = n, start
	meta := raw[16:end]
	size := 4 + 25*n
	if packed {
		decoded, err := snappy.DecodedLen(meta[4:])
		if err != nil || decoded != size {
			return nil, errColumnPage
		}
		if err = d.reserve(size); err != nil {
			return nil, err
		}
	}
	// Always validate the current extent and reserve the ordinary decode
	// budget. A hit contains an independent, fully checked header with
	// absolute timestamps, so only the selected rows need materialization.
	var header columnLease
	if d.cache != nil && raw[12] != 0 {
		k := d.cache.page
		k.flags, k.size, k.stored, k.checksum = raw[12], uint32(size), uint32(len(meta)), little.Uint32(raw[end:])
		header = d.cache.acquire(k)
	}
	if header.slot != nil {
		defer header.release(d.cache.b)
		meta = header.slot.data
	} else if packed {
		var dst []byte
		if match != nil {
			if size > len(match.scratch.meta) {
				return nil, errColumnPage
			}
			dst = match.scratch.meta[:size]
		} else {
			var rowHeader [4 + 25*maxDiskPageRows]byte
			dst = rowHeader[:size]
		}
		var err error
		meta, err = snappy.Decode(dst, meta[4:])
		if d.cache != nil {
			d.cache.b.recent.stats[cacheHeader].add(blockSnappy, size)
		}
		if err != nil {
			return nil, errColumnPage
		}
	}
	offsets := memberOffsets(meta[21*n:])
	d.m = offsets.at(n)
	if offsets.at(0) != 0 || d.m > len(raw)*64 || match != nil && (n > maxDiskPageRows || d.m > scanPageMembers || count != 1) {
		return nil, errColumnPage
	}
	if err := d.reserve(replayRowBytes * count); err != nil {
		return nil, err
	}
	switch {
	case d.validation != nil:
		if err := d.validation.init(n, d.m); err != nil {
			return nil, err
		}
	case d.shape != nil:
		if n != 1 || count != 1 || d.m != d.shape.columns.len() {
			return nil, errColumnPage
		}
		d.rows = d.shape.row[:]
		d.rows[0].native = &d.shape.body
		d.shape.body.scan = true
		d.shape.body.columns = &d.shape.columns
	case d.cache != nil && count == 1:
		// The query returns one owned row. Keep its observation in the
		// same allocation and leave multi-row replay storage unchanged.
		one := new(struct {
			rows        [1]Record
			observation nativeObservation
		})
		d.rows = one.rows[:]
		d.rows[0].native = &one.observation
	case d.page != nil && count <= maxDiskPageRows && d.m <= scanPageMembers:
		d.page.used = count
		d.rows = d.page.rows[:count:count]
	default:
		d.page = nil
		d.rows = make([]Record, count)
	}
	first, lastRow := 0, n
	if header.slot != nil {
		first, lastRow = start, start+count
	} else if d.cache != nil && raw[12]&columnDelta != 0 {
		d.cache.b.recent.stats[cacheHeader].add(blockDelta, 8*n)
	}
	prev := int64(0)
	for i := first; i < lastRow; i++ {
		size := int(little.Uint32(meta[16*n+4*i:]))
		shape := meta[20*n+i]
		total := offsets.at(i+1) - offsets.at(i)
		if total < 0 || shape == 0 || shape > multiLineBody || shape == pointBody && total != 1 || (shape > scanBody) != (len(topo.row(i)) > 0) {
			return nil, errColumnPage
		}
		ts := int64(little.Uint64(meta[8*n+8*i:]))
		if header.slot == nil && raw[12]&columnDelta != 0 {
			t := ts + prev
			if ts > 0 && t < prev || ts < 0 && t > prev {
				return nil, errColumnPage
			}
			ts = t
		}
		prev = ts
		if i < start || i >= through {
			continue
		}
		if q != nil {
			if err := spend(&q.left.MaxMembers, uint64(total), "members"); err != nil {
				return nil, err
			}
			if err := spend(&q.left.MaxBytes, uint64(size), "observation bytes"); err != nil {
				return nil, err
			}
		}
		id := little.Uint64(meta[8*i:])
		if d.validation != nil {
			d.validation.rows[i] = checkedColumnRow{id: id, at: ts, scan: shape == 2}
			continue
		}
		r := &d.rows[i-d.first]
		r.SeriesID = id
		r.Time = ts
		if d.page != nil {
			d.page.initRow(r, i-d.first, shape == 2, total)
			continue
		}
		if d.shape != nil {
			if shape != scanBody {
				return nil, errColumnPage
			}
			continue
		}
		if r.native == nil {
			r.native = &nativeObservation{}
		}
		r.native.scan = shape == 2
		if match != nil {
			match.same = match.same && (match.want.columns != nil) == r.native.scan && match.first+total <= match.want.memberCount()
		}
		if shape != pointBody {
			r.native.columns = &memberColumns{count: uint32(total)}
			if shape > scanBody {
				t := &topology{kind: shape, data: topo.row(i)}
				if !t.valid(total) {
					return nil, errColumnPage
				}
				if err := d.reserve(t.residentSize()); err != nil {
					return nil, err
				}
				t.data = slices.Clone(t.data)
				r.native.columns.shape = t
			}
		}
	}
	if header.fill != nil {
		d.cache.copy(header.fill, meta)
	}
	var prevKind byte
	var prevName string
	haveXY := 0
	for i := range num {
		c, tail, err := readColumnDescriptor(rest, n, d.m)
		if err != nil {
			return nil, err
		}
		if i > 0 && (c.scope < prevKind&7 || c.scope == prevKind&7 && (c.name < prevName || c.name == prevName && c.kind <= prevKind)) {
			return nil, errColumnPage
		}
		if v := d.validation; v != nil {
			v.ordinal = i + 1
			v.repeat = i > 0 && c.scope == prevKind&7 && c.name == prevName
		}
		prevKind, prevName = c.kind, c.name
		if c.scope == columnX || c.scope == columnY {
			haveXY++
		}
		if d.cache != nil && c.packed {
			c.block = d.cache.page
			c.block.ordinal, c.block.flags = uint32(i+1), rest[0]
			c.block.descriptor = uint64(len(raw) - len(rest))
			c.block.payload = uint64(len(raw) - len(tail) - len(c.data))
			c.block.descriptorCRC = little.Uint32(raw[c.block.payload-4:])
			c.block.size, c.block.stored, c.block.checksum = uint32(c.size), uint32(len(c.data)), c.sum
		}
		if err = d.consume(c, offsets); err != nil {
			return nil, err
		}
		rest = tail
	}
	if len(rest) != 0 || d.m > 0 && haveXY != 2 {
		return nil, errColumnPage
	}
	if d.validation != nil {
		return nil, d.validation.checkSizes(offsets, meta[16*n:])
	}
	if match != nil {
		return d.rows, nil
	}
	for j, r := range d.rows {
		want := int(little.Uint32(meta[16*n+4*(j+d.first):]))
		if q != nil && q.projection != nil {
			continue
		}
		o := r.native
		if o.columns != nil {
			o.columns.finish()
		}
		o.finishSizes()
		if r.wireBodySize() != want {
			return nil, errColumnPage
		}
	}
	return d.rows, nil
}

type columnDescriptor struct {
	block                            columnBlockKey
	width                            int
	scale                            float64
	kind, scope                      byte
	name                             string
	packed, decimal, snappyEncoded   bool
	count, size                      int
	bitmap, positions, offsets, data []byte
	sum                              uint32
}

func readColumnDescriptor(b []byte, n, m int) (columnDescriptor, []byte, error) {
	var c columnDescriptor
	if len(b) < 25 {
		return c, nil, errColumnPage
	}
	fixed := b[0]&columnFixed != 0
	c.kind = b[0] &^ (columnPacked | columnDecimal | columnFixed)
	c.scope = c.kind & 7
	c.decimal = b[0]&columnDecimal != 0
	c.snappyEncoded = b[0]&columnPacked != 0
	c.packed = c.decimal || c.snappyEncoded
	text := c.kind&columnText != 0
	if fixed && (text || c.packed) || c.decimal && text || c.kind&^byte(15) != 0 || c.scope > columnMember || c.scope < columnObservation && (text != (c.scope < columnX)) {
		return c, nil, errColumnPage
	}
	l := n
	if c.scope == columnMember || c.scope == columnX || c.scope == columnY {
		l = m
	}
	names := int(little.Uint32(b[1:]))
	c.count = int(little.Uint32(b[5:]))
	c.size = int(little.Uint32(b[9:]))
	stored := int(little.Uint32(b[13:]))
	c.sum = little.Uint32(b[17:])
	if names > len(b)-25 || c.scope < columnObservation && names > 0 || c.count == 0 || c.count > l || !text && c.size != 8*c.count || !fixed && !c.packed && c.size != stored || c.packed && (c.size > 64<<10 || stored >= c.size) {
		return c, nil, errColumnPage
	}
	c.name = borrowedHistoryText(b[21 : 21+names])
	if !utf8.ValidString(c.name) {
		return c, nil, errColumnPage
	}
	p := 21 + names
	if c.count < l {
		if c.scope == columnX || c.scope == columnY {
			return c, nil, errColumnPage
		}
		if 4*c.count < (l+7)/8 {
			end := p + 4*c.count
			if end > len(b)-4 {
				return c, nil, errColumnPage
			}
			c.positions = b[p:end]
			p = end
			last := -1
			for j := range c.count {
				k := int(little.Uint32(c.positions[4*j:]))
				if k <= last || k >= l {
					return c, nil, errColumnPage
				}
				last = k
			}
		} else {
			end := p + (l+7)/8
			if end > len(b)-4 {
				return c, nil, errColumnPage
			}
			c.bitmap = b[p:end]
			p = end
			ones := 0
			for _, v := range c.bitmap {
				ones += bits.OnesCount8(v)
			}
			if ones != c.count || l%8 != 0 && c.bitmap[len(c.bitmap)-1]>>(l%8) != 0 {
				return c, nil, errColumnPage
			}
		}
	}
	if text {
		end := p + 4*(c.count+1)
		if end > len(b)-4 {
			return c, nil, errColumnPage
		}
		c.offsets = b[p:end]
		p = end
		if little.Uint32(c.offsets) != 0 || int(little.Uint32(c.offsets[c.count*4:])) != c.size {
			return c, nil, errColumnPage
		}
		for j := range c.count {
			if little.Uint32(c.offsets[4*j:]) > little.Uint32(c.offsets[4*j+4:]) {
				return c, nil, errColumnPage
			}
		}
	}
	if stored > len(b)-p-4 || crc32.Checksum(b[:p], checksums) != little.Uint32(b[p:]) {
		return c, nil, errColumnPage
	}
	c.data = b[p+4 : p+4+stored]
	if fixed && c.parseFixed() != nil {
		return c, nil, errColumnPage
	}
	return c, b[p+4+stored:], nil
}

// Visit only set positions in the selected logical interval. k is the rank
// within the packed values, pos the position in the original column.
func (c *columnDescriptor) visit(lo, hi int, fn func(pos, k int) error) error {
	switch {
	case len(c.positions) > 0:
		from := sort.Search(c.count, func(i int) bool { return int(little.Uint32(c.positions[i*4:])) >= lo })
		for j := from; j < c.count; j++ {
			pos := int(little.Uint32(c.positions[4*j:]))
			if pos >= hi {
				break
			}
			if pos >= lo {
				if err := fn(pos, j); err != nil {
					return err
				}
			}
		}
	case len(c.bitmap) > 0:
		k := 0
		for i, b := range c.bitmap {
			if i*8 >= hi {
				break
			}
			if i*8+8 <= lo {
				k += bits.OnesCount8(b)
				continue
			}
			for b != 0 {
				pos := 8*i + bits.TrailingZeros8(b)
				if pos >= hi {
					return nil
				}
				if pos >= lo {
					if err := fn(pos, k); err != nil {
						return err
					}
				}
				b &= b - 1
				k++
			}
		}
	default:
		for j := lo; j < hi; j++ {
			if err := fn(j, j); err != nil {
				return err
			}
		}
	}
	return nil
}

// Starting at the first present member of this observation, count only
// values belonging to it. Visit advances monotonically, so the work over
// an entire page remains linear even when many observations share a column.
func (c *columnDescriptor) rowValues(pos, k, end int) int {
	if len(c.positions) > 0 {
		j := k + 1
		for j < c.count && int(little.Uint32(c.positions[j*4:])) < end {
			j++
		}
		return j - k
	}
	n := 0
	for i := pos / 8; i*8 < end; i++ {
		b := c.bitmap[i]
		if i*8 < pos {
			b &= 0xff << (pos % 8)
		}
		if i*8+8 > end {
			b &= 1<<(end%8) - 1
		}
		n += bits.OnesCount8(b)
	}
	return n
}

func (d *columnReader) consume(c columnDescriptor, offsets memberOffsets) error {
	text := c.kind&columnText != 0
	lo, hi := d.first, d.first+len(d.rows)
	if d.validation != nil {
		hi = d.n
	}
	isMember := c.scope == columnMember || c.scope == columnX || c.scope == columnY
	if isMember {
		lo, hi = offsets.at(lo), offsets.at(hi)
	}
	if lo == hi {
		return nil
	}
	if d.q != nil && d.q.projection != nil {
		p := d.q.projection
		keep := true
		switch c.scope {
		case columnX, columnY:
			keep = p.xy
		case columnMember, columnObservation:
			fields := p.schema.PointAttributes
			if c.scope == columnObservation {
				fields = p.schema.ObservationAttributes
			}
			a := [1]nativeAttr{{name: c.name, isText: text}}
			if err := validateNativeAttrs(a[:], fields, c.scope == columnObservation); err != nil {
				return c.visit(lo, hi, func(int, int) error { return fmt.Errorf("%w: %w", ErrQuery, err) })
			}
			if c.scope == columnObservation {
				keep = p.observations[c.name]
			} else {
				keep = p.wants(c.name)
			}
		}
		if !keep {
			d.q.columnStats.skipped++
			return nil
		}
	}
	if crc32.Checksum(c.data, checksums) != c.sum {
		return errColumnPage
	}
	// A query copies its strings, and numeric values never alias their
	// source. Keep temporary expansions separate from borrowed text: only
	// a borrowed result may retain the descriptor's storage.
	data := c.data
	var scalar uint64
	var haveScalar bool
	if c.packed {
		// Bounded replay requires direct indexing into the WAL mapping.
		// Only disk pages may need to inflate an entire column.
		if d.borrow && d.q != nil {
			return errColumnPage
		}
		if err := d.reserve(c.size); err != nil {
			return err
		}
		n := len(c.data)
		if c.snappyEncoded {
			var e error
			n, e = snappy.DecodedLen(c.data)
			if e != nil || !c.decimal && n != c.size || c.decimal && (n <= len(c.data) || n >= c.size || n < 1+c.size/8) {
				return errColumnPage
			}
			if c.decimal {
				if err := d.reserve(n); err != nil {
					return err
				}
			}
		}
		var lease columnLease
		if d.cache != nil {
			pos := -1
			if !text && hi == lo+1 && len(c.positions) == 0 && len(c.bitmap) == 0 {
				pos = lo
			}
			lease = d.cache.lookup(c.block, pos)
		}
		switch {
		case lease.scalar:
			scalar, haveScalar = lease.number, true
		case lease.slot != nil:
			defer lease.release(d.cache.b)
			data = lease.slot.data
		default:
			var err error
			if c.snappyEncoded {
				if d.cache != nil {
					d.cache.b.recent.stats[cacheValue].add(blockSnappy, n)
				}
				var dst []byte
				if d.match != nil {
					if n > len(d.match.scratch.packed) {
						return errColumnPage
					}
					dst = d.match.scratch.packed[:n]
				}
				if text && d.borrow {
					c.data, err = snappy.Decode(dst, c.data)
					data = c.data
				} else {
					buf := dst
					if buf == nil && n <= 4096 {
						var compressed [4096]byte
						buf = compressed[:n]
					}
					data, err = snappy.Decode(buf, c.data)
				}
				if err != nil {
					return errColumnPage
				}
			}
			if c.decimal {
				if d.cache != nil {
					d.cache.b.recent.stats[cacheValue].add(blockDelta, c.size)
				}
				var dst []byte
				if d.match != nil {
					if c.size > len(d.match.scratch.numbers) {
						return errColumnPage
					}
					dst = d.match.scratch.numbers[:c.size]
				} else if d.validation == nil && c.size <= 8*scanPageMembers {
					var decimals [8 * scanPageMembers]byte
					dst = decimals[:c.size]
				}
				data, err = readDecimalDeltas(dst, data, c.size, d.validation != nil)
				if err != nil {
					return errColumnPage
				}
			}
			if lease.fill != nil {
				d.cache.copy(lease.fill, data)
			}
		}
	}
	if d.validation != nil {
		return d.validation.consume(c, offsets, data)
	}
	if d.q != nil {
		d.q.columnStats.columns++
		if haveScalar {
			d.q.columnStats.bytes += c.size
		} else {
			d.q.columnStats.bytes += len(data)
		}
	}
	if d.shape != nil && isMember {
		if c.scope == columnMember || c.count != d.m {
			return errColumnPage
		}
		if d.q != nil {
			d.q.columnStats.values += d.m
		}
		dst := d.shape.columns.x
		if c.scope == columnY {
			dst = d.shape.columns.y
		}
		return c.denseCoordinates(dst, data)
	}
	name := c.name
	if !d.borrow && name != "" {
		if err := d.reserve(len(c.name)); err != nil {
			return err
		}
		name = strings.Clone(name)
	}
	row := d.first
	last := -1
	var target *memoryAttributeColumn
	var previous string
	var steps stepCursor
	return c.visit(lo, hi, func(pos, k int) error {
		if d.q != nil {
			d.q.columnStats.values++
		}
		if isMember {
			for row < d.first+len(d.rows) && pos >= offsets.at(row+1) {
				row++
			}
		} else {
			row = pos
		}
		r := &d.rows[row-d.first]
		o := r.native
		var str string
		var value uint64
		switch {
		case haveScalar:
			value = scalar
		case text:
			start, end := little.Uint32(c.offsets[k*4:]), little.Uint32(c.offsets[k*4+4:])
			if d.borrow {
				str = borrowedHistoryText(c.data[start:end])
			} else {
				if err := d.reserve(int(end - start)); err != nil {
					return err
				}
				// The archive builder commonly sees a single CRS for the
				// entire column. Share the copied string within this page,
				// never a slice of the mapping or a decompression buffer.
				// The logical charge above still applies to each value.
				if d.page != nil && previous == string(data[start:end]) {
					str = previous
				} else {
					str = string(data[start:end])
					previous = str
				}
			}
			if c.scope >= columnObservation && !utf8.ValidString(str) {
				return errColumnPage
			}
		case c.width < 0:
			value = steps.valueAt(&c, k)
		case c.width != 0:
			value = c.fixedValue(k)
		default:
			value = little.Uint64(data[8*k:])
		}
		if d.match != nil {
			return d.match.compare(c.scope, pos-lo, nativeAttr{name: name, isText: text, bits: value, text: str})
		}
		if c.scope == columnCRS {
			r.CRS = str
			return nil
		}
		if o == nil {
			return errColumnPage
		}
		if c.scope == columnX || c.scope == columnY {
			f := math.Float64frombits(value)
			if math.IsNaN(f) || math.IsInf(f, 0) {
				return errColumnPage
			}
			if o.columns == nil {
				if c.scope == columnX {
					o.point.x = f
				} else {
					o.point.y = f
				}
				return nil
			}
			vec := &o.columns.x
			if c.scope == columnY {
				vec = &o.columns.y
			}
			if *vec == nil {
				if err := d.reserve(8 * o.memberCount()); err != nil {
					return err
				}
				if d.page != nil {
					values := d.page.x[:]
					if c.scope == columnY {
						values = d.page.y[:]
					}
					// Coordinate columns are dense. The descriptor and
					// row extents were checked before entering this loop.
					end := offsets.at(row + 1)
					*vec = values[offsets.at(row):end:end]
				} else {
					*vec = make([]float64, o.memberCount())
				}
			}
			(*vec)[pos-offsets.at(row)] = f
			return nil
		}
		if c.scope == columnMember && o.topology() != nil {
			return errColumnPage
		}
		if c.scope == columnObservation || o.columns == nil {
			attrs := &o.attrs
			if c.scope == columnMember {
				attrs = &o.point.attrs
			}
			if len(*attrs) > 0 && (*attrs)[len(*attrs)-1].name >= name {
				return errColumnPage
			}
			if err := d.reserve(replayScalarBytes); err != nil {
				return err
			}
			*attrs = append(*attrs, nativeAttr{name: name, bits: value, isText: text, text: str})
			return nil
		}
		if last != row {
			attrs := &o.columns.attrs
			if len(*attrs) > 0 && (*attrs)[len(*attrs)-1].name >= name {
				return errColumnPage
			}
			if err := d.reserve(replayColumnBytes); err != nil {
				return err
			}
			*attrs = append(*attrs, memoryAttributeColumn{name: name, isText: text})
			target = &(*attrs)[len(*attrs)-1]
			last = row
			length := o.memberCount()
			width := 8
			if text {
				width = 16
			}
			sparse := c.count != d.m
			if sparse {
				length = c.rowValues(pos, k, offsets.at(row+1))
				width = replaySparseBytes // also covers sparse positions and the optional bitmap.
			}
			if err := d.reserve(width * length); err != nil {
				return err
			}
			if sparse && length != o.memberCount() {
				target.positions = make([]uint32, 0, length)
			}
			switch {
			case text:
				target.texts = make([]string, 0, length)
			case d.page != nil && !sparse && len(*attrs) == 1:
				start := offsets.at(row)
				target.numbers = d.page.numbers[start : start : start+length]
			default:
				target.numbers = make([]uint64, 0, length)
			}
		}
		if target.positions != nil {
			target.positions = append(target.positions, uint32(pos-offsets.at(row)))
		}
		if text {
			target.texts = append(target.texts, str)
		} else {
			target.numbers = append(target.numbers, value)
		}
		return nil
	})
}

// A shape child page has exactly one dense row. The descriptor has
// already checked its width, length and checksum. Preserve the finite
// coordinate check without dispatching a sparse attribute per position.
func (c *columnDescriptor) denseCoordinates(dst []float64, data []byte) error {
	switch {
	case c.width < 0:
		var cursor stepCursor
		for i := range dst {
			dst[i] = math.Float64frombits(cursor.valueAt(c, i))
		}
	case c.width > 0:
		for i := range dst {
			dst[i] = math.Float64frombits(c.fixedValue(i))
		}
	default:
		if len(data) != 8*len(dst) {
			return errColumnPage
		}
		for i := range dst {
			b := little.Uint64(data[i*8:])
			if b&0x7ff0000000000000 == 0x7ff0000000000000 {
				return errColumnPage
			}
			dst[i] = math.Float64frombits(b)
		}
	}
	return nil
}
