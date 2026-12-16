// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"errors"
	"math"
	"math/bits"
	"slices"
	"strings"
	"unsafe"

	"google.golang.org/protobuf/encoding/protowire"
)

// A scan owns its columns independently of the HTTP request. Moving a record
// between the queue, Head and an immutable part moves only the reference.
type memberColumns struct {
	// Only receiver-owned, fixed-shape numeric blocks are reusable. A
	// block joins the free list after its last part and reader let go.
	sizeClass uint8
	// A projected read may omit both axes. The count fits in the same
	// fixed32 offsets as the column page. Pack it next to sizeClass to
	// keep the scan block in its original allocation class.
	count uint32
	shape *topology // Nil for a MultiPoint scan.
	x, y  []float64
	attrs []memoryAttributeColumn
	// Estimate only the packed member payload for WAL admission. The planner
	// measures the actual frame after deduplication and column sharing.
	walBytes int
}

func (m *memberColumns) len() int { return max(int(m.count), len(m.x)) }

func (o *nativeObservation) memberCount() int {
	if o.columns == nil {
		return 1
	}
	return o.columns.len()
}

func (o *nativeObservation) memberAt(i int, scratch []nativeAttr) nativePoint {
	if p := o.pointPage; p != nil {
		return nativePoint{x: p.x[o.pointSlot], y: p.y[o.pointSlot], attrs: appendMemoryAttributes(scratch[:0], p.point, o.pointSlot)}
	}
	if o.columns == nil {
		return o.point
	}
	m := o.columns
	{
		p := nativePoint{attrs: appendMemoryAttributes(scratch[:0], m.attrs, uint32(i))}
		if len(m.x) > 0 {
			p.x, p.y = m.x[i], m.y[i]
		}
		return p
	}
}

func (m *memberColumns) finish() {
	slices.SortFunc(m.attrs, func(a, b memoryAttributeColumn) int { return strings.Compare(a.name, b.name) })
	m.walBytes = 16 * m.len()
	if m.shape != nil {
		m.walBytes += len(m.shape.data) + 4
	}
	for i := range m.attrs {
		c := &m.attrs[i]
		c.compact(m.len())
		m.walBytes += 25 + len(c.name) + 4*len(c.positions) + 8*len(c.present) + 8*len(c.numbers)
		if c.isText {
			m.walBytes += 4 * (len(c.texts) + 1)
			for _, v := range c.texts {
				m.walBytes += len(v)
			}
		}
	}
}

// Each column stores exactly K values and at most one presence representation.
// A small rank index bounds bitmap lookups for very long scans.
func (c *memoryAttributeColumn) compact(n int) {
	if len(c.positions) == 0 {
		return
	}
	if len(c.positions) == n {
		c.positions = nil
		return
	}
	if 4*len(c.positions) < (n+7)/8 {
		return
	}
	c.present = make([]uint64, (n+63)/64)
	for _, pos := range c.positions {
		c.present[pos/64] |= 1 << (pos % 64)
	}
	c.positions = nil
	if len(c.present) > 8 {
		c.rank = make([]uint32, (len(c.present)+7)/8)
		k := 0
		for i, w := range c.present {
			if i%8 == 0 {
				c.rank[i/8] = uint32(k)
			}
			k += bits.OnesCount64(w)
		}
	}
}

func (c *memoryAttributeColumn) lookup(row uint32) (int, bool) {
	if len(c.positions) > 0 {
		return slices.BinarySearch(c.positions, row)
	}
	if len(c.present) == 0 {
		return int(row), true
	}
	w := int(row / 64)
	bit := uint64(1) << (row % 64)
	if c.present[w]&bit == 0 {
		return 0, false
	}
	n := bits.OnesCount64(c.present[w] & (bit - 1))
	if len(c.rank) > 0 {
		n += int(c.rank[w/8])
	}
	for _, v := range c.present[w&^7 : w] {
		n += bits.OnesCount64(v)
	}
	return n, true
}

func (c *memoryAttributeColumn) at(row uint32) (nativeAttr, bool) {
	k, ok := c.lookup(row)
	if !ok {
		return nativeAttr{}, false
	}
	a := nativeAttr{name: c.name, isText: c.isText}
	if c.isText {
		a.text = c.texts[k]
	} else {
		a.bits = c.numbers[k]
	}
	return a, true
}

func (m *memberColumns) validate(fields map[string]string) error {
	for i := range m.attrs {
		c := &m.attrs[i]
		a := [1]nativeAttr{{name: c.name, isText: c.isText}}
		if err := validateNativeAttrs(a[:], fields, false); err != nil {
			return err
		}
	}
	return nil
}

func validXY(x, y float64) bool {
	return !math.IsNaN(x) && !math.IsInf(x, 0) && !math.IsNaN(y) && !math.IsInf(y, 0)
}

func pushNative[T any](dst *[]T, value T, reserve nativeReservation) error {
	v, err := growNative(*dst, reserve)
	if err != nil {
		return err
	}
	*dst = append(v, value)
	return nil
}

// Append one scalar member directly to packed columns. Reuse the small
// parse scratch across members, including when a protobuf map repeats a key.
func (m *memberColumns) add(p nativePoint, reserve nativeReservation) error {
	if !validXY(p.x, p.y) {
		return errors.New("point requires finite x and y")
	}
	idx := uint32(len(m.x))
	if err := pushNative(&m.x, p.x, reserve); err != nil {
		return err
	}
	if err := pushNative(&m.y, p.y, reserve); err != nil {
		return err
	}
	for _, a := range normalizeAttrs(p.attrs) {
		if a.isText && a.bits != 0 {
			return errors.New("missing attribute value")
		}
		j, found := slices.BinarySearchFunc(m.attrs, a.name, func(c memoryAttributeColumn, name string) int { return strings.Compare(c.name, name) })
		if !found {
			grown, err := growNative(m.attrs, reserve)
			if err != nil {
				return err
			}
			m.attrs = slices.Insert(grown, j, memoryAttributeColumn{name: a.name, isText: a.isText})
		}
		c := &m.attrs[j]
		if c.isText != a.isText {
			return errors.New("inconsistent member attribute types")
		}
		if err := pushNative(&c.positions, idx, reserve); err != nil {
			return err
		}
		if a.isText {
			if err := pushNative(&c.texts, a.text, reserve); err != nil {
				return err
			}
		} else if err := pushNative(&c.numbers, a.bits, reserve); err != nil {
			return err
		}
	}
	return nil
}

func (m *memberColumns) resident() int {
	return int(unsafe.Sizeof(*m)) + m.shape.resident() + 8*(cap(m.x)+cap(m.y)) + memoryAttributeBytes(m.attrs)
}

// visitRange iterates stored values without expanding an L-element column.
// The absolute position and its packed rank both survive page boundaries.
func (c *memoryAttributeColumn) visitRange(lo, hi int, visit func(pos, k int) bool) bool {
	if len(c.positions) > 0 {
		from, _ := slices.BinarySearch(c.positions, uint32(lo))
		for k := from; k < len(c.positions) && int(c.positions[k]) < hi; k++ {
			if !visit(int(c.positions[k]), k) {
				return false
			}
		}
		return true
	}
	if len(c.present) > 0 {
		rank := -1
		for j := lo / 64; j < (hi+63)/64; j++ {
			word := c.present[j]
			if j == lo/64 {
				word &^= (uint64(1) << (lo % 64)) - 1
			}
			for word != 0 {
				pos := 64*j + bits.TrailingZeros64(word)
				if pos >= hi {
					return true
				}
				if rank < 0 {
					rank, _ = c.lookup(uint32(pos))
				}
				if !visit(pos, rank) {
					return false
				}
				rank++
				word &= word - 1
			}
		}
		return true
	}
	for pos := lo; pos < hi; pos++ {
		if !visit(pos, pos) {
			return false
		}
	}
	return true
}

// Compute the logical observation size for limits and query budgets. Dense numeric
// columns contribute a constant per member. Variable widths need only a
// bounded page of counters, independent of the number of optional fields.
func (m *memberColumns) wireGeometrySize() int {
	if m.shape != nil {
		return 1 + len(m.shape.data) + 16*m.len()
	}
	base := 18
	variable := false
	for i := range m.attrs {
		c := &m.attrs[i]
		if c.isText || len(c.numbers) != m.len() {
			variable = true
			continue
		}
		base += wireAttrsSize([]nativeAttr{{name: c.name}})
	}
	if !variable {
		return m.len() * (1 + protowire.SizeBytes(base))
	}
	size := 0
	var widths [memoryPointPageRows]int
	for lo := 0; lo < m.len(); lo += len(widths) {
		hi := min(m.len(), lo+len(widths))
		clear(widths[:hi-lo])
		for i := range m.attrs {
			c := &m.attrs[i]
			if !c.isText && len(c.numbers) == m.len() {
				continue
			}
			attr := [1]nativeAttr{{name: c.name, isText: c.isText}}
			width := wireAttrsSize(attr[:])
			c.visitRange(lo, hi, func(pos, k int) bool {
				if c.isText {
					attr[0].text = c.texts[k]
					width = wireAttrsSize(attr[:])
				}
				widths[pos-lo] += width
				return true
			})
		}
		for _, w := range widths[:hi-lo] {
			size += 1 + protowire.SizeBytes(base+w)
		}
	}
	return size
}

func (m *memberColumns) find(name string) (*memoryAttributeColumn, bool) {
	i, ok := slices.BinarySearchFunc(m.attrs, name, func(c memoryAttributeColumn, name string) int { return strings.Compare(c.name, name) })
	if !ok {
		return nil, false
	}
	return &m.attrs[i], true
}
