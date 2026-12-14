// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"math"
	"unicode/utf8"

	"google.golang.org/protobuf/encoding/protowire"
)

// Recovery needs the row identities and the exact wire charges, not a
// second copy of every coordinate, attribute and membership bitmap. The
// ordinary parser verifies the frame, offsets, column order, masks, numeric
// encodings and checksums. A validator belongs to one recovery worker and
// retains no file-backed bytes across segments.
type columnValidation struct {
	rows                           [maxDiskPageRows]checkedColumnRow
	member                         [scanPageMembers]int
	n, observationBase, memberBase int
	ordinal, denseOrdinal          int
	repeat, variable               bool
}

type checkedColumnRow struct {
	id          uint64
	at          int64
	scan        bool
	attrs, last int
}

func (v *columnValidation) validate(page []byte) error {
	_, err := readColumnSlice(page, 0, math.MaxInt, columnReader{validation: v})
	return err
}

func (v *columnValidation) init(n, m int) error {
	if n > len(v.rows) || m > len(v.member) {
		return errColumnPage
	}
	v.n = n
	v.denseOrdinal = 0
	v.variable = false
	v.observationBase = 2
	v.memberBase = 18
	clear(v.member[:m])
	return nil
}

// Numeric columns with complete coverage add a constant width to every
// row. A sparse or text column contributes only at present positions.
func (v *columnValidation) consume(c columnDescriptor, offsets memberOffsets, data []byte) error {
	switch c.scope {
	case columnCRS:
		return nil
	case columnX, columnY:
		// All fixed values are bounded integers divided by a positive
		// decimal scale. Raw floats still need the finiteness check.
		if c.width == 0 && !c.decimal {
			for i := range c.count {
				f := math.Float64frombits(little.Uint64(data[i*8:]))
				if math.IsNaN(f) || math.IsInf(f, 0) {
					return errColumnPage
				}
			}
		}
		return nil
	}
	if v.repeat && v.denseOrdinal == v.ordinal-1 {
		return errColumnPage
	}
	text := c.kind&columnText != 0
	member := c.scope == columnMember
	a := [1]nativeAttr{{name: c.name, isText: text}}
	width := wireAttrsSize(a[:])
	if !text && len(c.bitmap) == 0 && len(c.positions) == 0 {
		v.denseOrdinal = v.ordinal
		if member {
			v.memberBase += width
		} else {
			v.observationBase += width
		}
		return nil
	}
	end := v.n
	if member {
		v.variable = true
		end = offsets.at(v.n)
	}
	row := 0
	return c.visit(0, end, func(pos, k int) error {
		if member {
			for pos >= offsets.at(row+1) {
				row++
			}
		} else {
			row = pos
		}
		// A field may be numeric and textual in different series, never
		// within the same observation, even on different scan members.
		r := &v.rows[row]
		if v.repeat && r.last == v.ordinal-1 {
			return errColumnPage
		}
		r.last = v.ordinal
		if text {
			lo, hi := little.Uint32(c.offsets[k*4:]), little.Uint32(c.offsets[k*4+4:])
			if !utf8.Valid(data[lo:hi]) {
				return errColumnPage
			}
			a[0].text = borrowedHistoryText(data[lo:hi])
			width = wireAttrsSize(a[:])
		}
		if member {
			v.member[pos] += width
		} else {
			r.attrs += width
		}
		return nil
	})
}

func (v *columnValidation) checkSizes(offsets memberOffsets, sizes []byte) error {
	for i := range v.n {
		r := &v.rows[i]
		lo, hi := offsets.at(i), offsets.at(i+1)
		size := v.memberBase
		switch {
		case !r.scan:
			size += v.member[lo]
		case !v.variable:
			size = (hi - lo) * (1 + protowire.SizeBytes(size))
		default:
			size = 0
			for _, extra := range v.member[lo:hi] {
				size += 1 + protowire.SizeBytes(v.memberBase+extra)
			}
		}
		wire := protowire.SizeVarint(uint64(r.at)) + v.observationBase + r.attrs + protowire.SizeBytes(size)
		if wire != int(little.Uint32(sizes[i*4:])) {
			return errColumnPage
		}
	}
	return nil
}
