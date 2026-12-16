// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"math"
	"unsafe"
)

// All temporary expansions in a cold comparison reuse these three slices.
// Large text is stored uncompressed and borrowed directly from its mapping.
// A numeric disk page has at most scanPageMembers values, regardless of the
// total members of the incoming scan. No slice is retained by a result.
const maxPackedText = 32 << 10

type historyScratch struct {
	meta    [4 + 25*maxDiskPageRows]byte
	packed  [maxPackedText]byte
	numbers [8 * scanPageMembers]byte
}

const historyBufferBytes = int(unsafe.Sizeof(historyScratch{}))

func (s *Store) makeHistoryScratch() *historyScratch {
	b := s.budget
	b.mu.Lock()
	b.useWork(historyBufferBytes)
	b.commit(workStage)
	b.mu.Unlock()
	return new(historyScratch)
}

// Each stored attribute is looked up by exact scope, name, type and slot.
// Descriptor ordering and presence validation guarantee a unique position.
// Matching the count as well catches fields present only in the new record.
type historyComparison struct {
	scratch          *historyScratch
	want             *nativeObservation
	same             bool
	first, remaining int
}

func newHistoryComparison(want *nativeObservation, scratch *historyScratch) historyComparison {
	c := historyComparison{scratch: scratch, want: want, same: want != nil}
	if want == nil {
		return c
	}
	if p := want.pointPage; p != nil {
		count := func(nativeAttr) { c.remaining++ }
		attributeView{columns: p.observation, slot: want.pointSlot}.visit(count)
		attributeView{columns: p.point, slot: want.pointSlot}.visit(count)
	} else {
		c.remaining = len(want.attrs) + len(want.point.attrs)
		if want.columns != nil {
			for i := range want.columns.attrs {
				a := &want.columns.attrs[i]
				c.remaining += len(a.numbers) + len(a.texts)
			}
		}
	}
	return c
}

func (c *historyComparison) page(data []byte, row nativePartRow, index, first, total int) error {
	c.first = first
	recs, err := readColumnSlice(data, index, index+1, columnReader{match: c, borrow: true})
	if err != nil {
		return err
	}
	if err := checkColumnRecord(row, recs[0]); err != nil {
		return err
	}
	members := recs[0].native.memberCount()
	if total >= 0 {
		if members != min(scanPageMembers, total-first) {
			return errNativePart
		}
	} else {
		total = members
	}
	c.same = c.same && total == c.want.memberCount()
	return nil
}

func (c *historyComparison) compare(scope byte, pos int, a nativeAttr) error {
	if c.first != 0 && (scope == columnObservation || scope == columnCRS) {
		return errNativePart
	}
	if scope == columnCRS {
		return nil
	} // The retransmission identity excludes CRS.
	if scope == columnX || scope == columnY {
		v := math.Float64frombits(a.bits)
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return errColumnPage
		}
		if !c.same {
			return nil
		}
		x, y := c.want.point.x, c.want.point.y
		switch {
		case c.want.columns != nil:
			k := c.first + pos
			x, y = c.want.columns.x[k], c.want.columns.y[k]
		case c.want.pointPage != nil:
			p, k := c.want.pointPage, c.want.pointSlot
			x, y = p.x[k], p.y[k]
		}
		c.same = scope == columnX && x == v || scope == columnY && y == v
		return nil
	}
	if !c.same {
		return nil
	}
	view := attributeView{attrs: c.want.attrs}
	if p := c.want.pointPage; p != nil {
		view = attributeView{columns: p.observation, slot: c.want.pointSlot}
		if scope == columnMember {
			view.columns = p.point
		}
	} else if scope == columnMember {
		if c.want.columns != nil {
			view = attributeView{columns: c.want.columns.attrs, slot: uint32(c.first + pos)}
		} else {
			view.attrs = c.want.point.attrs
		}
	}
	v, ok := view.lookup(a.name)
	c.same = ok && v == a
	c.remaining--
	return nil
}
