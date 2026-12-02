// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import "math"

// Opening the store only needs the dictionary binding and observation time.
// Complete-body callbacks still receive the historical wire representation.
func (v *mappedChunk) recoveryRecord(row nativePartRow, scratch *historyScratch) (Record, error) {
	if scratch == nil {
		return v.materialize(row)
	}
	switch row.kind {
	case pointBody:
		_, _, attrs, err := v.pointCoordinates(row.payload)
		if err != nil {
			return Record{}, err
		}
		if err = attrs.checkAttrLists(2); err != nil {
			return Record{}, err
		}
	case scanBody:
		raw, err := v.geometryBytes(row)
		if err != nil {
			return Record{}, err
		}
		data := partCursor(raw)
		if err = data.checkAttrs(); err != nil {
			return Record{}, err
		}
		count, err := data.memberCount()
		if err != nil {
			return Record{}, err
		}
		_, err = scratch.walkPages(data, count, func(_, members int, page []byte) (bool, error) {
			attrs := partCursor(page[16*members:])
			return true, attrs.checkAttrLists(members)
		})
		if err != nil {
			return Record{}, err
		}
	}
	return Record{SeriesID: row.id, Time: row.time, Series: string(row.series)}, nil
}

// Borrow the strings only for the duration of this validation. File checksums
// also cover values and coordinates whose every bit pattern is preserved.
func (b *partCursor) checkAttrs() error {
	count, err := b.num()
	if err != nil || count > uint64(len(*b)/3) {
		return errNativePart
	}
	var previous string
	for i := range count {
		a, err := b.borrowAttr()
		if err != nil || (i > 0 && a.name <= previous) {
			return errNativePart
		}
		previous = a.name
	}
	return nil
}

func (b *partCursor) checkAttrLists(n int) error {
	for range n {
		if err := b.checkAttrs(); err != nil {
			return err
		}
	}
	if len(*b) != 0 {
		return errNativePart
	}
	return nil
}

func (b *partCursor) memberCount() (int, error) {
	n, err := b.num()
	if err != nil || n > math.MaxInt || n > uint64(len(*b))*4 {
		return 0, errNativePart
	}
	return int(n), nil
}

func (s *historyScratch) walkPages(input partCursor, count int, visit func(int, int, []byte) (bool, error)) (bool, error) {
	for first := 0; first < count; first += scanPageMembers {
		size := min(count-first, scanPageMembers)
		packed, rest, err := consumeBytes(input)
		if err != nil {
			return false, err
		}
		ok, err := s.comparePage(packed, size, func(page []byte) (bool, error) {
			return visit(first, size, page)
		})
		if !ok || err != nil {
			return ok, err
		}
		input = rest
	}
	if len(input) != 0 {
		return false, errNativePart
	}
	return true, nil
}
