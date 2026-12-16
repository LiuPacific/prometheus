// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"unsafe"
)

// A ticket may span the handoff to a staged index, its publication or a later
// compaction. Reacquire the current immutable source by LSN in either mode.
func (c *chunkDisk) equalColdRecord(n uint64, want Record, scratch *historyScratch) (bool, error) {
	catalog, release := c.pinReadable()
	defer release()
	for p, err := range catalog.coveringLSN(context.Background(), n) {
		if err != nil {
			return false, err
		}
		v, err := mapQueryChunk(c.partDir(p), p, &c.mappings)
		if err != nil {
			return false, err
		}
		i := v.find(n)
		if i < 0 {
			v.close()
			continue
		}
		defer v.close()
		r, err := v.nativeRow(i, true)
		if err != nil {
			return false, err
		}
		if r.time != want.Time || string(r.series) != want.Series {
			return false, errors.New("historical key and row disagree")
		}
		page, err := v.columnPage(r.column.diskPageRef, true)
		if err != nil {
			return false, err
		}
		match := newHistoryComparison(want.native, scratch)
		match.same = match.same && r.kind == want.native.bodyKind()
		if pagedColumnScan(page) {
			err = readScanPages(page, r, nil, true, &match, nil, nil)
		} else {
			err = match.page(page, r, int(r.column.index), 0, -1)
		}
		return err == nil && match.same && match.remaining == 0, err
	}
	return false, fmt.Errorf("missing historical observation %d", n)
}

// WAL overlaps also require identical CRS. Consecutive rows in a frame
// can reuse a full decoded page from the recovery workspace.
func (v *mappedChunk) matchesWALBody(row nativePartRow, want Record) (bool, error) {
	b, err := v.columnPage(row.column.diskPageRef, true)
	if err != nil {
		return false, err
	}
	if !pagedColumnScan(b) {
		stored, err := v.borrowColumnRow(row)
		if err != nil {
			return false, err
		}
		return stored.CRS == want.CRS && recordsEqual(stored, want), nil
	}

	shape, _, err := pagedTopology(b, row.kind)
	if err != nil {
		return false, err
	}
	same := row.time == want.Time && want.native != nil && row.kind == want.native.bodyKind() && sameTopology(shape, want.native.topology())
	var incoming []nativeAttr
	err = walkColumnScan(b, row, nil, true, func(first, total int, piece Record) error {
		o := piece.native
		if first == 0 {
			same = same && piece.CRS == want.CRS && want.native.memberCount() == total && slices.Equal(o.attrs, want.native.attrs)
		}
		var stored []nativeAttr
		for i := 0; same && i < o.memberCount(); i++ {
			got := o.memberAt(i, stored)
			stored = got.attrs
			p := want.native.memberAt(first+i, incoming)
			incoming = p.attrs
			same = math.Float64bits(got.x) == math.Float64bits(p.x) && math.Float64bits(got.y) == math.Float64bits(p.y) && slices.Equal(got.attrs, p.attrs)
		}
		return nil
	})
	return err == nil && same, err
}
func borrowedHistoryText(v []byte) string { return unsafe.String(unsafe.SliceData(v), len(v)) }
