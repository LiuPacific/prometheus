// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"unsafe"
)

// A page is indivisible in Q. In I and A only its first row must be able
// to advance. Queue descriptors, labels and planning space are never charged
// against the Active limit. A single oversize observation can bypass A.
func (o StoreOptions) fitsInput(payload, block, n int) bool {
	q := payload + block + n*o.queueReservationBytes()
	if q > o.WriteQueueBytes || q > o.MemoryBytes-o.onlineMinimum()+progressBytes {
		return false
	}
	first := headBaseBytes + headRowBytes
	if o.ParallelParts {
		if n > 1 && (payload+partIndexSize(1, 1, 1) > o.MemoryPartMaxBytes || payload+partBuildBytes(1, 1, 1) > o.MemoryPartsBytes) {
			return false
		}
		first = 0
	} else if payload+first > o.ActiveHeadBytes {
		if n > 1 {
			return false
		}
		first = 0
	}
	return o.Durability != "wal" || payload+block+first+o.walDescriptorBytes()+walItemBytes+walFreshBytes <= o.WALInflightBytes
}

func (o StoreOptions) fitsPointPage(p *memoryPage, n int) bool {
	block := blockBytes + n*(queueRowBytes+int(unsafe.Sizeof(nativeObservation{})))
	if p.inputs != nil {
		block += int(unsafe.Sizeof(*p.inputs))
	}
	return o.fitsInput(p.bytes, block, n) && (n == 1 || p.bytes+block <= o.InputFragmentBytes)
}

// Retain incoming Point pages when possible. Split on observation boundaries
// only when a fragment or the static single-row path cannot accept the page.
func packPointRows(rows []Record, o StoreOptions, reserve nativeReservation) error {
	for len(rows) > 0 {
		if page := rows[0].pointStorage(); page != nil {
			group := rows[:len(page.x)]
			if o.fitsPointPage(page, len(group)) {
				rows = rows[len(group):]
				continue
			}
			// An unusually small store budget may require an admission boundary
			// inside the decoded page. Detach the rows before repacking smaller pages.
			values := 0
			for _, cols := range [][]memoryAttributeColumn{page.observation, page.point} {
				for _, c := range cols {
					values += len(c.numbers) + len(c.texts)
				}
			}
			if err := reserve.take(2*values*int(unsafe.Sizeof(nativeAttr{})) + len(group)*int(unsafe.Sizeof(nativeObservation{}))); err != nil {
				return err
			}
			for j := range group {
				group[j].native = group[j].native.expandedPoint()
			}
		}
		if rows[0].native == nil || rows[0].native.columns != nil {
			rows = rows[1:]
			continue
		}
		points := [memoryPointPageRows]*nativeObservation{}
		n, work := 0, 0
		for _, r := range rows {
			obs := r.native
			if obs == nil || obs.columns != nil || obs.pointPage != nil || n == len(points) {
				break
			}
			extra := 128 + 384*(len(obs.attrs)+len(obs.point.attrs))
			if work+extra+(n+1)*(queueRowBytes+o.queueReservationBytes()) > o.WriteQueueBytes ||
				work+extra+(n+1)*queueRowBytes > o.InputFragmentBytes {
				break
			}
			work += extra
			points[n] = obs
			n++
		}
		if n < 2 {
			// A single point has no repeated column names or missing value slots.
			rows = rows[1:]
			continue
		}
		if err := reserve.take(work + 1024); err != nil {
			return err
		}
		page := buildMemoryPointPage(points[:n])
		if o.fitsPointPage(page, n) {
			for j, o := range points[:n] {
				o.point = nativePoint{}
				o.attrs = nil
				o.pointPage = page
				o.pointSlot = uint32(j)
				o.retainedBytes = int(unsafe.Sizeof(*o))
			}
		}
		// Any borrowed strings were reserved while parsing the original request.
		_ = reserve.take(-max(0, work+1024-page.bytes))
		rows = rows[n:]
	}
	return nil
}

// Each Point slot keeps its immutable columns alive independently of the
// request. The page is released only after the last stage drops its reference.
func (r Record) pointStorage() *memoryPage {
	if r.native == nil {
		return nil
	}
	return r.native.pointPage
}

func (o *nativeObservation) expandedPoint() *nativeObservation {
	if o == nil || o.pointPage == nil {
		return o
	}
	tmp := *o
	tmp.attrs = appendMemoryAttributes(nil, o.pointPage.observation, o.pointSlot)
	tmp.point = o.memberAt(0, nil)
	tmp.pointPage = nil
	tmp.pointSlot = 0
	tmp.retainedBytes = tmp.measureResident()
	return &tmp
}
