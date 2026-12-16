// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"slices"
	"strings"
	"unsafe"
)

// Pin the allocation, never the mutable Head links or a whole Memory Part.
// The first reader must have space in R even while another stage still pays.
func (s *Store) borrowResident(n uint64, q *Query, projection *columnProjection) (Record, func(), bool, error) {
	s.indexMu.RLock()
	defer s.indexMu.RUnlock()
	r, page, ok := s.headRecord(n)
	b := s.budget
	if ok && q != nil {
		b.recent.reads[0].Add(1)
	}
	if !ok {
		for _, part := range s.parts {
			if b := part.part.bounds; b.first != 0 && (n < b.first || n > b.last) {
				if q != nil {
					q.probes.skipped++
				}
				continue
			}
			if q != nil {
				q.probes.visit(part)
			}
			if i, found := part.part.findLSN(n); found {
				r, page, ok = part.part.borrowed(i), part.part.rows[i].page, true
				if q != nil {
					b.recent.reads[1].Add(1)
				}
				break
			}
		}
	}
	if !ok {
		return Record{}, nil, false, nil
	}
	b.mu.Lock()
	if b.pinReadPage(page) {
		b.mu.Unlock()
		return r, func() { s.unpinReadPage(page) }, true, nil
	}
	b.mu.Unlock()
	// The reader may not hold a reference after dropping the index lock. Copy
	// the requested fields into request-owned storage under the query limit.
	charge := copySize(r, projection)
	if q != nil {
		if err := q.ReserveBytes(charge); err != nil {
			return Record{}, nil, false, err
		}
	}
	return ownedRecord(r, projection), func() {
		if q != nil {
			q.ReleaseBytes(charge)
		}
	}, true, nil
}

// The caller holds the ledger lock throughout the lookup and pin.
func (b *ledger) pinReadPage(page *memoryPage) bool {
	// Even another reader of the same page could keep the guard loan
	// outstanding after the original reader exits. Copy the projection.
	if b.progressUsed+b.installUsed != 0 {
		return false
	}
	if page.share.refs[retiredStage] == 0 {
		if page.bytes > b.longRoom(retiredStage) || !b.permit(retiredStage, page.bytes, false) {
			return false
		}
		before := b.free()
		page.share.add(b, retiredStage, page.bytes, 1)
		if b.free() < min(0, before) {
			page.share.drop(b, retiredStage, page.bytes, 1)
			return false
		}
	} else {
		page.share.add(b, retiredStage, page.bytes, 1)
	}
	b.commit(retiredStage)
	return true
}

func (s *Store) unpinReadPage(page *memoryPage) {
	b := s.budget
	b.mu.Lock()
	page.share.drop(b, retiredStage, page.bytes, 1)
	b.commit(retiredStage)
	b.mu.Unlock()
	s.signal()
}

// Only the selected observation escapes the lock. The projection can
// exclude the geometry and large unneeded columns of a scan.
func copySize(r Record, projection *columnProjection) int {
	o := r.native
	total := int(unsafe.Sizeof(Record{})) + int(unsafe.Sizeof(nativeObservation{})) + len(r.CRS)
	if p := o.pointPage; p != nil {
		for _, columns := range [][]memoryAttributeColumn{p.observation, p.point} {
			for j := range columns {
				if a, ok := columns[j].at(o.pointSlot); ok {
					total += int(unsafe.Sizeof(a)) + len(a.name) + len(a.text)
				}
			}
		}
		return total
	}
	total += attrsBytes(o.attrs) + attrsBytes(o.point.attrs)
	if m := o.columns; m != nil {
		total += int(unsafe.Sizeof(*m)) + m.shape.resident()
		if projection == nil || projection.xy {
			total += 8 * (len(m.x) + len(m.y))
		}
		for j := range m.attrs {
			if projection == nil || projection.wants(m.attrs[j].name) {
				total += memoryAttributeBytes(m.attrs[j : j+1 : j+1])
			}
		}
	}
	return total
}

func cloneAttrs(src []nativeAttr) []nativeAttr {
	if len(src) == 0 {
		return nil
	}
	out := make([]nativeAttr, len(src))
	for i, a := range src {
		a.name = strings.Clone(a.name)
		a.text = strings.Clone(a.text)
		out[i] = a
	}
	return out
}

func copyPointAttrs(src []memoryAttributeColumn, slot uint32) []nativeAttr {
	count := 0
	for j := range src {
		if _, ok := src[j].lookup(slot); ok {
			count++
		}
	}
	if count == 0 {
		return nil
	}
	attrs := appendMemoryAttributes(make([]nativeAttr, 0, count), src, slot)
	for j := range attrs {
		attrs[j].name = strings.Clone(attrs[j].name)
		attrs[j].text = strings.Clone(attrs[j].text)
	}
	return attrs
}

func ownedRecord(r Record, projection *columnProjection) Record {
	r.page = nil
	r.CRS = strings.Clone(r.CRS)
	src := r.native
	o := *src
	o.known = nil
	if p := o.pointPage; p != nil {
		o.point.x, o.point.y = p.x[o.pointSlot], p.y[o.pointSlot]
		o.attrs = copyPointAttrs(p.observation, o.pointSlot)
		o.point.attrs = copyPointAttrs(p.point, o.pointSlot)
		o.pointPage = nil
		o.pointSlot = 0
	} else {
		o.attrs = cloneAttrs(src.attrs)
		o.point.attrs = cloneAttrs(src.point.attrs)
	}
	if m := src.columns; m != nil {
		columns := &memberColumns{count: uint32(m.len()), shape: m.shape.clone()}
		if projection == nil || projection.xy {
			columns.x, columns.y = slices.Clone(m.x), slices.Clone(m.y)
		}
		n := 0
		for j := range m.attrs {
			if projection == nil || projection.wants(m.attrs[j].name) {
				n++
			}
		}
		if n > 0 {
			columns.attrs = make([]memoryAttributeColumn, 0, n)
		}
		for _, a := range m.attrs {
			if projection != nil && !projection.wants(a.name) {
				continue
			}
			a.name = strings.Clone(a.name)
			a.present = slices.Clone(a.present)
			a.rank = slices.Clone(a.rank)
			a.positions = slices.Clone(a.positions)
			a.numbers = slices.Clone(a.numbers)
			a.texts = slices.Clone(a.texts)
			for j := range a.texts {
				a.texts[j] = strings.Clone(a.texts[j])
			}
			columns.attrs = append(columns.attrs, a)
		}
		o.columns = columns
		if projection == nil {
			columns.finish()
		}
	}
	o.retainedBytes = o.measureResident()
	r.native = &o
	return r
}
