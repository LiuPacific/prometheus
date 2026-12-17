// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"hash/crc32"
	"math"
	"math/bits"
	"slices"

	"google.golang.org/protobuf/encoding/protowire"
)

// A large scan has one index row, one LSN and several independently
// projectable column pages. Its first page owns CRS and observation fields.
// Page ends are written last so even a large text value can stream directly.
const (
	diskScanMagic   = "GP28"
	diskShapeMagic  = "GP32"
	shapeHeaderSize = 17
)

func pagedColumnScan(b []byte) bool {
	return len(b) >= 4 && (string(b[:4]) == diskScanMagic || string(b[:4]) == diskShapeMagic)
}

func writeColumnScan(out *diskPageOutput, r Record) error {
	n := r.native.memberCount()
	return writePagedScan(out, n, r.wireBodySize(), r.native.topology(), func(emit func(Record) error) error {
		piece := r
		for lo := 0; lo < max(n, 1); lo += scanPageMembers {
			o := &nativeObservation{scan: true}
			if lo == 0 {
				o.attrs = r.native.attrs
			} else {
				piece.CRS = ""
			}
			o.columns = diskMemberPage(r.native.columns, lo/scanPageMembers)
			piece.native = o
			if err := emit(piece); err != nil {
				return err
			}
		}
		return nil
	})
}

// A paged scan spans consecutive ordered member slices.
// emit consumes each page synchronously, including all borrowed text.
func writePagedScan(out *diskPageOutput, n, wire int, shape *topology, walk func(emit func(Record) error) error) error {
	if n > math.MaxUint32 || wire > math.MaxUint32 {
		return errNativePart
	}
	var header [shapeHeaderSize]byte
	length := 12
	copy(header[:], diskScanMagic)
	if shape != nil {
		if !shape.valid(n) || len(shape.data) > math.MaxUint32 {
			return errNativePart
		}
		copy(header[:], diskShapeMagic)
		header[12] = shape.kind
		little.PutUint32(header[13:], uint32(len(shape.data)))
		length = shapeHeaderSize
	}
	little.PutUint32(header[4:], uint32(n))
	little.PutUint32(header[8:], uint32(wire))
	if _, err := out.Write(header[:length]); err != nil {
		return err
	}
	sum := crc32.Checksum(header[:length], checksums)
	if shape != nil {
		if _, err := out.Write(shape.data); err != nil {
			return err
		}
		sum = crc32.Update(sum, checksums, shape.data)
	}
	ends := make([]byte, 0, 8*((n+scanPageMembers-1)/scanPageMembers)+4)
	first := 0
	err := walk(func(piece Record) error {
		members := piece.native.memberCount()
		if members != min(n-first, scanPageMembers) || members == 0 && n != 0 {
			return errNativePart
		}
		if err := writeDiskColumns(out, []Record{piece}); err != nil {
			return err
		}
		ends = little.AppendUint64(ends, out.size)
		first += members
		return nil
	})
	if err != nil {
		return err
	}
	if first != n {
		return errNativePart
	}
	sum = crc32.Update(sum, checksums, ends)
	_, err = out.Write(little.AppendUint32(ends, sum))
	return err
}

// The 256-member page boundary always aligns with a bitmap word. Reuse its
// words and packed value slices directly, rebasing only sparse position lists.
func diskMemberPage(m *memberColumns, index int) *memberColumns {
	lo := index * scanPageMembers
	hi := min(lo+scanPageMembers, m.len())
	page := &memberColumns{x: m.x[lo:hi], y: m.y[lo:hi]}
	for i := range m.attrs {
		c := &m.attrs[i]
		local := memoryAttributeColumn{name: c.name, isText: c.isText}
		start, end := lo, hi
		switch {
		case len(c.positions) > 0:
			start, _ = slices.BinarySearch(c.positions, uint32(lo))
			end, _ = slices.BinarySearch(c.positions, uint32(hi))
			if start == end {
				continue
			}
			local.positions = make([]uint32, end-start)
			for j, pos := range c.positions[start:end] {
				local.positions[j] = pos - uint32(lo)
			}
		case len(c.present) > 0:
			local.present = c.present[lo/64 : (hi+63)/64]
			start = -1
			for j, word := range local.present {
				if start < 0 && word != 0 {
					start, _ = c.lookup(uint32(lo + 64*j + bits.TrailingZeros64(word)))
					end = start
				}
				end += bits.OnesCount64(word)
			}
			if start < 0 {
				continue
			}
		}
		if c.isText {
			local.texts = c.texts[start:end]
		} else {
			local.numbers = c.numbers[start:end]
		}
		page.attrs = append(page.attrs, local)
	}
	return page
}

// Keep at most one decoded page live during recovery and comparisons. All
// strings can borrow the mapping only for a synchronous, non-escaping visit.
func walkColumnScan(b []byte, row nativePartRow, q *Query, borrow bool, visit func(first, total int, piece Record) error) error {
	return readScanPages(b, row, q, borrow, nil, nil, visit)
}

// The outer header owns geometry membership. Inner CP pages only carry
// positions, and a page boundary has no bearing on line or ring boundaries.
// All returned slices borrow the immutable mapped extent.
func pagedTopology(b []byte, kind byte) (*topology, int, error) {
	if len(b) < 24 {
		return nil, 0, errNativePart
	}
	n := int(little.Uint32(b[4:]))
	if string(b[:4]) == diskScanMagic && kind == scanBody && n > scanPageMembers {
		return nil, 12, nil
	}
	if string(b[:4]) != diskShapeMagic || b[12] != kind {
		return nil, 0, errNativePart
	}
	length := int(little.Uint32(b[13:]))
	if length > len(b)-shapeHeaderSize {
		return nil, 0, errNativePart
	}
	end := shapeHeaderSize + length
	t := &topology{kind: kind, data: b[shapeHeaderSize:end]}
	if !t.valid(n) {
		return nil, 0, errNativePart
	}
	return t, end, nil
}

func readScanPages(b []byte, row nativePartRow, q *Query, borrow bool, match *historyComparison, dest *memberColumns, visit func(first, total int, piece Record) error) error {
	if row.column.count != 1 {
		return errNativePart
	}
	shape, header, err := pagedTopology(b, row.kind)
	if err != nil {
		return err
	}
	if match != nil {
		match.same = match.same && sameTopology(shape, match.want.topology())
	}
	row.kind = scanBody
	n, wire := int(little.Uint32(b[4:])), int(little.Uint32(b[8:]))
	pages := max(1, (n+scanPageMembers-1)/scanPageMembers)
	end := len(b) - 4 - pages*8
	if end < header || n > len(b)*64 {
		return errNativePart
	}
	ends := b[end : len(b)-4]
	if crc32.Update(crc32.Checksum(b[:header], checksums), checksums, ends) != little.Uint32(b[len(b)-4:]) {
		return errNativePart
	}
	if q != nil {
		// Charge the original logical observation once. The repeated page
		// framing does not count as a new observation or a new query result.
		if err := spend(&q.left.MaxBytes, uint64(wire), "observation bytes"); err != nil {
			return err
		}
		if n > q.left.MaxMembers {
			return ErrQueryLimit
		}
	}
	// A GP32 reader knows the complete extent after checking the header.
	// Decode each dense page straight into its final coordinate slices.
	// No interleaved point attributes or temporary scan copies are needed.
	var pageReader *shapeReadPage
	if dest != nil && shape != nil {
		if q != nil {
			if err := q.reserveRead(16 * uint64(n)); err != nil {
				return err
			}
		}
		coords := make([]float64, 2*n)
		dest.x, dest.y = coords[:n:n], coords[n:]
		pageReader = new(shapeReadPage)
	}
	// An index proof applies to exactly this LSN and schema. Page zero
	// still supplies observation attributes and CRS when no points match.
	// Retain logical scan limits, but allocate only the selected pages.
	var ids []uint32
	outputCount := n
	if q != nil && shape == nil && q.scanOrdinals != nil {
		ids = q.scanOrdinals
		if len(ids) > 0 && uint64(ids[len(ids)-1]) >= uint64(n) {
			return errNativePart
		}
		outputCount = selectedPageMembers(ids, n)
	}
	outputStart := 0
	start := uint64(header)
	geometry := 0
	metaSize := 0
	var types map[string]bool
	for i := range pages {
		stop := little.Uint64(ends[i*8:])
		if stop <= start || stop > uint64(end) {
			return errNativePart
		}
		page := b[start:stop]
		start = stop
		if len(page) < 8 || little.Uint32(page[4:]) != 1 {
			return errNativePart
		}
		if ids != nil {
			lo := i * scanPageMembers
			hi := min(n, lo+scanPageMembers)
			if i > 0 && (len(ids) == 0 || int(ids[0]) >= hi) {
				if err := spend(&q.left.MaxMembers, uint64(hi-lo), "members"); err != nil {
					return err
				}
				continue
			}
			// Rebase just this page's ordinals into the densely packed result.
			for len(ids) > 0 && int(ids[0]) < hi {
				ids[0] -= uint32(lo - outputStart)
				ids = ids[1:]
			}
		}
		if match != nil {
			if err := match.page(page, row, 0, i*scanPageMembers, n); err != nil {
				return err
			}
			continue
		}
		var rec Record
		switch {
		case pageReader != nil:
			lo := i * scanPageMembers
			hi := min(lo+scanPageMembers, n)
			*pageReader = shapeReadPage{columns: memberColumns{x: dest.x[lo:hi:hi], y: dest.y[lo:hi:hi]}}
			var remaining int
			if q != nil {
				remaining, q.left.MaxBytes = q.left.MaxBytes, math.MaxInt
			}
			rows, err := readColumnSlice(page, 0, 1, columnReader{q: q, shape: pageReader})
			if q != nil {
				q.left.MaxBytes = remaining
			}
			if err != nil {
				return err
			}
			rec = rows[0]
		case q != nil:
			remaining := q.left.MaxBytes
			q.left.MaxBytes = math.MaxInt // The parent already paid the logical byte charge.
			var err error
			rec, err = decodeColumnRow(page, 0, q)
			q.left.MaxBytes = remaining
			if err != nil {
				return err
			}
		default:
			rows, err := readColumnPage(page, -1, nil, borrow)
			if err != nil {
				return err
			}
			rec = rows[0]
		}
		if err := checkColumnRecord(row, rec); err != nil {
			return err
		}
		o := rec.native
		lo := i * scanPageMembers
		if o.memberCount() != min(scanPageMembers, n-lo) || o.columns == nil || shape != nil && len(o.columns.attrs) != 0 {
			return errNativePart
		}
		if i == 0 {
			metaSize = 2 + protowire.SizeVarint(uint64(row.time)) + wireAttrsSize(o.attrs)
		} else if rec.CRS != "" || len(o.attrs) > 0 {
			return errNativePart
		}
		if q == nil {
			geometry += o.geometrySize()
			for _, field := range o.columns.attrs {
				if types == nil {
					types = make(map[string]bool)
				}
				if text, ok := types[field.name]; ok && text != field.isText {
					return errNativePart
				}
				types[field.name] = field.isText
			}
		}
		if visit != nil {
			if err := visit(outputStart, outputCount, rec); err != nil {
				return err
			}
			outputStart += o.memberCount()
		}
	}
	if shape != nil {
		geometry = 1 + len(shape.data) + 16*n
	}
	if start != uint64(end) || q == nil && match == nil && metaSize+protowire.SizeBytes(geometry) != wire {
		return errNativePart
	}
	return nil
}

// The first page is unconditional. Each later page contributes at most
// once, irrespective of how many of its members are grid candidates.
func selectedPageMembers(ids []uint32, total int) int {
	count, last := min(total, scanPageMembers), 0
	for _, id := range ids {
		page := int(id) / scanPageMembers
		if page != last {
			count += min(scanPageMembers, total-page*scanPageMembers)
			last = page
		}
	}
	return count
}

func readColumnScan(b []byte, row nativePartRow, q *Query) (Record, error) {
	m := new(memberColumns)
	result := Record{
		SeriesID: row.id, Time: row.time, Series: string(row.series),
		native: &nativeObservation{scan: true, columns: m},
	}
	fields := make(map[string]int)
	err := readScanPages(b, row, q, false, nil, m, func(first, total int, piece Record) error {
		if first == 0 {
			m.count = uint32(total)
			result.CRS = piece.CRS
			result.native.attrs = piece.native.attrs
		}
		if row.kind > scanBody {
			return nil
		}
		return appendDiskMemberPage(m, piece.native.columns, first, fields, q)
	})
	if err != nil {
		return Record{}, err
	}
	if row.kind > scanBody {
		// The walk checked the extent, type and topology. Never let a mapped
		// slice outlive the read lease, even for a single-page geometry.
		data := b[shapeHeaderSize : shapeHeaderSize+int(little.Uint32(b[13:]))]
		t := &topology{kind: row.kind, data: data}
		if q != nil {
			if err := q.reserveRead(uint64(t.residentSize())); err != nil {
				return Record{}, err
			}
		}
		t.data = slices.Clone(data)
		m.shape = t
		result.native.scan = false
	}
	m.finish()
	if q == nil || q.projection == nil && q.scanOrdinals == nil {
		result.native.finishSizes()
		if result.wireBodySize() != int(little.Uint32(b[8:])) {
			return Record{}, errNativePart
		}
	}
	return result, nil
}

func appendDiskMemberPage(dst, src *memberColumns, lo int, fields map[string]int, q *Query) error {
	if len(src.x) > 0 {
		if dst.x == nil {
			if q != nil {
				if err := q.reserveRead(16 * uint64(dst.count)); err != nil {
					return err
				}
			}
			dst.x = make([]float64, dst.count)
			dst.y = make([]float64, dst.count)
		}
		copy(dst.x[lo:], src.x)
		copy(dst.y[lo:], src.y)
	}
	for j := range src.attrs {
		c := &src.attrs[j]
		i, ok := fields[c.name]
		if !ok {
			i = len(dst.attrs)
			fields[c.name] = i
			dst.attrs = append(dst.attrs, memoryAttributeColumn{name: c.name, isText: c.isText})
		}
		target := &dst.attrs[i]
		if target.isText != c.isText {
			return errNativePart
		}
		if q != nil {
			if err := q.reserveRead(uint64(32*len(c.numbers) + 48*len(c.texts))); err != nil {
				return err
			}
		}
		switch {
		case len(c.positions) > 0:
			for _, pos := range c.positions {
				target.positions = append(target.positions, uint32(lo)+pos)
			}
		case len(c.present) > 0:
			for j, word := range c.present {
				for word != 0 {
					target.positions = append(target.positions, uint32(lo+64*j+bits.TrailingZeros64(word)))
					word &= word - 1
				}
			}
		default:
			for j := range src.len() {
				target.positions = append(target.positions, uint32(lo+j))
			}
		}
		target.numbers = append(target.numbers, c.numbers...)
		target.texts = append(target.texts, c.texts...)
	}
	return nil
}
