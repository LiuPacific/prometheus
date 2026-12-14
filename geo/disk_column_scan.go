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
const diskScanMagic = "GP28"

func pagedColumnScan(b []byte) bool {
	return len(b) >= 4 && string(b[:4]) == diskScanMagic
}

func writeColumnScan(out *diskPageOutput, r Record) error {
	n := r.native.memberCount()
	return writePagedScan(out, n, r.wireBodySize(), func(emit func(Record) error) error {
		piece := r
		for lo := 0; lo < n; lo += scanPageMembers {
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
func writePagedScan(out *diskPageOutput, n, wire int, walk func(emit func(Record) error) error) error {
	if n > math.MaxUint32 || wire > math.MaxUint32 {
		return errNativePart
	}
	var header [12]byte
	copy(header[:], diskScanMagic)
	little.PutUint32(header[4:], uint32(n))
	little.PutUint32(header[8:], uint32(wire))
	if _, err := out.Write(header[:]); err != nil {
		return err
	}
	ends := make([]byte, 0, 8*((n+scanPageMembers-1)/scanPageMembers)+4)
	first := 0
	err := walk(func(piece Record) error {
		members := piece.native.memberCount()
		if members != min(n-first, scanPageMembers) || members == 0 {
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
	sum := crc32.Update(crc32.Checksum(header[:], checksums), checksums, ends)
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
	return readScanPages(b, row, q, borrow, nil, visit)
}

func readScanPages(b []byte, row nativePartRow, q *Query, borrow bool, match *historyComparison, visit func(first, total int, piece Record) error) error {
	if len(b) < 24 || row.kind != scanBody || row.column.count != 1 {
		return errNativePart
	}
	n, wire := int(little.Uint32(b[4:])), int(little.Uint32(b[8:]))
	pages := (n + scanPageMembers - 1) / scanPageMembers
	end := len(b) - 4 - pages*8
	if n <= scanPageMembers || end < 12 || n > len(b)*64 {
		return errNativePart
	}
	ends := b[end : len(b)-4]
	if crc32.Update(crc32.Checksum(b[:12], checksums), checksums, ends) != little.Uint32(b[len(b)-4:]) {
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
	start := uint64(12)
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
		if match != nil {
			if err := match.page(page, row, 0, i*scanPageMembers, n); err != nil {
				return err
			}
			continue
		}
		var rec Record
		if q != nil {
			remaining := q.left.MaxBytes
			q.left.MaxBytes = wire
			var err error
			rec, err = decodeColumnRow(page, 0, q)
			q.left.MaxBytes = remaining
			if err != nil {
				return err
			}
		} else {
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
		if o.memberCount() != min(scanPageMembers, n-lo) || o.columns == nil {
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
			if err := visit(lo, n, rec); err != nil {
				return err
			}
		}
	}
	if start != uint64(end) || q == nil && match == nil && metaSize+protowire.SizeBytes(geometry) != wire {
		return errNativePart
	}
	return nil
}

func readColumnScan(b []byte, row nativePartRow, q *Query) (Record, error) {
	m := new(memberColumns)
	result := Record{
		SeriesID: row.id, Time: row.time, Series: string(row.series),
		native: &nativeObservation{scan: true, columns: m},
	}
	fields := make(map[string]int)
	err := walkColumnScan(b, row, q, false, func(first, total int, piece Record) error {
		if first == 0 {
			m.count = total
			result.CRS = piece.CRS
			result.native.attrs = piece.native.attrs
		}
		return appendDiskMemberPage(m, piece.native.columns, first, fields, q)
	})
	if err != nil {
		return Record{}, err
	}
	m.finish()
	if q == nil || q.projection == nil {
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
