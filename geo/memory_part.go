// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"cmp"
	"slices"
	"sort"
	"time"
	"unsafe"
)

const memoryPointPageRows = 256

// memoryPart is immutable after construction. Its primary index is ordered by
// window, series, timestamp and publication sequence. byLSN contains positions
// in that index, ordered by publication sequence. Labels belong to the Store's
// series dictionary and are not charged again here.
//
// The Store owns publication and reader references. It charges indexBytes for
// each retained part and page.bytes once for each distinct retained page. bytes
// is the standalone total; adding it across merged parts would double-charge
// shared pages. sourceBytes describes scan/opaque bodies borrowed from the input
// rows, which remain immutable for as long as a part or reader references them.
type memoryPart struct {
	rows        []memoryPartRow
	byLSN       []int
	windows     []memoryPartWindow
	pages       []*memoryPage
	oldest      time.Time
	indexBytes  int
	bytes       int
	sourceBytes int
}

type memoryPartRow struct {
	series   string
	crs      string
	time     int64
	seriesID uint64
	sequence uint64
	page     *memoryPage
	slot     uint32
}

type memoryPartWindow struct {
	window     int64
	start, end int
}

// memoryPage owns immutable geometry independently of a part's indexes. A
// Point page contains only columns, never one nativeObservation per row. A scan
// page retains the complete original observation, including an empty scan.
// Opaque pages retain the exact historical wire body without normalizing it.
type memoryPage struct {
	x, y        []float64
	observation []memoryAttributeColumn
	point       []memoryAttributeColumn
	scan        *nativeObservation
	body        []byte
	bytes       int
	sourceBytes int
}

// Attribute values are packed in increasing row order. The presence bitmap
// distinguishes missing values from zero/empty strings; positions locate values
// without expanding a rare field to a full column of zero values. Numeric bits
// are never converted through floating point, preserving NaN payloads.
type memoryAttributeColumn struct {
	name      string
	isText    bool
	present   []uint64
	positions []uint32
	numbers   []uint64
	texts     []string
}

type memoryAttributeKey struct {
	name   string
	isText bool
}

// memoryRecordScratch permits a disk writer to reconstruct successive Point
// rows without retaining or allocating a native observation for each row.
// Returned records borrow this scratch until the next recordInto call. Scan
// and opaque records borrow their immutable page instead.
type memoryRecordScratch struct {
	observation      nativeObservation
	observationAttrs []nativeAttr
	pointAttrs       []nativeAttr
}

// estimateMemoryPartBytes bounds new storage and construction scratch. Borrowed
// input strings, scan members and opaque bodies are already owned by the caller
// and are not allocated again. This calculation never walks scan members.
// Sparse Point columns are bounded by the number of present attributes rather
// than the product of all field names and all observations.
func estimateMemoryPartBytes(rows []residentRow) int {
	// Besides the sorted clone, the coordinator holds an exactly sized input
	// buffer until construction finishes. Include both even for empty scans.
	perRow := 2*int(unsafe.Sizeof(residentRow{})) + int(unsafe.Sizeof(memoryPartRow{})) +
		int(unsafe.Sizeof(memoryPage{})) + 2*int(unsafe.Sizeof(memoryPartWindow{})) + 192
	// Cover the small-map minimum buckets and sorting stack even for a
	// one-row part; the per-row term covers their growth for larger parts.
	n := 4096 + int(unsafe.Sizeof(memoryPart{})) + len(rows)*perRow
	for _, row := range rows {
		if o := row.record.native; row.record.Body == nil && o != nil && !o.scan {
			// One unique column per attribute is the worst case. Include its
			// bitmap, sparse values and temporary field lookup map, with slack
			// for allocator classes and map bucket growth.
			n += 32 + 384*(len(o.attrs)+len(o.point.attrs))
		}
	}
	return n
}

// buildMemoryPart reads immutable rows without changing their order or bodies.
// The Store must reserve construction memory before calling it. Observations in
// a Store have unique LSNs; key deduplication belongs to the commit coordinator.
func buildMemoryPart(rows []residentRow, oldest time.Time) *memoryPart {
	return buildMemoryPartMeasured(rows, oldest, nil)
}

// buildMemoryPartMeasured reports completed stages to an optional observer.
// The observer receives the stage's start time and must not retain input rows.
func buildMemoryPartMeasured(rows []residentRow, oldest time.Time, observe func(stage string, started time.Time)) *memoryPart {
	p := &memoryPart{oldest: oldest}
	started := time.Now()
	ordered := slices.Clone(rows)
	slices.SortFunc(ordered, func(a, b residentRow) int {
		return compareMemoryKeys(geoWindow(a.record.Time), a.record.Series, a.record.Time, a.lsn,
			geoWindow(b.record.Time), b.record.Series, b.record.Time, b.lsn)
	})
	if observe != nil {
		observe("sort", started)
	}
	started = time.Now()
	p.rows = make([]memoryPartRow, len(ordered))
	p.byLSN = make([]int, len(ordered))
	var scans map[*nativeObservation]*memoryPage
	var pointRows []int
	var points []*nativeObservation
	finishPoints := func() {
		if len(points) == 0 {
			return
		}
		page := buildMemoryPointPage(points)
		p.pages = append(p.pages, page)
		for slot, index := range pointRows {
			p.rows[index].page = page
			p.rows[index].slot = uint32(slot)
		}
		clear(points)
		points, pointRows = points[:0], pointRows[:0]
	}
	for i, row := range ordered {
		r := row.record
		p.rows[i] = memoryPartRow{series: r.Series, crs: r.CRS, time: r.Time, seriesID: r.SeriesID, sequence: row.lsn}
		p.byLSN[i] = i
		switch {
		case r.Body != nil || r.native == nil:
			page := &memoryPage{body: r.Body, sourceBytes: cap(r.Body)}
			page.bytes = int(unsafe.Sizeof(*page)) + page.sourceBytes
			p.rows[i].page = page
			p.pages = append(p.pages, page)
		case r.native.scan:
			if scans == nil {
				scans = make(map[*nativeObservation]*memoryPage)
			}
			page := scans[r.native]
			if page == nil {
				page = &memoryPage{scan: r.native, sourceBytes: r.nativeBytes()}
				page.bytes = int(unsafe.Sizeof(*page)) + page.sourceBytes
				scans[r.native] = page
				p.pages = append(p.pages, page)
			}
			p.rows[i].page = page
		default:
			pointRows = append(pointRows, i)
			points = append(points, r.native)
			if len(points) == memoryPointPageRows {
				finishPoints()
			}
		}
	}
	finishPoints()
	if observe != nil {
		observe("encode", started)
	}
	started = time.Now()
	// This sorts only the compact LSN lookup, never the geometry again.
	slices.SortFunc(p.byLSN, func(a, b int) int { return cmp.Compare(p.rows[a].sequence, p.rows[b].sequence) })
	p.finishIndex()
	if observe != nil {
		observe("index", started)
	}
	return p
}

func buildMemoryPointPage(points []*nativeObservation) *memoryPage {
	p := &memoryPage{x: make([]float64, len(points)), y: make([]float64, len(points))}
	for i, point := range points {
		p.x[i], p.y[i] = point.point.x, point.point.y
	}
	p.observation = buildMemoryAttributeColumns(points, false)
	p.point = buildMemoryAttributeColumns(points, true)
	p.bytes = int(unsafe.Sizeof(*p)) + 8*(cap(p.x)+cap(p.y)) +
		memoryAttributeBytes(p.observation) + memoryAttributeBytes(p.point)
	return p
}

func buildMemoryAttributeColumns(points []*nativeObservation, members bool) []memoryAttributeColumn {
	attrs := func(o *nativeObservation) []nativeAttr {
		if members {
			return o.point.attrs
		}
		return o.attrs
	}
	counts := make(map[memoryAttributeKey]int)
	for _, point := range points {
		for _, a := range attrs(point) {
			counts[memoryAttributeKey{a.name, a.isText}]++
		}
	}
	columns := make([]memoryAttributeColumn, 0, len(counts))
	for key, count := range counts {
		column := memoryAttributeColumn{name: key.name, isText: key.isText,
			present: make([]uint64, (len(points)+63)/64), positions: make([]uint32, 0, count)}
		if key.isText {
			column.texts = make([]string, 0, count)
		} else {
			column.numbers = make([]uint64, 0, count)
		}
		counts[key] = len(columns)
		columns = append(columns, column)
	}
	for row, point := range points {
		for _, a := range attrs(point) {
			column := &columns[counts[memoryAttributeKey{a.name, a.isText}]]
			column.present[row/64] |= uint64(1) << (row % 64)
			column.positions = append(column.positions, uint32(row))
			if a.isText {
				column.texts = append(column.texts, a.text)
			} else {
				column.numbers = append(column.numbers, a.bits)
			}
		}
	}
	slices.SortFunc(columns, func(a, b memoryAttributeColumn) int {
		if c := cmp.Compare(a.name, b.name); c != 0 {
			return c
		}
		if a.isText == b.isText {
			return 0
		}
		if a.isText {
			return 1
		}
		return -1
	})
	return columns
}

func memoryAttributeBytes(columns []memoryAttributeColumn) int {
	n := cap(columns) * int(unsafe.Sizeof(memoryAttributeColumn{}))
	for _, c := range columns {
		n += len(c.name) + 8*cap(c.present) + 4*cap(c.positions) + 8*cap(c.numbers) + 16*cap(c.texts)
		for _, text := range c.texts {
			n += len(text)
		}
	}
	return n
}

func appendMemoryAttributes(dst []nativeAttr, columns []memoryAttributeColumn, row uint32) []nativeAttr {
	for _, c := range columns {
		if c.present[row/64]&(uint64(1)<<(row%64)) == 0 {
			continue
		}
		at := sort.Search(len(c.positions), func(i int) bool { return c.positions[i] >= row })
		a := nativeAttr{name: c.name, isText: c.isText}
		if c.isText {
			a.text = c.texts[at]
		} else {
			a.bits = c.numbers[at]
		}
		dst = append(dst, a)
	}
	return dst
}

func (p *memoryPart) count() int {
	if p == nil {
		return 0
	}
	return len(p.rows)
}

func (p *memoryPart) metadata(i int) Record {
	r := &p.rows[i]
	return Record{SeriesID: r.seriesID, Series: r.series, Time: r.time, CRS: r.crs}
}

func (p *memoryPart) record(i int) Record {
	if page := p.rows[i].page; page.scan != nil || len(page.x) == 0 {
		r := p.metadata(i)
		r.native, r.Body = page.scan, page.body
		return r
	}
	return p.recordInto(i, new(memoryRecordScratch))
}

func (p *memoryPart) recordInto(i int, scratch *memoryRecordScratch) Record {
	r := p.metadata(i)
	row := &p.rows[i]
	page := row.page
	if page.scan != nil || len(page.x) == 0 {
		r.native, r.Body = page.scan, page.body
		return r
	}
	// Clear old string references even when the next row has fewer attributes.
	clear(scratch.observationAttrs)
	clear(scratch.pointAttrs)
	scratch.observationAttrs = appendMemoryAttributes(scratch.observationAttrs[:0], page.observation, row.slot)
	scratch.pointAttrs = appendMemoryAttributes(scratch.pointAttrs[:0], page.point, row.slot)
	scratch.observation = nativeObservation{
		point: nativePoint{x: page.x[row.slot], y: page.y[row.slot], attrs: scratch.pointAttrs},
		attrs: scratch.observationAttrs,
	}
	scratch.observation.finishSizes()
	r.native = &scratch.observation
	return r
}

func (p *memoryPart) lsn(i int) uint64 { return p.rows[i].sequence }

func (p *memoryPart) findLSN(sequence uint64) (int, bool) {
	if p == nil {
		return 0, false
	}
	i := sort.Search(len(p.byLSN), func(i int) bool { return p.lsn(p.byLSN[i]) >= sequence })
	if i == len(p.byLSN) || p.lsn(p.byLSN[i]) != sequence {
		return 0, false
	}
	return p.byLSN[i], true
}

func (p *memoryPart) visitSeries(series string, mint, maxt int64, through uint64, visit func(int64, uint64) error) error {
	if p == nil || maxt < mint {
		return nil
	}
	first, last := geoWindow(mint), geoWindow(maxt)
	wi := sort.Search(len(p.windows), func(i int) bool { return p.windows[i].window >= first })
	for ; wi < len(p.windows) && p.windows[wi].window <= last; wi++ {
		w := p.windows[wi]
		begin := w.start + sort.Search(w.end-w.start, func(i int) bool {
			r := &p.rows[w.start+i]
			return r.series > series || r.series == series && r.time >= mint
		})
		for i := begin; i < w.end; i++ {
			r := &p.rows[i]
			if r.series != series || r.time > maxt {
				break
			}
			if r.sequence <= through {
				if err := visit(r.time, r.sequence); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func compareMemoryKeys(aw int64, as string, at int64, an uint64, bw int64, bs string, bt int64, bn uint64) int {
	if c := cmp.Compare(aw, bw); c != 0 {
		return c
	}
	if c := cmp.Compare(as, bs); c != 0 {
		return c
	}
	if c := cmp.Compare(at, bt); c != 0 {
		return c
	}
	return cmp.Compare(an, bn)
}

func (p *memoryPart) finishIndex() {
	for i, r := range p.rows {
		window := geoWindow(r.time)
		if len(p.windows) == 0 || p.windows[len(p.windows)-1].window != window {
			p.windows = append(p.windows, memoryPartWindow{window: window, start: i})
		}
		p.windows[len(p.windows)-1].end = i + 1
	}
	p.indexBytes = int(unsafe.Sizeof(*p)) + cap(p.rows)*int(unsafe.Sizeof(memoryPartRow{})) +
		cap(p.byLSN)*int(unsafe.Sizeof(int(0))) + cap(p.windows)*int(unsafe.Sizeof(memoryPartWindow{})) +
		cap(p.pages)*int(unsafe.Sizeof((*memoryPage)(nil)))
	for _, r := range p.rows {
		p.indexBytes += len(r.crs)
	}
	p.bytes = p.indexBytes
	for _, page := range p.pages {
		p.bytes += page.bytes
		p.sourceBytes += page.sourceBytes
	}
}

type memoryMergeCursor struct {
	part, at int
}

// mergeMemoryParts merges both sorted indexes and reuses geometry pages. Input
// parts remain valid for old readers. The caller supplies disjoint live parts;
// this function preserves every row and does not resolve conflicting keys.
func mergeMemoryParts(parts []*memoryPart) *memoryPart {
	return mergeMemoryPartsMeasured(parts, nil)
}

// mergeMemoryPartsMeasured reports index merging separately from the final
// index/accounting pass. Geometry is shared, so there is no encoding stage.
func mergeMemoryPartsMeasured(parts []*memoryPart, observe func(stage string, started time.Time)) *memoryPart {
	started := time.Now()
	p := &memoryPart{}
	total := 0
	positions := make([][]int, len(parts))
	var heap []memoryMergeCursor
	seen := make(map[*memoryPage]struct{})
	for i, part := range parts {
		if part.count() == 0 {
			continue
		}
		if total == 0 || part.oldest.Before(p.oldest) {
			p.oldest = part.oldest
		}
		total += part.count()
		positions[i] = make([]int, part.count())
		heap = append(heap, memoryMergeCursor{part: i})
		for _, page := range part.pages {
			if _, ok := seen[page]; !ok {
				seen[page] = struct{}{}
				p.pages = append(p.pages, page)
			}
		}
	}
	p.rows = make([]memoryPartRow, total)
	p.byLSN = make([]int, total)
	initial := slices.Clone(heap)
	for _, lsnOrder := range []bool{false, true} {
		heap = append(heap[:0], initial...)
		index := func(c memoryMergeCursor) int {
			if lsnOrder {
				return parts[c.part].byLSN[c.at]
			}
			return c.at
		}
		less := func(a, b memoryMergeCursor) bool {
			x, y := &parts[a.part].rows[index(a)], &parts[b.part].rows[index(b)]
			if lsnOrder {
				return x.sequence < y.sequence
			}
			return compareMemoryKeys(geoWindow(x.time), x.series, x.time, x.sequence,
				geoWindow(y.time), y.series, y.time, y.sequence) < 0
		}
		for i := len(heap)/2 - 1; i >= 0; i-- {
			memoryHeapDown(heap, i, less)
		}
		for out := 0; len(heap) > 0; out++ {
			cursor := heap[0]
			oldIndex := index(cursor)
			if lsnOrder {
				p.byLSN[out] = positions[cursor.part][oldIndex]
			} else {
				p.rows[out] = parts[cursor.part].rows[oldIndex]
				positions[cursor.part][oldIndex] = out
			}
			heap[0].at++
			if heap[0].at == parts[cursor.part].count() {
				heap[0] = heap[len(heap)-1]
				heap = heap[:len(heap)-1]
			}
			if len(heap) > 0 {
				memoryHeapDown(heap, 0, less)
			}
		}
	}
	if observe != nil {
		observe("merge", started)
	}
	started = time.Now()
	p.finishIndex()
	if observe != nil {
		observe("index", started)
	}
	return p
}

func memoryHeapDown(heap []memoryMergeCursor, at int, less func(memoryMergeCursor, memoryMergeCursor) bool) {
	for {
		child := 2*at + 1
		if child >= len(heap) {
			return
		}
		if child+1 < len(heap) && less(heap[child+1], heap[child]) {
			child++
		}
		if !less(heap[child], heap[at]) {
			return
		}
		heap[at], heap[child] = heap[child], heap[at]
		at = child
	}
}
