// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"cmp"
	"encoding/binary"
	"math/bits"
	"slices"
	"sort"
	"strings"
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
// shared pages. sourceBytes describes scan columns borrowed from the input
// rows, which remain immutable for as long as a part or reader references them.
type memoryPart struct {
	bounds          partBounds
	rows            []memoryPartRow
	byLSN           []int
	windows         []memoryPartWindow
	pages           []*memoryPage
	oldest          time.Time
	indexBytes      int
	localIndexBytes int // Standalone replay and direct writes have no published dictionary.
	bytes           int
	sourceBytes     int
	firstReadable   int
	logicalBytes    int // Logical row bytes, independent of shared page ownership.
}

// Bounds describe the complete immutable part and remain conservative
// after a partial flush. A zero first LSN means the builder did not supply
// bounds. In that case the ordinary row index is authoritative.
type partBounds struct {
	first, last uint64
	mint, maxt  int64
}

type memoryPartRow struct {
	index      *seriesIndex
	crs        string
	time       int64
	sequence   uint64
	page       *memoryPage
	slot       uint32
	wireFields int
	payload    int
}

type memoryPartWindow struct {
	window     int64
	start, end int
}

// memoryPage owns immutable geometry independently of a part's indexes. A
// Point page contains only columns, never one nativeObservation per row. A scan
// page retains the complete original observation, including an empty scan.
type memoryPage struct {
	// Detached at enqueue, before any row can become visible.
	inputs        *decodeArray[nativeObservation]
	idleNext      *memoryPage
	reusablePoint bool
	// Only the coordinator marks input pages during publication and part
	// selection. The ledger lock protects share. Payloads are immutable.
	selected    uint64
	share       sharing
	x, y        []float64
	observation []memoryAttributeColumn
	point       []memoryAttributeColumn
	scan        *nativeObservation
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
	rank      []uint32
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
// records borrow their immutable page instead.
type memoryRecordScratch struct {
	observation      nativeObservation
	observationAttrs []nativeAttr
	pointAttrs       []nativeAttr
}

// estimateMemoryPartBytes bounds new storage and construction scratch. Borrowed
// input strings, scan members are already owned by the caller
// and are not allocated again. This calculation never walks scan members.
// Sparse Point columns are bounded by the number of present attributes rather
// than the product of all field names and all observations.
func estimateMemoryPartBytes(rows []residentRow) int {
	// Besides the sorted clone, the coordinator holds an exactly sized input
	// buffer until construction finishes. Include both even for empty scans.
	perRow := 2*int(unsafe.Sizeof(residentRow{})) + int(unsafe.Sizeof(memoryPartRow{})) + int(unsafe.Sizeof(seriesIndex{})) +
		int(unsafe.Sizeof(memoryPage{})) + 2*int(unsafe.Sizeof(memoryPartWindow{})) + 192
	// Cover the small-map minimum buckets and sorting stack even for a
	// one-row part; the per-row term covers their growth for larger parts.
	n := 4096 + int(unsafe.Sizeof(memoryPart{})) + len(rows)*perRow
	for _, row := range rows {
		if o := row.record.native; o != nil && o.columns == nil {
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
	var shared map[*memoryPage]bool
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
			p.rows[index].wireFields = points[slot].wireFieldsBytes
		}
		clear(points)
		points, pointRows = points[:0], pointRows[:0]
	}
	// Replay and a direct flush may precede the first visible definition.
	// Share each sorted run's identity and account for it locally.
	var index *seriesIndex
	for i, row := range ordered {
		r := row.record
		if index == nil || index.id != r.SeriesID || index.name != r.Series {
			index = &seriesIndex{name: r.Series, id: r.SeriesID}
			p.localIndexBytes += int(unsafe.Sizeof(*index))
		}
		p.logicalBytes += recordPayloadSize(r)
		p.rows[i] = memoryPartRow{index: index, crs: r.CRS, time: r.Time, sequence: row.lsn}
		p.byLSN[i] = i
		switch {
		case r.native.pointPage != nil:
			page := r.native.pointPage
			p.rows[i].page, p.rows[i].slot = page, r.native.pointSlot
			p.rows[i].wireFields = r.native.wireFieldsBytes
			if shared == nil {
				shared = make(map[*memoryPage]bool)
			}
			if !shared[page] {
				p.pages = append(p.pages, page)
				shared[page] = true
			}
		case r.native.columns != nil:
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
		column := memoryAttributeColumn{
			name: key.name, isText: key.isText,
			positions: make([]uint32, 0, count),
		}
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

			column.positions = append(column.positions, uint32(row))
			if a.isText {
				column.texts = append(column.texts, a.text)
			} else {
				column.numbers = append(column.numbers, a.bits)
			}
		}
	}
	for i := range columns {
		columns[i].compact(len(points))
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
		n += len(c.name) + 8*cap(c.present) + 4*(cap(c.positions)+cap(c.rank)) + 8*cap(c.numbers) + 16*cap(c.texts)
		for _, text := range c.texts {
			n += len(text)
		}
	}
	return n
}

func appendMemoryAttributes(dst []nativeAttr, columns []memoryAttributeColumn, row uint32) []nativeAttr {
	for i := range columns {
		if a, ok := columns[i].at(row); ok {
			dst = append(dst, a)
		}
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
	return Record{SeriesID: r.index.id, Series: r.index.name, Time: r.time, CRS: r.crs}
}

// Borrow the page through the caller's part pin. A short-lived query never
// copies unrelated attributes merely to select the latest Point.
func (p *memoryPart) borrowed(i int) Record {
	return p.rows[i].borrowed()
}

func (row *memoryPartRow) borrowed() Record {
	r := Record{Series: row.index.name, SeriesID: row.index.id, Time: row.time, CRS: row.crs}
	if len(row.page.x) != 0 {
		r.native = &nativeObservation{pointPage: row.page, pointSlot: row.slot, wireFieldsBytes: row.wireFields}
	} else {
		r.native = row.page.scan
	}
	return r
}

func (p *memoryPart) record(i int) Record {
	if page := p.rows[i].page; page.scan != nil || len(page.x) == 0 {
		r := p.metadata(i)
		r.native = page.scan
		return r
	}
	return p.recordInto(i, new(memoryRecordScratch))
}

func (p *memoryPart) recordInto(i int, scratch *memoryRecordScratch) Record {
	r := p.metadata(i)
	row := &p.rows[i]
	page := row.page
	if page.scan != nil || len(page.x) == 0 {
		r.native = page.scan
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
	if p == nil || len(p.byLSN) == 0 {
		return 0, false
	}
	first, last := p.lsn(p.byLSN[0]), p.lsn(p.byLSN[len(p.byLSN)-1])
	if sequence < first || sequence > last {
		return 0, false
	}
	// A fresh L0 always covers a dense interval. Merged or replayed
	// inputs may omit LSNs already persisted by another batch.
	i := int(sequence - first)
	if last-first != uint64(len(p.byLSN)-1) {
		i = sort.Search(len(p.byLSN), func(i int) bool { return p.lsn(p.byLSN[i]) >= sequence })
	}
	if i >= len(p.byLSN) || p.byLSN[i] < p.firstReadable || p.lsn(p.byLSN[i]) != sequence {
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
		if w.end <= p.firstReadable {
			continue
		}
		w.start = max(w.start, p.firstReadable)
		begin := w.start + sort.Search(w.end-w.start, func(i int) bool {
			r := &p.rows[w.start+i]
			return r.index.name > series || r.index.name == series && r.time >= mint
		})
		for i := begin; i < w.end; i++ {
			r := &p.rows[i]
			if r.index.name != series || r.time > maxt {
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
	if c := strings.Compare(as, bs); c != 0 {
		return c
	}
	if c := cmp.Compare(at, bt); c != 0 {
		return c
	}
	return cmp.Compare(an, bn)
}

func (p *memoryPart) finishIndex() {
	if p.windows == nil && len(p.rows) > 0 {
		p.windows = make([]memoryPartWindow, 0, 1)
	}
	for i, r := range p.rows {
		window := geoWindow(r.time)
		if len(p.windows) == 0 || p.windows[len(p.windows)-1].window != window {
			p.windows = append(p.windows, memoryPartWindow{window: window, start: i})
		}
		p.windows[len(p.windows)-1].end = i + 1
	}
	p.measureIndex()
}

func (p *memoryPart) measureIndex() {
	p.indexBytes = p.localIndexBytes + int(unsafe.Sizeof(*p)) + cap(p.rows)*int(unsafe.Sizeof(memoryPartRow{})) +
		cap(p.byLSN)*int(unsafe.Sizeof(int(0))) + cap(p.windows)*int(unsafe.Sizeof(memoryPartWindow{})) +
		cap(p.pages)*int(unsafe.Sizeof((*memoryPage)(nil)))
	// CRS strings belong to the schema or an immutable attribute page.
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
	var first, last uint64
	bounded := true
	var heap []memoryMergeCursor
	maxPages := 0
	for _, source := range parts {
		if source != nil {
			maxPages += len(source.pages)
		}
	}
	p.pages = make([]*memoryPage, 0, maxPages)
	seen := make(map[*memoryPage]struct{}, maxPages)
	for i, part := range parts {
		if part.count() == 0 {
			continue
		}
		if total == 0 || part.oldest.Before(p.oldest) {
			p.oldest = part.oldest
		}
		bounded = bounded && part.bounds.first != 0
		if total == 0 {
			p.bounds.mint, p.bounds.maxt = part.bounds.mint, part.bounds.maxt
		} else {
			p.bounds.mint = min(p.bounds.mint, part.bounds.mint)
			p.bounds.maxt = max(p.bounds.maxt, part.bounds.maxt)
		}
		low := part.lsn(part.byLSN[0])
		if total == 0 || low < first {
			first = low
		}
		last = max(last, part.lsn(part.byLSN[part.count()-1]))
		total += part.count()
		p.logicalBytes += part.logicalBytes
		p.localIndexBytes += part.localIndexBytes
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
	// Distinct inputs contain distinct committed LSNs. In the common
	// case they form one dense interval and the first merge pass can
	// scatter the reverse index directly, without per-row scratch.
	dense := total > 0 && last-first == uint64(total-1)
	var positions [][]int
	if !dense {
		positions = make([][]int, len(parts))
		for _, cursor := range heap {
			positions[cursor.part] = make([]int, parts[cursor.part].count())
		}
	}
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
			if a, b := geoWindow(x.time), geoWindow(y.time); a != b {
				return a < b
			}
			return compareSingleWindow(x, y) < 0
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
				if dense {
					p.byLSN[p.rows[out].sequence-first] = out
				} else {
					positions[cursor.part][oldIndex] = out
				}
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
		if dense {
			break
		}
	}
	if observe != nil {
		observe("merge", started)
	}
	started = time.Now()
	if bounded && total > 0 {
		p.bounds.first, p.bounds.last = first, last
	}
	if p.bounds.first != 0 && geoWindow(p.bounds.mint) == geoWindow(p.bounds.maxt) {
		// Reuse the input bounds instead of reading every merged row again.
		p.windows = []memoryPartWindow{{window: geoWindow(p.bounds.mint), end: total}}
		p.measureIndex()
	} else {
		p.finishIndex()
	}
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

// Compare strings against one immutable pivot per store. Keys smaller than
// the pivot sort by increasing common-prefix length, larger ones in the
// opposite direction. The next seven bytes refine each group. A tie still
// needs a full comparison, including strings containing zero bytes.
func seriesOrder(pivot, name string) uint64 {
	n := 0
	end := min(127, len(pivot), len(name))
	for n < end && pivot[n] == name[n] {
		n++
	}
	var key [8]byte
	switch {
	case n == 127 || n == len(pivot):
		key[0] = 127
	case n == len(name) || name[n] < pivot[n]:
		key[0] = byte(n)
	default:
		key[0] = byte(255 - n)
	}
	copy(key[1:], name[n:])
	return binary.BigEndian.Uint64(key[:])
}

func compareSingleWindow(x, y *memoryPartRow) int {
	if x.index == y.index {
		if x.time != y.time {
			return cmp.Compare(x.time, y.time)
		}
		return cmp.Compare(x.sequence, y.sequence)
	}
	// Standalone recovery rows have no Store pivot or abbreviation.
	if c := cmp.Compare(x.index.order, y.index.order); c != 0 && x.index.order != 0 && y.index.order != 0 {
		return c
	}
	return compareMemoryKeys(0, x.index.name, x.time, x.sequence, 0, y.index.name, y.time, y.sequence)
}

// Monotone streams (including a single hot key) need no scratch or sort.
func orderedWindow(pages []*headPage) bool {
	var prev *memoryPartRow
	for _, p := range pages {
		for i := range p.rows {
			v := &p.rows[i].value
			if prev != nil && (prev.sequence >= v.sequence || compareSingleWindow(prev, v) > 0) {
				return false
			}
			prev = v
		}
	}
	return true
}

// Build both indexes from immutable append pages. Only sort the small positions.
// The ordinary input is already in LSN order, so the reverse index is a scatter.
func buildPagePart(pages []*headPage, total int, oldest time.Time, m *storeMetrics, allocations []*memoryPage, windows int) *memoryPart {
	started := time.Now()
	p := &memoryPart{
		oldest: oldest, rows: make([]memoryPartRow, total), byLSN: make([]int, total),
		pages: allocations, windows: make([]memoryPartWindow, 0, windows),
	}
	if windows == 1 && orderedWindow(pages) {
		m.observeStorageStage("memory_build", "sort", started)
		started = time.Now()
		n := 0
		for _, page := range pages {
			for i := range page.rows {
				v := &page.rows[i].value
				p.rows[n] = *v
				p.logicalBytes += v.payload
				p.byLSN[n] = n
				n++
			}
		}
	} else {
		started = p.sortPages(pages, windows == 1, m, started)
	}
	if windows == 1 && total > 0 {
		p.windows = append(p.windows, memoryPartWindow{window: geoWindow(p.rows[0].time), end: total})
		p.measureIndex()
	} else {
		p.finishIndex()
	}
	m.observeStorageStage("memory_build", "index", started)
	return p
}

func (p *memoryPart) sortPages(pages []*headPage, single bool, m *storeMetrics, started time.Time) time.Time {
	// The low bits address a page and its slot. The remaining high bits
	// sort by the immutable lexical abbreviation. Collisions always use
	// full keys. This scratch holds no pointers and needs eight bytes/row.
	width := bits.Len64(uint64(len(pages))*locationRows - 1)
	mask := uint64(1)<<width - 1
	value := func(pos uint64) *memoryPartRow {
		loc := pos & mask
		return &pages[loc/locationRows].rows[loc%locationRows].value
	}
	order := make([]uint64, 0, len(p.rows))
	dense := true
	var first uint64
	for j, page := range pages {
		for i := range page.rows {
			v := &page.rows[i].value
			if len(order) == 0 {
				first = v.sequence
			}
			if v.sequence-first != uint64(len(order)) {
				dense = false
			}
			pos := uint64(j)*locationRows + uint64(i)
			order = append(order, (v.index.order&^mask)|pos)
			p.logicalBytes += v.payload
		}
	}
	if single {
		slices.Sort(order)
		compare := func(a, b uint64) int { return compareSingleWindow(value(a), value(b)) }
		for start := 0; start < len(order); {
			end := start + 1
			for end < len(order) && (order[start]^order[end])&^mask == 0 {
				end++
			}
			if end > start+1 {
				slices.SortFunc(order[start:end], compare)
			}
			start = end
		}
	} else {
		slices.SortFunc(order, func(a, b uint64) int {
			x, y := value(a), value(b)
			return compareMemoryKeys(geoWindow(x.time), x.index.name, x.time, x.sequence, geoWindow(y.time), y.index.name, y.time, y.sequence)
		})
	}
	m.observeStorageStage("memory_build", "sort", started)
	started = time.Now()
	for i, pos := range order {
		v := value(pos)
		p.rows[i] = *v
		if dense {
			p.byLSN[v.sequence-first] = i
		} else {
			p.byLSN[i] = i
		}
	}
	if !dense {
		slices.SortFunc(p.byLSN, func(a, b int) int { return cmp.Compare(p.rows[a].sequence, p.rows[b].sequence) })
	}
	return started
}
