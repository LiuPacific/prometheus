// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"cmp"
	"encoding/binary"
	"errors"
	"math"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
	"unsafe"

	"go.uber.org/atomic"
)

// An optional, read-triggered covering index. Keys are real observation
// times and LSNs, never evaluation instants or answers to a predicate.
// The index holds Point coordinates, dense numeric attributes and, when
// their exact deltas fit, MultiPoint coordinates. Line and area rows
// store topology plus both axes or a locator only. Projections read the
// numeric values directly without expanding coordinates or attribute maps.
const (
	minSeriesCache   = 16 << 20
	seriesWorkBytes  = 4 << 20
	seriesBusyWrites = 16
	seriesValueWords = (64 << 10) / 8
	seriesKeyCount   = 128
	seriesKeyPages   = 32
	// At most 2^16 pages of 2^13 words. Keep an optional coordinate
	// payload indicator in the same word as the position.
	seriesHasXY           uint32 = 1 << 31
	seriesPacked          uint32 = 1 << 30
	seriesCoordinateLimit        = 1024
)

type seriesCache struct {
	mu       sync.RWMutex
	live     *seriesArchive
	metrics  *storeMetrics
	building atomic.Bool
	retryAt  atomic.Int64
}

type seriesArchive struct {
	heads             [1 << 16]*numericSeries
	blocks            []*[seriesValueWords]uint64
	used, bytes, rows int
	through           uint64
	complete          bool
}

type numericSeries struct {
	next           *numericSeries
	first, last    *seriesKeys
	id             uint64
	name, crs      string
	fields         []string
	scan           bool
	shape          byte
	members, pages int
	unordered      bool
}

// A lookup consumes each Point before advancing its iterator. Scalar
// values can therefore be copied out of the archive into this slot.
type seriesPointBuffer struct {
	row   nativeObservation
	attrs [4]nativeAttr
}

// The scalar page holds 8 KiB of coordinate and attribute words. Values
// may be overwritten after appendLookup has copied the complete row. It
// is private to a single reader and is never published in the archive.
type seriesScanBuffer struct {
	shape   topology
	offsets [128]byte
	row     nativeObservation
	columns memberColumns
	attrs   [4]memoryAttributeColumn
	x, y    [256]float64
	numbers [512]uint64
}

func (b *seriesScanBuffer) release() {
	// Clear names and slice headers. All scalar words in a new view are
	// overwritten by the checked column decoder before becoming visible.
	b.row = nativeObservation{}
	b.shape = topology{}
	b.columns = memberColumns{}
	clear(b.attrs[:])
}

// The block is charged once for the whole selection. Broader geometries,
// small query budgets and general iterators use ordinary row allocations.
func (it *ObservationIterator) scanBuffer(t *numericSeries, xy bool) *seriesScanBuffer {
	buf := it.lookup
	if buf == nil || len(t.fields) > len(buf.scan.attrs) || t.members*len(t.fields) > len(buf.scan.numbers) || xy && t.members > len(buf.scan.x) {
		return nil
	}
	if !it.scanHeld {
		const size = int(unsafe.Sizeof(seriesScanBuffer{}))
		if err := it.query.ReserveBytes(size); err != nil {
			return nil
		}
		it.indexBytes += size
		it.scanHeld = true
		if buf.scan == nil {
			buf.scan = new(seriesScanBuffer)
		}
	}
	return buf.scan
}

// Timestamps decrease within each chain. The payload position is a word
// address in the fixed-size value blocks. A row never straddles blocks.
type seriesKeys struct {
	next          *seriesKeys
	count         int
	times         [seriesKeyCount]int64
	lsns          [seriesKeyCount]uint64
	offsets, wire [seriesKeyCount]uint32
}

// The catalog and the live dictionary use the initial LSN as the stable
// series ID. Fibonacci hashing also spreads IDs from regular input strides.
// Always compare the full name before using any cached row.
func (a *seriesArchive) bucket(id uint64) **numericSeries {
	return &a.heads[(id*0x9e3779b97f4a7c15)>>48]
}

func (a *seriesArchive) find(id uint64, name string) *numericSeries {
	for t := *a.bucket(id); t != nil; t = t.next {
		if t.id == id && t.name == name {
			return t
		}
	}
	return nil
}

func (c *seriesCache) drop() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.live == nil {
		return 0
	}
	n := c.live.bytes
	c.live = nil
	if m := c.metrics; m != nil {
		m.seriesPageBytes.Set(0)
		m.seriesPageRows.Set(0)
	}
	return n
}

// Only a query under filesMu.RLock may call this. A foreground lookup
// never waits for the scan. A write-only workload does no promotion.
func (s *Store) requestSeriesPages() {
	if !s.opts.SeriesPages || s.budget == nil {
		return
	}
	cache := s.budget.recent.cache
	if cache == nil || cache.series == nil || cache.paused.Load() {
		return
	}
	c := cache.series
	if time.Now().Unix() < c.retryAt.Load() || !c.building.CompareAndSwap(false, true) {
		return
	}
	c.retryAt.Store(time.Now().Unix() + 10)
	if s.seriesPromotionBusy() {
		// A single archive lookup during bulk ingestion must not start a
		// second full reader competing with flushes. Give the next query
		// a chance to promote soon after the writers have drained.
		c.retryAt.Store(time.Now().Unix() + 1)
		c.building.Store(false)
		return
	}
	through := s.Snapshot().lsn
	c.mu.RLock()
	needed := through > 0 && (c.live == nil || through > c.live.through && through-c.live.through >= max(1, c.live.through/4))
	c.mu.RUnlock()
	if !needed {
		c.building.Store(false)
		return
	}
	if c.metrics != nil {
		c.metrics.seriesBuilding.Set(1)
	}
	go func() {
		s.filesMu.RLock()
		defer s.filesMu.RUnlock()
		outcome := "closed"
		if !s.closed {
			outcome = s.buildSeriesPages(cache)
		}
		if m := c.metrics; m != nil {
			m.seriesBuilds.WithLabelValues(outcome).Inc()
			m.seriesBuilding.Set(0)
		}
		c.retryAt.Store(time.Now().Unix() + 10)
		c.building.Store(false)
	}()
}

func (s *Store) seriesPromotionBusy() bool {
	b := s.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.receipts >= seriesBusyWrites || b.pressureWaiters > 0
}

type seriesBuilder struct {
	store               *Store
	cache               *columnCache
	archive             *seriesArchive
	page                *columnReadPage
	xy                  [2][8*seriesCoordinateLimit + 1]byte
	packed              *[seriesValueWords*8 + 1]byte
	paths               *[2][seriesValueWords*8 + 1]byte
	leftRows, leftBytes uint64
}

// A 16-bit length precedes each complete attribute column. Keep raw
// words unless every value is reversible and the page space saved is
// at least one quarter. The builder reuses one scratch block.
func (b *seriesBuilder) packAttributes(m *memberColumns, words int) []byte {
	if words < 8 || m.len() < 4 || binary.NativeEndian.Uint16([]byte{1, 0}) != 1 {
		return nil
	}
	if b.packed == nil {
		b.packed = new([seriesValueWords*8 + 1]byte)
	}
	pos := 0
	for i := range m.attrs {
		v := nativeVectorBytes(m.attrs[i].numbers)
		if len(b.packed)-pos < 2+len(v)+1 {
			return nil
		}
		chunk, ok := decimalDeltas(b.packed[pos+2:pos+2], v)
		if !ok {
			return nil
		}
		little.PutUint16(b.packed[pos:], uint16(len(chunk)))
		pos += len(chunk) + 2
	}
	if 1+(pos+7)/8 > 3*words/4 {
		return nil
	}
	return b.packed[:pos]
}

// Store both coordinates or neither. Reuse the disk codec and its inverse
// bit check. If the budget is tight, prioritize the locator and projection.
func (b *seriesBuilder) coordinates(m *memberColumns, words int) (x, y []byte) {
	n := m.len()
	if n < 4 || n > seriesCoordinateLimit || len(m.x) != n || len(m.y) != n ||
		binary.NativeEndian.Uint16([]byte{1, 0}) != 1 || words+1 >= seriesValueWords {
		return nil, nil
	}
	var ok bool
	x, ok = decimalDeltas(b.xy[0][:0], nativeVectorBytes(m.x))
	if !ok {
		return nil, nil
	}
	y, ok = decimalDeltas(b.xy[1][:0], nativeVectorBytes(m.y))
	if !ok {
		return nil, nil
	}
	size := (words+1)*8 + len(x) + len(y)
	if size > seriesValueWords*8 || uint64(size+64) > uint64(b.store.opts.QueryCacheBytes)/max(1, b.archive.through) {
		return nil, nil
	}
	return x, y
}

func (b *seriesBuilder) reserve(n int) bool {
	l := b.store.budget
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.pressureWaiters > 0 || b.cache.paused.Load() || n > l.goal(cacheStage)-l.accounts[cacheStage].used() || n > l.room(cacheStage) || l.free() < 0 {
		return false
	}
	l.private(cacheStage, n)
	l.commit(cacheStage)
	b.cache.active.Store(true)
	return true
}

func (b *seriesBuilder) retain(n int) bool {
	if !b.reserve(n) {
		return false
	}
	b.archive.bytes += n
	return true
}

func (s *Store) buildSeriesPages(cache *columnCache) string {
	c := cache.series
	b := seriesBuilder{store: s, cache: cache}
	// Bound the attempted reads too. In particular an archive of strings
	// or oversized, segmented scans may yield no eligible numeric rows,
	// so retained bytes alone cannot limit work. Count at most a cache
	// of keys and twice the cache capacity in physical column pages.
	s.budget.mu.Lock()
	target := uint64(s.budget.goal(cacheStage))
	s.budget.mu.Unlock()
	b.leftRows = target / uint64(unsafe.Sizeof(seriesKeys{})) * seriesKeyCount
	b.leftBytes = 2 * target
	if !b.reserve(seriesWorkBytes) {
		return "pressure"
	}
	defer s.budget.returnBlocks(seriesWorkBytes)
	b.page = new(columnReadPage)
	// Replacement never requires credit for two entire generations.
	// Readers fall through to the original storage path during a rebuild.
	s.budget.returnBlocks(c.drop())
	// Prefix is a WAL recycling boundary. In memory mode and in an
	// open WAL segment it can lag even a successful Drain. Capture the
	// visible frontier first, then prove completeness by row count in the
	// pinned durable generation. Catalog rows have unique positive LSNs.
	through := s.Snapshot().lsn
	m, release := s.storage.pinReadable()
	defer release()
	if m.Count == 0 || through == 0 {
		return "empty"
	}
	maxBlocks := min(s.opts.QueryCacheBytes/(seriesValueWords*8), 1<<16)
	directory := int(unsafe.Sizeof(seriesArchive{})) + maxBlocks*int(unsafe.Sizeof(uintptr(0))) + 64
	if !b.reserve(directory) {
		return "pressure"
	}
	a := &seriesArchive{through: through, complete: true, bytes: directory, blocks: make([]*[seriesValueWords]uint64, 0, maxBlocks)}
	b.archive = a
	defer func() {
		if b.archive != nil {
			s.budget.returnBlocks(b.archive.bytes)
		}
	}()
	// A partial index may prove an exact timestamp match, never absence.
	// Take recent windows first when the data set exceeds the page budget.
	for part, err := range m.chunkCatalog.parts(byLatest, nil) {
		if err != nil {
			return "error"
		}
		if part.Min > a.through {
			continue
		}
		v, err := mapQueryChunk(s.storage.partDir(part), part, &s.storage.mappings)
		if err != nil {
			return "error"
		}
		more, err := b.addPart(v)
		v.close()
		if err != nil {
			return "error"
		}
		if !more {
			a.complete = false
			break
		}
	}
	a.complete = a.complete && uint64(a.rows) == through
	a.orderKeys()
	if a.rows == 0 || cache.paused.Load() {
		return "bypass"
	}
	select {
	case <-s.done:
		return "closed"
	default:
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if cache.paused.Load() {
		return "pressure"
	}
	c.live = a
	b.archive = nil
	if m := c.metrics; m != nil {
		m.seriesPageBytes.Set(float64(a.bytes))
		m.seriesPageRows.Set(float64(a.rows))
	}
	if a.complete {
		return "complete"
	}
	return "partial"
}

// Validate each borrowed extent and all selected row metadata. Decode at
// most one ordinary physical page within the separately prepaid workspace.
// Very large segmented scans and shapes use the normal reader.
func (b *seriesBuilder) addPart(v *mappedChunk) (bool, error) {
	a := b.archive
	var prev diskPageRef
	var records []Record
	for i := int(v.p.Count) - 1; i >= 0; i-- {
		if b.leftRows == 0 || b.leftRows%1024 == 0 && b.store.seriesPromotionBusy() {
			return false, nil
		}
		b.leftRows--
		n := v.n(i)
		if n > a.through {
			continue
		}
		r, err := v.nativeRow(i, true)
		if err != nil {
			return false, err
		}
		ref := r.column
		if ref.diskPageRef != prev {
			select {
			case <-b.store.done:
				return false, nil
			default:
			}
			if b.cache.paused.Load() || ref.size > b.leftBytes {
				return false, nil
			}
			b.leftBytes -= ref.size
			prev = ref.diskPageRef
			records = nil
			raw, err := v.columnPage(prev, true)
			if err != nil {
				return false, err
			}
			if r.kind > scanBody && pagedColumnScan(raw) && len(raw) <= seriesWorkBytes/2 {
				if len(raw) < shapeHeaderSize || little.Uint32(raw[4:]) > seriesValueWords {
					a.complete = false
					continue
				}
				l := DefaultQueryLimits()
				l.MaxBytes = seriesWorkBytes / 2
				rec, err := readColumnScan(raw, r, NewQuery(View{}, nil, l))
				if errors.Is(err, ErrQueryLimit) {
					a.complete = false
					continue
				}
				if err != nil {
					return false, err
				}
				records = []Record{rec}
			} else if !pagedColumnScan(raw) && len(raw) <= seriesWorkBytes/2 {
				l := DefaultQueryLimits()
				l.MaxBytes = seriesWorkBytes / 2
				records, err = b.page.decode(raw, l)
				if errors.Is(err, ErrQueryLimit) {
					records = nil
				} else if err != nil {
					return false, err
				}
			}
		}
		if len(records) == 0 {
			a.complete = false
			continue
		}
		if len(records) != int(ref.count) || int(ref.index) >= len(records) {
			return false, errNativePart
		}
		record := records[ref.index]
		if err := checkColumnRecord(r, record); err != nil {
			return false, err
		}
		record.Series = borrowedHistoryText(r.series)
		if !b.add(n, record) {
			return false, nil
		}
	}
	return true, nil
}

// Use the complete shape as a guard. A change in dimensions, field presence,
// field type or CRS takes the ordinary read path for that observation.
func (b *seriesBuilder) add(n uint64, r Record) bool {
	a := b.archive
	o := r.native
	form := o.topology()
	var shape byte
	members := o.memberCount()
	if form != nil {
		shape = form.kind
		// The number of vertices and the offsets vary at every step.
		members = 0
	}
	fields := len(o.point.attrs)
	width := 2 + fields
	if o.scan {
		fields = len(o.columns.attrs)
		width = fields * members
	}
	if form == nil && len(o.attrs) > 0 || fields > 32 || width > seriesValueWords || members > seriesValueWords || len(r.CRS) > 256 || len(r.Series) > 4096 {
		a.complete = false
		return true
	}
	t := a.find(r.SeriesID, r.Series)
	if t != nil && (t.shape != shape || t.members != members || t.scan != o.scan || t.crs != r.CRS || len(t.fields) != fields || t.id != r.SeriesID || t.pages == seriesKeyPages && t.last.count == seriesKeyCount) {
		a.complete = false
		return true
	}
	var names [32]string
	cost := int(unsafe.Sizeof(numericSeries{})) + len(r.Series) + len(r.CRS) + 128
	for i := range fields {
		var name string
		if o.scan {
			col := &o.columns.attrs[i]
			if col.isText || len(col.numbers) != members || len(col.positions) != 0 || len(col.present) != 0 {
				a.complete = false
				return true
			}
			name = col.name
		} else {
			if o.point.attrs[i].isText {
				a.complete = false
				return true
			}
			name = o.point.attrs[i].name
		}
		if len(name) > 256 || t != nil && t.fields[i] != name {
			a.complete = false
			return true
		}
		names[i] = name
		cost += 32 + len(name)
	}
	var x, y, encoded []byte
	attributeWords := width
	if form != nil {
		if len(o.attrs) == 0 {
			x, y = b.shapeColumns(o.columns)
			width = 2 + (len(form.data)+len(x)+len(y)+7)/8
		}
		if len(o.attrs) > 0 || width > seriesValueWords {
			width = 0
		}
	} else if o.scan {
		encoded = b.packAttributes(o.columns, width)
		if encoded != nil {
			attributeWords = 1 + (len(encoded)+7)/8
			width = attributeWords
		}
		x, y = b.coordinates(o.columns, width)
		if x != nil {
			width += 1 + (len(x)+len(y)+7)/8
		}
	}
	// Secure capacity for a complete row before making it reachable.
	if width > 0 && (len(a.blocks) == 0 || width > seriesValueWords-a.used) {
		if len(a.blocks) == cap(a.blocks) || !b.retain(seriesValueWords*8) {
			return false
		}
		a.blocks = append(a.blocks, new([seriesValueWords]uint64))
		a.used = 0
	}
	if t == nil || t.last.count == seriesKeyCount {
		bytes := int(unsafe.Sizeof(seriesKeys{})) + 64
		if t == nil {
			bytes += cost
		}
		if !b.retain(bytes) {
			return false
		}
		p := new(seriesKeys)
		if t == nil {
			link := a.bucket(r.SeriesID)
			// Resolve the name once. The immutable dictionary outlives
			// every cache generation. Readers still check the complete
			// name but the usual comparison is pointer equality.
			name := r.Series
			b.store.indexMu.RLock()
			ss := b.store.summaries[name]
			b.store.indexMu.RUnlock()
			if ss != nil && ss.id == r.SeriesID && ss.name == name {
				name = ss.name
			} else {
				name = strings.Clone(name)
			}
			t = &numericSeries{next: *link, first: p, id: r.SeriesID, name: name, crs: strings.Clone(r.CRS), scan: o.scan, shape: shape, members: members, fields: make([]string, fields)}
			for i := range t.fields {
				t.fields[i] = strings.Clone(names[i])
			}
			*link = t
		} else {
			t.unordered = t.unordered || t.last.times[t.last.count-1] <= r.Time
			t.last.next = p
		}
		t.last = p
		t.pages++
	}
	p := t.last
	k := p.count
	t.unordered = t.unordered || k != 0 && p.times[k-1] <= r.Time
	p.times[k], p.lsns[k], p.wire[k] = r.Time, n, uint32(r.wireBodySize())
	if width > 0 {
		pos := len(a.blocks) - 1
		p.offsets[k] = uint32(pos*seriesValueWords + a.used)
		dst := a.blocks[pos][a.used : a.used+width]
		switch {
		case form != nil:
			p.offsets[k] |= seriesHasXY
			packSeriesShape(dst, form, o.memberCount(), x, y)
		case o.scan:
			if encoded != nil {
				p.offsets[k] |= seriesPacked
				dst[0] = uint64(len(encoded))
				copy(nativeVectorBytes(dst[1:attributeWords]), encoded)
			} else {
				for i := range fields {
					copy(dst[i*members:], o.columns.attrs[i].numbers)
				}
			}
			if x != nil {
				p.offsets[k] |= seriesHasXY
				dst[attributeWords] = uint64(len(x)) | uint64(len(y))<<16
				coords := nativeVectorBytes(dst[attributeWords+1:])
				copy(coords, x)
				copy(coords[len(x):], y)
			}
		default:
			dst[0], dst[1] = math.Float64bits(o.point.x), math.Float64bits(o.point.y)
			for i := range fields {
				dst[2+i] = o.point.attrs[i].bits
			}
		}
		a.used += width
	}
	p.count++
	a.rows++
	return true
}

// Overlapping windows and late writes need not have the same time
// order as their LSNs. Reorder only keys, one bounded workspace reused
// across all affected series. Numeric payload blocks never move.
func (a *seriesArchive) orderKeys() {
	type entry struct {
		at           int64
		lsn          uint64
		offset, wire uint32
	}
	var work [seriesKeyPages * seriesKeyCount]entry
	for _, head := range &a.heads {
		for t := head; t != nil; t = t.next {
			if !t.unordered {
				continue
			}
			rows := work[:0]
			for p := t.first; p != nil; p = p.next {
				for i := range p.count {
					rows = append(rows, entry{p.times[i], p.lsns[i], p.offsets[i], p.wire[i]})
				}
			}
			slices.SortFunc(rows, func(x, y entry) int { return cmp.Compare(y.at, x.at) })
			for p := t.first; p != nil; p = p.next {
				for i := range p.count {
					e := rows[i]
					p.times[i], p.lsns[i], p.offsets[i], p.wire[i] = e.at, e.lsn, e.offset, e.wire
				}
				rows = rows[p.count:]
			}
		}
	}
}

func (t *numericSeries) seek(at int64) (*seriesKeys, int) {
	for p, probed := t.first, 0; p != nil && probed < seriesKeyPages; p, probed = p.next, probed+1 {
		if p.times[0] <= at {
			return p, 0
		}
		if p.times[p.count-1] > at {
			continue
		}
		// Use the first interval as a hint for periodic sensors. Check
		// both endpoints, since gaps and late observations are legal.
		// Ordered unsigned differences cover the entire int64 domain.
		if step := uint64(p.times[0]) - uint64(p.times[1]); step != 0 {
			lag := uint64(p.times[0]) - uint64(at)
			if j := (lag - 1) / step; j < uint64(p.count-1) && p.times[j] > at && p.times[j+1] <= at {
				return p, int(j + 1)
			}
		}
		i := sort.Search(p.count, func(i int) bool { return p.times[i] <= at })
		return p, i
	}
	return nil, 0
}

func (it *ObservationIterator) cachedSeries(candidate observationCandidate, age int64) (latestMatch, bool, error) {
	q := it.query
	s := q.view.s
	if !s.opts.SeriesPages || s.budget == nil {
		return latestMatch{}, false, nil
	}
	cache := s.budget.recent.cache
	if cache == nil || cache.series == nil {
		return latestMatch{}, false, nil
	}
	c := cache.series
	c.mu.RLock()
	defer c.mu.RUnlock()
	a := c.live
	if a == nil {
		return latestMatch{}, false, nil
	}
	name := candidate.name
	t := a.find(candidate.id, name)
	if t == nil {
		return latestMatch{}, false, nil
	}
	p, i := t.seek(it.atMS)
	if p == nil || p.lsns[i] > q.view.lsn {
		return latestMatch{}, false, nil
	}
	if p.times[i] != it.atMS && p.lsns[i] != candidate.latest && (!a.complete || a.through < q.view.lsn) {
		return latestMatch{}, false, nil
	}
	if err := spend(&q.left.MaxObservations, 1, "observation candidates"); err != nil {
		return latestMatch{}, false, err
	}
	k := latestMatch{blockKey: blockKey{time: p.times[i], lsn: p.lsns[i]}}
	if c.metrics != nil {
		c.metrics.seriesLocators.Inc()
	}
	wantXY := t.scan && (it.projection == nil || it.projection.xy)
	if it.atMS >= math.MinInt64+age && k.time < it.atMS-age || (wantXY || t.shape != 0) && p.offsets[i]&seriesHasXY == 0 {
		return k, true, nil
	}
	if err := spend(&q.left.MaxBytes, uint64(len(name))+uint64(p.wire[i]), "observation bytes"); err != nil {
		return latestMatch{}, false, err
	}
	if t.shape != 0 {
		offset := int(p.offsets[i] &^ seriesHasXY)
		data := a.blocks[offset/seriesValueWords][offset%seriesValueWords:]
		o, err := it.readSeriesShape(t, data)
		if err != nil {
			return latestMatch{}, false, err
		}
		k.exact = Record{Series: name, SeriesID: t.id, Time: k.time, CRS: t.crs, native: o}
		if c.metrics != nil {
			c.metrics.seriesHits.Inc()
		}
		return k, true, nil
	}
	if err := spend(&q.left.MaxMembers, uint64(t.members), "members"); err != nil {
		return latestMatch{}, false, err
	}
	// A buffered row already owns its typed slots. Only cloned strings
	// are charged per row in that case, even when shared.
	cost := len(t.crs)
	for _, f := range t.fields {
		cost += len(f)
	}
	buffered := !t.scan && it.lookup != nil && len(t.fields) <= len(it.lookup.point.attrs)
	var scan *seriesScanBuffer
	if t.scan {
		scan = it.scanBuffer(t, wantXY)
		if scan == nil {
			cost += 8 * t.members * len(t.fields)
			if wantXY {
				cost += 16 * t.members
			}
		}
	}
	if !buffered && scan == nil {
		cost += 512 + len(t.fields)*224
	}
	if err := q.reserveRead(uint64(cost)); err != nil {
		return latestMatch{}, false, err
	}
	// All numbers must leave the page before unlock. CRS and field
	// names are independent, immutable strings cloned on promotion.
	// Retaining one cannot pin any pages or mapped data.
	var o *nativeObservation
	switch {
	case scan != nil:
		o = &scan.row
		o.scan = true
	case buffered:
		o = &it.lookup.point.row
		o.point.attrs = it.lookup.point.attrs[:len(t.fields)]
	default:
		o = &nativeObservation{scan: t.scan}
	}
	offset := int(p.offsets[i] &^ (seriesHasXY | seriesPacked))
	if t.scan {
		var data []uint64
		if wantXY || t.members*len(t.fields) > 0 {
			data = a.blocks[offset/seriesValueWords][offset%seriesValueWords:]
		}
		m, err := t.readScan(data, p.offsets[i]&seriesPacked != 0, wantXY, scan)
		if err != nil {
			return latestMatch{}, false, err
		}
		o.columns = m
	} else {
		data := a.blocks[offset/seriesValueWords][offset%seriesValueWords:]
		o.point.x, o.point.y = math.Float64frombits(data[0]), math.Float64frombits(data[1])
		if !buffered {
			o.point.attrs = make([]nativeAttr, len(t.fields))
		}
		for j, f := range t.fields {
			o.point.attrs[j] = nativeAttr{name: f, bits: data[2+j]}
		}
	}
	k.exact = Record{Series: name, SeriesID: t.id, Time: k.time, CRS: t.crs, native: o}
	if c.metrics != nil {
		c.metrics.seriesHits.Inc()
	}
	return k, true, nil
}

// Decode into an owned row or the reserved slot. A projection never
// decodes coordinates, even when they reside in the same physical block.
func (t *numericSeries) readScan(data []uint64, packed, xy bool, buf *seriesScanBuffer) (*memberColumns, error) {
	var m *memberColumns
	if buf != nil {
		m = &buf.columns
		*m = memberColumns{count: uint32(t.members), attrs: buf.attrs[:len(t.fields)]}
	} else {
		m = &memberColumns{count: uint32(t.members), attrs: make([]memoryAttributeColumn, len(t.fields))}
	}
	var encoded []byte
	if packed {
		n := int(data[0])
		encoded = nativeVectorBytes(data[1:])[:n]
		data = data[1+(n+7)/8:]
	}
	for i, name := range t.fields {
		col := &m.attrs[i]
		col.name = name
		if buf != nil {
			col.numbers = buf.numbers[i*t.members : (i+1)*t.members : (i+1)*t.members]
		} else {
			col.numbers = make([]uint64, t.members)
		}
		if !packed {
			copy(col.numbers, data[:t.members])
			data = data[t.members:]
			continue
		}
		n := int(little.Uint16(encoded))
		if _, err := readDecimalDeltas(nativeVectorBytes(col.numbers), encoded[2:2+n], 8*t.members, false); err != nil {
			return nil, err
		}
		encoded = encoded[2+n:]
	}
	if xy {
		nx, ny := int(data[0]&0xffff), int(data[0]>>16)
		coords := nativeVectorBytes(data[1:])
		if buf != nil {
			m.x, m.y = buf.x[:t.members:t.members], buf.y[:t.members:t.members]
		} else {
			m.x, m.y = make([]float64, t.members), make([]float64, t.members)
		}
		if _, err := readDecimalDeltas(nativeVectorBytes(m.x), coords[:nx], 8*t.members, false); err != nil {
			return nil, err
		}
		if _, err := readDecimalDeltas(nativeVectorBytes(m.y), coords[nx:nx+ny], 8*t.members, false); err != nil {
			return nil, err
		}
	}
	return m, nil
}
