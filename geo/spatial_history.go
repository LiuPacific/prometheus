// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"errors"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"sort"
	"unsafe"
)

// A spatialRow refers to one immutable observation. Only summaries proven
// consistent with the schema can be used to suppress a body read.
type spatialRow struct {
	time     int64
	lsn      uint64
	box      spatialBox
	count    uint32
	conflict bool
	grid     []uint32
	gridFile spatialExtent
}

type spatialSeries struct {
	summary *seriesSummary
	latest  spatialRow
	history *spatialHistory
	slot    uint32
}

// Keep a sorted mutable tail for late observations. Each immutable page
// is independently sorted. Page time ranges can overlap after a backfill.
type spatialHistory struct {
	rows  []spatialRow
	pages []spatialPage
}

type spatialExtent struct {
	offset   int64
	checksum uint32
}

type spatialPage struct {
	first, last int64
	through     int64 // Maximum last time of this page and all earlier pages.
	extent      spatialExtent
}

const (
	spatialPageRows   = 32
	spatialPointWidth = 40
	spatialRowWidth   = 72
	spatialRowBytes   = int(unsafe.Sizeof(spatialRow{}))
	spatialPageBytes  = int(unsafe.Sizeof(spatialPage{}))
)

// Scratch never participates in the GM32 manifest. Unlink it immediately
// so that a crash cannot leave a file requiring recovery or a schema bump.
func (x *spatialIndex) writeExtent(raw []byte) (spatialExtent, error) {
	if x.file == nil {
		dir := filepath.Dir(x.store.storage.dir)
		f, err := os.CreateTemp(dir, ".geo-spatial-*")
		if errors.Is(err, os.ErrPermission) {
			f, err = os.CreateTemp("", ".geo-spatial-*")
		}
		if err != nil {
			return spatialExtent{}, err
		}
		if err = os.Remove(f.Name()); err != nil {
			return spatialExtent{}, errors.Join(err, f.Close())
		}
		x.file = f
	}
	at := x.diskBytes
	if _, err := x.file.WriteAt(raw, at); err != nil {
		return spatialExtent{}, err
	}
	x.diskBytes += int64(len(raw))
	return spatialExtent{offset: at, checksum: crc32.Checksum(raw, checksums)}, nil
}

func (x *spatialIndex) readExtent(q *Query, ref spatialExtent, raw []byte) error {
	if err := spend(&q.left.MaxBytes, uint64(len(raw)), "spatial index bytes"); err != nil {
		return err
	}
	if _, err := x.file.ReadAt(raw, ref.offset); err != nil || crc32.Checksum(raw, checksums) != ref.checksum {
		// Never use a partial or damaged page, even to exclude a row.
		x.invalidate()
		return errSpatialRead
	}
	return nil
}

func (x *spatialIndex) rowWidth() int {
	if x.kind == pointBody {
		return spatialPointWidth
	}
	return spatialRowWidth
}

func putSpatialRow(dst []byte, r *spatialRow) {
	little.PutUint64(dst, uint64(r.time))
	little.PutUint64(dst[8:], r.lsn)
	little.PutUint64(dst[16:], math.Float64bits(r.box.x0))
	little.PutUint64(dst[24:], math.Float64bits(r.box.y0))
	if r.conflict {
		dst[32] = 1
	}
	if len(dst) == spatialPointWidth {
		return
	}
	little.PutUint32(dst[36:], r.count)
	little.PutUint64(dst[40:], math.Float64bits(r.box.x1))
	little.PutUint64(dst[48:], math.Float64bits(r.box.y1))
	little.PutUint64(dst[56:], uint64(r.gridFile.offset))
	little.PutUint32(dst[64:], r.gridFile.checksum)
}

func getSpatialRow(src []byte) spatialRow {
	r := spatialRow{time: int64(little.Uint64(src)), lsn: little.Uint64(src[8:]), conflict: src[32] != 0}
	r.box.x0, r.box.y0 = math.Float64frombits(little.Uint64(src[16:])), math.Float64frombits(little.Uint64(src[24:]))
	if len(src) == spatialPointWidth {
		r.count = 1
		r.box.x1, r.box.y1 = r.box.x0, r.box.y0
		return r
	}
	r.count = little.Uint32(src[36:])
	r.box.x1, r.box.y1 = math.Float64frombits(little.Uint64(src[40:])), math.Float64frombits(little.Uint64(src[48:]))
	r.gridFile = spatialExtent{offset: int64(little.Uint64(src[56:])), checksum: little.Uint32(src[64:])}
	return r
}

// A burst can leave a nearly empty window with a very large backing
// array. Keep some space for the next update and pay for both copies.
func trimSpatial[T any](x *spatialIndex, items []T, size int) []T {
	if len(items) == 0 {
		x.release(cap(items) * size)
		return nil
	}
	n := max(4, 2*len(items))
	if n > cap(items)/2 || !x.reserve(n*size) {
		return items
	}
	out := make([]T, len(items), n)
	copy(out, items)
	x.release(cap(items) * size)
	return out
}

// Charge both the old and new allocation while growing the directory.
func growSpatial[T any](x *spatialIndex, items []T, size int) ([]T, error) {
	if len(items) < cap(items) {
		return items, nil
	}
	n := max(4, 2*len(items))
	if !x.reserve(n * size) {
		return nil, errSpatialBudget
	}
	out := make([]T, len(items), n)
	copy(out, items)
	x.release(cap(items) * size)
	return out, nil
}

func (h *spatialHistory) insert(x *spatialIndex, r spatialRow) error {
	if len(h.rows) == spatialPageRows && x.scope == "all" {
		page := spatialPage{first: h.rows[0].time, last: h.rows[len(h.rows)-1].time}
		width := x.rowWidth()
		var buf [spatialPageRows * spatialRowWidth]byte
		for j := range h.rows {
			putSpatialRow(buf[j*width:(j+1)*width], &h.rows[j])
		}
		var err error
		page.extent, err = x.writeExtent(buf[:len(h.rows)*width])
		if err != nil {
			return err
		}
		pages, err := growSpatial(x, h.pages, spatialPageBytes)
		if err != nil {
			return err
		}
		// Keep starts ordered even when a batch contains old corrections.
		// Prefix maxima bound the backwards scan of overlapping pages.
		i := len(pages)
		if i > 0 && pages[i-1].first > page.first {
			i = sort.Search(i, func(i int) bool { return pages[i].first > page.first })
		}
		pages = append(pages, spatialPage{})
		copy(pages[i+1:], pages[i:])
		pages[i] = page
		for j := i; j < len(pages); j++ {
			pages[j].through = pages[j].last
			if j > 0 {
				pages[j].through = max(pages[j].through, pages[j-1].through)
			}
		}
		h.pages = pages
		h.rows = h.rows[:0]
	}
	rows, err := growSpatial(x, h.rows, spatialRowBytes)
	if err != nil {
		return err
	}
	i := len(rows)
	if i > 0 && rows[i-1].time > r.time {
		i = sort.Search(i, func(i int) bool { return rows[i].time >= r.time })
	}
	rows = append(rows, spatialRow{})
	copy(rows[i+1:], rows[i:])
	rows[i] = r
	h.rows = rows
	return nil
}

// All comparisons use observation time, never append order. A query on
// an old snapshot may need to pass many late writes. Charge every such
// probe and check cancellation even if none of the candidates is visible.
func (h *spatialHistory) lookup(ctx context.Context, q *Query, at int64, x *spatialIndex) (spatialRow, error) {
	var best spatialRow
	stop := sort.Search(len(h.rows), func(i int) bool { return h.rows[i].time > at })
	for i := stop - 1; i >= 0; i-- {
		if h.rows[i].lsn <= q.view.lsn {
			best = h.rows[i]
			break
		}
		if err := spend(&q.left.MaxObservations, 1, "spatial observation candidates"); err != nil {
			return spatialRow{}, err
		}
		if err := ctx.Err(); err != nil {
			return spatialRow{}, err
		}
	}
	if len(h.pages) == 0 || best.lsn != 0 && best.time == at {
		return best, nil
	}
	return h.lookupPages(ctx, q, at, x, best)
}

func (h *spatialHistory) lookupPages(ctx context.Context, q *Query, at int64, x *spatialIndex, best spatialRow) (spatialRow, error) {
	width := x.rowWidth()
	var buf [spatialPageRows * spatialRowWidth]byte
	raw := buf[:spatialPageRows*width]
	if err := q.ReserveBytes(len(buf)); err != nil {
		return spatialRow{}, err
	}
	defer q.ReleaseBytes(len(buf))
	end := sort.Search(len(h.pages), func(i int) bool { return h.pages[i].first > at })
	for i := end - 1; i >= 0; i-- {
		p := &h.pages[i]
		if best.lsn != 0 && p.through <= best.time {
			break
		}
		if err := spend(&q.left.MaxBytes, uint64(spatialPageBytes), "spatial page directory"); err != nil {
			return spatialRow{}, err
		}
		if i%128 == 0 && ctx.Err() != nil {
			return spatialRow{}, ctx.Err()
		}
		if best.lsn != 0 && p.last <= best.time {
			continue
		}
		if err := x.readExtent(q, p.extent, raw); err != nil {
			return spatialRow{}, err
		}
		stop := sort.Search(spatialPageRows, func(k int) bool { return int64(little.Uint64(raw[k*width:])) > at })
		for j := stop - 1; j >= 0; j-- {
			r := getSpatialRow(raw[j*width : (j+1)*width])
			if r.lsn <= q.view.lsn {
				if best.lsn == 0 || r.time > best.time {
					best = r
				}
				break
			}
			if err := spend(&q.left.MaxObservations, 1, "spatial observation candidates"); err != nil {
				return spatialRow{}, err
			}
		}
		if best.lsn != 0 && best.time == at {
			break
		}
	}
	return best, nil
}

// Large scan grids are stored independently, so a lookup reads only the
// grid for the chosen observation. The page checksum also covers its locator.
func (x *spatialIndex) storeGrid(r *spatialRow) error {
	n := 4 * len(r.grid)
	if !x.reserve(n) {
		return errSpatialBudget
	}
	raw := make([]byte, n)
	defer x.release(n)
	for i, v := range r.grid {
		little.PutUint32(raw[i*4:], v)
	}
	var err error
	r.gridFile, err = x.writeExtent(raw)
	if err == nil {
		x.release(n)
		r.grid = nil
	}
	return err
}

func (x *spatialIndex) selectedMembers(ctx context.Context, q *Query, r spatialRow, region spatialBox) ([]uint32, error) {
	if !r.box.overlaps(region) || r.count == 0 {
		return []uint32{}, nil
	}
	if region.covers(r.box) || r.count < minGridMembers {
		return nil, nil
	}
	g := newSpatialGrid(r.box, int(r.count))
	if r.grid == nil {
		n := g.words(int(r.count))
		if err := q.ReserveBytes(8 * n); err != nil {
			return nil, err
		}
		defer q.ReleaseBytes(8 * n)
		raw := make([]byte, n*4)
		if err := x.readExtent(q, r.gridFile, raw); err != nil {
			return nil, err
		}
		r.grid = make([]uint32, n)
		for i := range r.grid {
			r.grid[i] = little.Uint32(raw[i*4:])
		}
	}
	return g.selectMembers(ctx, q, region, r.grid)
}
