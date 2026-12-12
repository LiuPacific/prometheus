// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"

	"github.com/prometheus/prometheus/tsdb/fileutil"
)

var errWALReclaimed = errors.New("WAL segment reclaimed")

func (c *chunkDisk) verifyCoveredSegment(path string, first, end uint64) error {
	view, err := fileutil.OpenMmapFile(path)
	if err != nil {
		return err
	}
	defer view.Close()
	data := view.Bytes()
	// A crash during reclamation can leave a marker for a segment
	// already covered in full by the durable native catalog.
	if c.nativeFormat && first <= end && string(data) == walStreamMarker {
		return nil
	}
	if first <= legacyEnd(c.catalog) {
		data, first, err = c.verifyLegacyOverlap(data, first)
		if err != nil {
			return err
		}
	}
	for n := first; len(data) > 0; n++ {
		if n > end {
			if c.nativeFormat && n == c.catalog.WALBase+1 && n == end+1 {
				// The new root is durable, but the old active segment was
				// not yet unlinked. Only its incomplete, unconfirmed tail
				// may follow the records verified above.
				if _, err := walFrame(data, n, c.compactWAL); errors.Is(err, io.ErrUnexpectedEOF) {
					return nil
				}
			}
			return errors.New("WAL segment straddles checkpoint")
		}
		frame, err := walFrame(data, n, c.compactWAL)
		if err != nil {
			return err
		}
		r, err := c.decodeWALRecord(string(frame[:4]), n, frame[frameHeader:])
		if err != nil {
			return err
		}
		if err = c.recoverWAL(n, r, func(uint64, Record) error { return errors.New("uncovered checkpoint LSN") }); err != nil {
			return err
		}
		data = data[len(frame):]
	}
	return nil
}

// An interrupted 009 checkpoint may still have its complete, older WAL on
// disk. Verify its byte-exact observations against the imported columnar
// blocks before discarding that WAL. Keep one block and one large scan mapped.
func (c *chunkDisk) verifyLegacyOverlap(data []byte, n uint64) ([]byte, uint64, error) {
	tmp, err := os.MkdirTemp(filepath.Join(c.dir, "blocks"), ".build-")
	if err != nil {
		return nil, 0, err
	}
	defer os.RemoveAll(tmp)
	first := uint64(1)
	for end, err := range c.catalog.legacy() {
		if err != nil {
			return nil, 0, err
		}
		if n <= end {
			b, err := openGeoBlock(c.blockPath(first, end), end-first+1)
			if err != nil {
				return nil, 0, err
			}
			original := legacyFrames{block: b, first: first, workBytes: c.workBytes, scratchDir: tmp}
			for n <= end && len(data) > 0 {
				var f, expected []byte
				if f, err = walFrame(data, n, false); err != nil {
					break
				}
				if expected, err = original.read(n); err != nil {
					break
				}
				if !bytes.Equal(f, expected) {
					err = errors.New("WAL and legacy block disagree")
					break
				}
				data = data[len(f):]
				n++
			}
			original.closeFrame()
			if err = errors.Join(err, b.close()); err != nil {
				return nil, 0, err
			}
			if len(data) == 0 {
				break
			}
		}
		first = end + 1
	}
	return data, n, nil
}

func (c *chunkDisk) readRecord(n uint64) (Record, error) {
	r, _, err := c.readQueryRecord(context.Background(), n, nil)
	return r, err
}

func (c *chunkDisk) readQueryRecord(ctx context.Context, n uint64, q *Query) (Record, int, error) {
	if err := ctx.Err(); err != nil {
		return Record{}, 0, err
	}
	// Open the WAL handle while its descriptor is still protected. If GC has
	// already removed the segment, the next pinned catalog contains its records.
	c.mu.RLock()
	i := sort.Search(len(c.segments), func(i int) bool { return c.segments[i].first > n }) - 1
	if (q == nil || !c.nativeFormat) && i >= 0 && n-c.segments[i].first < c.segments[i].count {
		s := c.segments[i]
		f, off, err := s.openFrame(n)
		limit := s.bytes
		c.mu.RUnlock()
		if err != nil {
			return Record{}, 0, err
		}
		defer f.Close()
		r, _, err := c.readFrame(f, off, limit, n, q)
		if err != nil || q == nil {
			return r, 0, err
		}
		count, err := q.wireMemberCount(ctx, r.Body)
		return r, count, err
	}
	c.mu.RUnlock()
	m, release := c.pin()
	defer release()
	first := uint64(1)
	for last, err := range m.legacy() {
		if err != nil {
			return Record{}, 0, err
		}
		if n >= first && n <= last {
			v, err := openGeoBlock(c.blockPath(first, last), last-first+1)
			if err != nil {
				return Record{}, 0, err
			}
			defer func() { _ = v.close() }()
			if q != nil {
				return v.queryRead(ctx, n-first, q)
			}
			r, err := v.read(n - first)
			return r, 0, err
		}
		first = last + 1
	}
	for p, e := range m.parts(byLSN, nil) {
		if e != nil {
			return Record{}, 0, e
		}
		if p.Min > n {
			break
		}
		if n < p.Min || n > p.Max {
			continue
		}
		v, err := mapChunk(c.partDir(p), p)
		if err != nil {
			return Record{}, 0, err
		}
		i := v.find(n)
		if i < 0 {
			v.close()
			continue
		}
		raw, err := v.rawRow(i)
		if err != nil {
			v.close()
			return Record{}, 0, err
		}
		if q != nil && bytes.HasPrefix(raw, []byte(nativeRowMagic)) {
			defer v.close()
			row, err := v.nativeRow(i, true)
			if err != nil {
				return Record{}, 0, err
			}
			size := uint64(len(raw)) + uint64(len(row.series))
			if row.kind == scanBody {
				extent := little.Uint64(row.payload[16:])
				if extent > math.MaxInt64-size {
					return Record{}, 0, errNativePart
				}
				size += extent
			}
			if err = spend(&q.left.MaxBytes, size, "bytes"); err != nil {
				return Record{}, 0, err
			}
			if err = q.reserveRead(size); err != nil {
				return Record{}, 0, err
			}
			data, err := v.geometryBytes(row)
			if err != nil {
				return Record{}, 0, err
			}
			r := Record{SeriesID: row.id, Time: row.time, Series: string(row.series), CRS: string(row.crs)}
			if row.kind == opaqueBody {
				r.Body = bytes.Clone(data)
				n, err := q.wireMemberCount(ctx, data)
				return r, n, err
			}
			r.native, err = v.decodePartGeometry(row, data, q)
			if err != nil {
				return Record{}, 0, err
			}
			n, _ := r.nativeMemberCount()
			return r, n, nil
		}
		f, err := v.frame(i)
		if err != nil {
			v.close()
			return Record{}, 0, err
		}
		if q != nil {
			size := uint64(len(f) - frameHeader)
			if err = spend(&q.left.MaxBytes, size, "bytes"); err == nil {
				err = q.reserveRead(size)
			}
			if err != nil {
				v.close()
				return Record{}, 0, err
			}
		}
		r, err := decodeChunkFrame(f, n)
		r.Body = bytes.Clone(r.Body)
		v.close()
		if err != nil || q == nil {
			return r, 0, err
		}
		count, err := q.wireMemberCount(ctx, r.Body)
		return r, count, err
	}
	return Record{}, 0, fmt.Errorf("unknown Geo LSN %d", n)
}

func (c *chunkDisk) walkIndexes(ctx context.Context, through uint64, visit func(*keyIndex) error) error {
	return c.walkWindowIndexes(ctx, through, "", math.MinInt64, math.MaxInt64, visit)
}

func (c *chunkDisk) walkWindowIndexes(ctx context.Context, through uint64, series string, firstWindow, lastWindow int64, visit func(*keyIndex) error) error {
	var id uint64
	if series != "" && c.lookupSeriesID != nil {
		id = c.lookupSeriesID(series)
	}
	m, release := c.pin()
	defer release()
	one := func(path string, count uint64) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		idx, err := openKeyIndex(path, count, false)
		if err != nil {
			return err
		}
		return errors.Join(visit(idx), idx.close())
	}
	first := uint64(1)
	for last, err := range m.legacy() {
		if err != nil {
			return err
		}
		if first > through {
			break
		}
		if err := one(c.blockPath(first, last), last-first+1); err != nil {
			return err
		}
		first = last + 1
	}
	for p, e := range m.parts(byWindow, func(p chunkPart) bool { return p.Window >= firstWindow }) {
		if e != nil {
			return e
		}
		if p.Window > lastWindow {
			break
		}
		if p.Min > through || id != 0 && (id < p.MinID || id > p.MaxID) {
			continue
		}
		if err := one(c.partDir(p), p.Count); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (c *chunkDisk) sealedRange(ctx context.Context, series string, mint, maxt int64, through uint64) ([]uint64, error) {
	var out []uint64
	err := c.walkWindowIndexes(ctx, through, series, geoWindow(mint), geoWindow(maxt), func(k *keyIndex) error {
		var err error
		out, err = k.appendRange(ctx, out, series, mint, maxt, through)
		return err
	})
	return out, err
}

func (c *chunkDisk) sealedSeriesID(series string, through uint64) (uint64, error) {
	ns, err := c.sealedRange(context.Background(), series, math.MinInt64, math.MaxInt64, through)
	if err != nil || len(ns) == 0 {
		return 0, err
	}
	r, err := c.readRecord(ns[0])
	return r.SeriesID, err
}

func (c *chunkDisk) latestKeyAfter(ctx context.Context, series string, after, maxt int64, through uint64, inspect func() error, visit func(blockKey)) error {
	return c.walkWindowIndexes(ctx, through, series, geoWindow(after), geoWindow(maxt), func(idx *keyIndex) error {
		i, err := idx.lowerBound(ctx, blockKey{series: series, time: maxt})
		if err != nil {
			return err
		}
		if i < idx.count {
			k, err := idx.at(i)
			if err != nil {
				return err
			}
			if k.series == series && k.time == maxt {
				i++
			}
		}
		for i > 0 {
			i--
			k, err := idx.at(i)
			if err != nil {
				return err
			}
			if k.series != series || k.time <= after {
				break
			}
			if err = inspect(); err != nil {
				return err
			}
			if k.lsn <= through {
				visit(k)
				break
			}
		}
		return nil
	})
}
