// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"errors"
	"fmt"
	"math"
)

func (c *chunkDisk) readRecord(n uint64) (Record, error) {
	r, _, err := c.readQueryRecord(context.Background(), n, nil, nil)
	return r, err
}

func (c *chunkDisk) readQueryRecord(ctx context.Context, n uint64, q *Query, source *mappedChunk) (Record, int, error) {
	if err := ctx.Err(); err != nil {
		return Record{}, 0, err
	}
	if source != nil {
		i := source.find(n)
		if i < 0 {
			return Record{}, 0, errNativePart
		}
		return source.readColumnRecord(ctx, i, q)
	}
	m, release := c.pinReadable()
	defer release()
	for p, e := range m.coveringLSN(ctx, n) {
		if e != nil {
			return Record{}, 0, e
		}
		if q != nil {
			q.probes.disk++
		}
		v, err := mapQueryChunk(c.partDir(p), p, &c.mappings)
		if err != nil {
			return Record{}, 0, err
		}
		i := v.find(n)
		if i < 0 {
			v.close()
			continue
		}
		defer v.close()
		return v.readColumnRecord(ctx, i, q)
	}
	return Record{}, 0, fmt.Errorf("unknown Geo LSN %d", n)
}

func (v *mappedChunk) readColumnRecord(ctx context.Context, i int, q *Query) (Record, int, error) {
	row, err := v.nativeRow(i, true)
	if err != nil {
		return Record{}, 0, err
	}
	return v.projectColumnRow(ctx, row, q)
}

func (c *chunkDisk) walkIndexes(ctx context.Context, through uint64, visit func(*keyIndex) error) error {
	return c.walkTimeIndexes(ctx, through, "", math.MinInt64, math.MaxInt64, nil, visit)
}

func (c *chunkDisk) walkTimeIndexes(ctx context.Context, through uint64, series string, mint, maxt int64, best *blockKey, visit func(*keyIndex) error) error {
	firstWindow, lastWindow := geoWindow(mint), geoWindow(maxt)
	firstMS, lastMS := windowOffset(mint), windowOffset(maxt)
	var id uint64
	if series != "" && c.lookupSeriesID != nil {
		id = c.lookupSeriesID(series)
	}
	m, release := c.pinReadable()
	defer release()
	one := func(path string, p chunkPart) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		idx, err := openPartKeyIndex(path, p, &c.mappings)
		if err != nil {
			return err
		}
		return errors.Join(visit(idx), idx.close())
	}
	// The greatest timestamp in each part is an upper bound even if
	// backfills overlap an earlier flush or the snapshot predates it.
	// Seek both durable tables and the staged overlay in the same order.
	order := byWindow
	seek := func(p chunkPart) bool {
		return p.Window > firstWindow || p.Window == firstWindow && p.LastMS >= firstMS
	}
	if best != nil {
		order = byLatest
		seek = func(p chunkPart) bool { return p.Window <= lastWindow }
	}
	for p, e := range m.parts(order, seek) {
		if e != nil {
			return e
		}
		if p.Window > lastWindow || p.Window < firstWindow || p.Window == firstWindow && p.LastMS < firstMS {
			break
		}
		if best != nil && best.lsn != 0 {
			w := geoWindow(best.time)
			if best.time == maxt || p.Window < w || p.Window == w && p.LastMS <= windowOffset(best.time) {
				break
			}
		}
		if p.Window == lastWindow && p.FirstMS > lastMS {
			continue
		}
		if p.Min > through || id != 0 && (id < p.MinID || id > p.MaxID) {
			continue
		}
		if err := one(c.partDir(p), p); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (c *chunkDisk) sealedRange(ctx context.Context, series string, mint, maxt int64, through uint64) ([]uint64, error) {
	var out []uint64
	err := c.walkTimeIndexes(ctx, through, series, mint, maxt, nil, func(k *keyIndex) error {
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

// An exact match at the evaluation instant can be decoded under the
// original catalog pin. Older matches still have to pass the age check
// and may be superseded by keys in other parts.
type latestMatch struct {
	blockKey
	exact Record
}

func (c *chunkDisk) latestBetween(ctx context.Context, series string, mint, maxt int64, through uint64, inspect func() error, q *Query) (latestMatch, error) {
	var best latestMatch
	err := c.walkTimeIndexes(ctx, through, series, mint, maxt, &best.blockKey, func(idx *keyIndex) error {
		if q != nil {
			q.probes.disk++
		}
		from := mint
		if best.lsn != 0 {
			if best.time == maxt {
				return nil
			}
			from = best.time + 1
		}
		k, err := idx.latest(ctx, blockKey{series: series, time: maxt}, from, through, inspect)
		if err != nil || k.lsn == 0 {
			return err
		}
		best.blockKey = k
		if k.time == maxt && q != nil {
			best.exact, err = q.readArchived(ctx, series, k.lsn, idx.packed)
		}
		return err
	})
	return best, err
}
