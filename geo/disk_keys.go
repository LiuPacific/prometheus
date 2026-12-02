// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bufio"
	"cmp"
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// A sorted row stores the dictionary extent of its full series key, signed
// observation time, absolute LSN, and a checksum of the row and dictionary key.
const keyRowSize = 36

type blockKey struct {
	series string
	time   int64
	lsn    uint64
}

func (k blockKey) compare(other blockKey) int {
	if c := strings.Compare(k.series, other.series); c != 0 {
		return c
	}
	return cmp.Compare(k.time, other.time)
}

type keyIndex struct {
	rows, series *os.File
	count        uint64
}

func openKeyIndex(dir string, count uint64, create bool) (*keyIndex, error) {
	flags := os.O_RDONLY
	if create {
		flags = os.O_CREATE | os.O_EXCL | os.O_WRONLY
	}
	rows, err := os.OpenFile(filepath.Join(dir, "keys.v1"), flags, 0o640)
	if err != nil {
		return nil, err
	}
	dict, err := os.OpenFile(filepath.Join(dir, "series"), flags, 0o640)
	if err != nil {
		return nil, errors.Join(err, rows.Close())
	}
	k := &keyIndex{rows: rows, series: dict, count: count}
	if !create {
		info, err := rows.Stat()
		if err == nil && (info.Size()%keyRowSize != 0 || uint64(info.Size()/keyRowSize) != count) {
			err = fmt.Errorf("invalid key index length in %s", dir)
		}
		if err != nil {
			return nil, errors.Join(err, k.close())
		}
	}
	return k, nil
}

func (k *keyIndex) close() error { return errors.Join(k.rows.Close(), k.series.Close()) }

func writeBlockKeys(dir string, keys []blockKey) (retErr error) {
	slices.SortFunc(keys, func(a, b blockKey) int { return a.compare(b) })
	index, err := openKeyIndex(dir, uint64(len(keys)), true)
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, index.close()) }()
	var offset uint64
	for i, key := range keys {
		if i == 0 || key.series != keys[i-1].series {
			if i > 0 {
				offset += uint64(len(keys[i-1].series))
			}
			if _, err := index.series.WriteString(key.series); err != nil {
				return err
			}
		} else if key.time == keys[i-1].time {
			return errors.New("duplicate series/time in Geo block")
		}
		row := little.AppendUint64(nil, offset)
		row = little.AppendUint64(row, uint64(len(key.series)))
		row = little.AppendUint64(row, uint64(key.time))
		row = little.AppendUint64(row, key.lsn)
		sum := crc32.Update(crc32.Checksum(row, checksums), checksums, []byte(key.series))
		row = little.AppendUint32(row, sum)
		if _, err := index.rows.Write(row); err != nil {
			return err
		}
	}
	return errors.Join(index.rows.Sync(), index.series.Sync())
}

type dictionaryEntry struct {
	offset, length uint64
	labels         string
	loaded         bool
}

func (k *keyIndex) decodeRow(row []byte, dict *dictionaryEntry) (blockKey, error) {
	offset, length := little.Uint64(row), little.Uint64(row[8:])
	if !dict.loaded || offset != dict.offset || length != dict.length {
		series, err := readSlice(k.series, offset, length)
		if err != nil {
			return blockKey{}, err
		}
		*dict = dictionaryEntry{offset: offset, length: length, labels: string(series), loaded: true}
	}
	sum := crc32.Update(crc32.Checksum(row[:32], checksums), checksums, []byte(dict.labels))
	if sum != little.Uint32(row[32:]) {
		return blockKey{}, errors.New("geo block key index checksum mismatch")
	}
	return blockKey{series: dict.labels, time: int64(little.Uint64(row[16:])), lsn: little.Uint64(row[24:])}, nil
}

func (k *keyIndex) at(i uint64) (blockKey, error) {
	var row [keyRowSize]byte
	if _, err := k.rows.ReadAt(row[:], int64(i*keyRowSize)); err != nil {
		return blockKey{}, err
	}
	return k.decodeRow(row[:], new(dictionaryEntry))
}

// Sorted keys with the same series share one dictionary extent. Sequential
// scans reuse that label and read index rows in batches.
func (k *keyIndex) scan(ctx context.Context, start uint64, visit func(blockKey) bool) error {
	if start >= k.count {
		return ctx.Err()
	}
	reader := bufio.NewReader(io.NewSectionReader(k.rows, int64(start*keyRowSize), int64((k.count-start)*keyRowSize)))
	var dict dictionaryEntry
	var row [keyRowSize]byte
	for i := start; i < k.count; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, err := io.ReadFull(reader, row[:]); err != nil {
			return err
		}
		key, err := k.decodeRow(row[:], &dict)
		if err != nil {
			return err
		}
		if !visit(key) {
			break
		}
	}
	return ctx.Err()
}

func (k *keyIndex) lowerBound(ctx context.Context, target blockKey) (uint64, error) {
	lo, hi := uint64(0), k.count
	for lo < hi {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		mid := lo + (hi-lo)/2
		key, err := k.at(mid)
		if err != nil {
			return 0, err
		}
		if key.compare(target) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo, nil
}

func (k *keyIndex) appendRange(ctx context.Context, out []uint64, series string, mint, maxt int64, through uint64) ([]uint64, error) {
	lo, err := k.lowerBound(ctx, blockKey{series: series, time: mint})
	if err != nil {
		return nil, err
	}
	err = k.scan(ctx, lo, func(key blockKey) bool {
		if key.series != series || key.time > maxt {
			return false
		}
		if key.lsn <= through {
			out = append(out, key.lsn)
		}
		return true
	})
	return out, err
}

// sealedSeriesID finds any observation of the series by binary search. Its
// persisted identity is the LSN of the original observation, even when later
// events have earlier timestamps or land in different blocks.
func (d *disk) sealedSeriesID(series string, through uint64) (uint64, error) {
	d.mu.RLock()
	cuts := d.cuts
	d.mu.RUnlock()
	first := uint64(1)
	for _, last := range cuts {
		if first > through {
			break
		}
		id, err := blockSeriesID(d.blockPath(first, last), first, last, series)
		if err != nil {
			return 0, err
		}
		if id != 0 {
			if id > through {
				return 0, nil
			}
			return id, nil
		}
		first = last + 1
	}
	return 0, nil
}

func blockSeriesID(dir string, first, last uint64, series string) (_ uint64, retErr error) {
	index, err := openKeyIndex(dir, last-first+1, false)
	if err != nil {
		return 0, err
	}
	defer func() { retErr = errors.Join(retErr, index.close()) }()
	i, err := index.lowerBound(context.Background(), blockKey{series: series, time: math.MinInt64})
	if err != nil || i == index.count {
		return 0, err
	}
	key, err := index.at(i)
	if err != nil || key.series != series {
		return 0, err
	}
	if key.lsn < first || key.lsn > last {
		return 0, errors.New("invalid indexed observation LSN")
	}
	block, err := openGeoBlock(dir, last-first+1)
	if err != nil {
		return 0, err
	}
	defer func() { retErr = errors.Join(retErr, block.close()) }()
	rec, err := block.legacyIdentity(key.lsn - first)
	if err != nil {
		return 0, err
	}
	if rec.Series != series || rec.SeriesID > key.lsn {
		return 0, errors.New("block series identity does not match key")
	}
	return rec.SeriesID, nil
}

// sealedRange queries only immutable persisted keys, including blocks containing
// late observations. An earlier snapshot can end inside a subsequently sealed block.
func (d *disk) sealedRange(ctx context.Context, series string, mint, maxt int64, through uint64) ([]uint64, error) {
	if mint > maxt {
		return nil, ctx.Err()
	}
	var out []uint64
	err := d.walkKeyIndexes(ctx, through, func(index *keyIndex) error {
		var err error
		out, err = index.appendRange(ctx, out, series, mint, maxt, through)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// sealedSeries lists the unique labels of records visible at the cutoff. In
// particular, an early timestamp in a late-arriving series does not reveal it
// to a snapshot taken before the corresponding LSN.
func (d *disk) sealedSeries(ctx context.Context, through uint64) ([]string, error) {
	names := map[string]struct{}{}
	err := d.visitSeries(ctx, through, func(name string) error {
		names[name] = struct{}{}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return slices.Sorted(maps.Keys(names)), nil
}

func (d *disk) walkKeyIndexes(ctx context.Context, through uint64, visit func(*keyIndex) error) error {
	if d.v3 != nil {
		return d.v3.walkIndexes(ctx, through, visit)
	}
	d.mu.RLock()
	cuts := d.cuts // A new manifest publishes a new slice; existing cuts are immutable.
	d.mu.RUnlock()
	first := uint64(1)
	for _, last := range cuts {
		if err := ctx.Err(); err != nil {
			return err
		}
		if first > through {
			break
		}
		index, err := openKeyIndex(d.blockPath(first, last), last-first+1, false)
		if err != nil {
			return err
		}
		if err = errors.Join(visit(index), index.close()); err != nil {
			return err
		}
		first = last + 1
	}
	return ctx.Err()
}

func verifyBlockKeys(dir string, block *blockFiles, first, last uint64) (retErr error) {
	index, err := openKeyIndex(dir, last-first+1, false)
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, index.close()) }()
	var previous blockKey
	for i := uint64(0); i < index.count; i++ {
		key, err := index.at(i)
		if err != nil {
			return err
		}
		if (i > 0 && previous.compare(key) >= 0) || key.lsn < first || key.lsn > last {
			return errors.New("invalid Geo block key order or LSN")
		}
		r, err := block.legacyIdentity(key.lsn - first)
		if err != nil {
			return err
		}
		if key.series != r.Series || key.time != r.Time || r.SeriesID > key.lsn {
			return errors.New("geo block key does not match observation")
		}
		previous = key
	}
	return nil
}
