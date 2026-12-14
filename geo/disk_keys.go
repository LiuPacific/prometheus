// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"io"
	"maps"
	"slices"
	"strings"
)

// Each sorted row contains its length-prefixed dictionary entry offset,
// time within the part window, absolute LSN and a checksum over key and label.
const keyRowSize = 24

type blockKey struct {
	series string
	time   int64
	lsn    uint64
}

type keyIndex struct {
	packed *mappedChunk
	count  uint64
}

func openPartKeyIndex(dir string, p chunkPart, cache *queryMappings) (*keyIndex, error) {
	v, err := mapQueryChunk(dir, p, cache)
	if err != nil {
		return nil, err
	}
	return &keyIndex{packed: v, count: p.Count}, nil
}

func (k *keyIndex) close() error { k.packed.close(); return nil }
func (k *keyIndex) at(i uint64) (blockKey, error) {
	if i >= k.count {
		return blockKey{}, io.EOF
	}
	key, err := k.packed.key(int(i))
	if err != nil {
		return blockKey{}, err
	}
	return blockKey{series: string(key.series), time: key.time, lsn: key.lsn}, nil
}

func (k *keyIndex) scan(ctx context.Context, start uint64, visit func(blockKey) bool) error {
	for i := start; i < k.count; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		key, err := k.at(i)
		if err != nil {
			return err
		}
		if !visit(key) {
			break
		}
	}
	return ctx.Err()
}

// A key occurs at most once in a part. Return its LSN on an exact
// hit while the dictionary entry and row checksum are still available.
func (k *keyIndex) lowerBound(ctx context.Context, target blockKey) (pos, lsn uint64, err error) {
	lo, hi := uint64(0), k.count
	for lo < hi {
		if err := ctx.Err(); err != nil {
			return 0, 0, err
		}
		mid := lo + (hi-lo)/2
		key, err := k.packed.key(int(mid))
		if err != nil {
			return 0, 0, err
		}
		d := strings.Compare(borrowedHistoryText(key.series), target.series)
		switch {
		case d < 0 || d == 0 && key.time < target.time:
			lo = mid + 1
		case d == 0 && key.time == target.time:
			return mid, key.lsn, nil
		default:
			hi = mid
		}
	}
	return lo, 0, nil
}

// Inspect only timestamps at or before the evaluation instant. Skip a row
// outside the snapshot even if its timestamp matched exactly.
func (k *keyIndex) latest(ctx context.Context, target blockKey, mint int64, through uint64, inspect func() error) (blockKey, error) {
	pos, n, err := k.lowerBound(ctx, target)
	if err != nil {
		return blockKey{}, err
	}
	if n != 0 {
		if err := inspect(); err != nil {
			return blockKey{}, err
		}
		if n <= through {
			target.lsn = n
			return target, nil
		}
	}
	for pos > 0 {
		pos--
		key, err := k.packed.key(int(pos))
		if err != nil {
			return blockKey{}, err
		}
		if key.time < mint || borrowedHistoryText(key.series) != target.series {
			break
		}
		if err := inspect(); err != nil {
			return blockKey{}, err
		}
		if key.lsn <= through {
			return blockKey{series: target.series, time: key.time, lsn: key.lsn}, nil
		}
	}
	return blockKey{}, nil
}

func (k *keyIndex) appendRange(ctx context.Context, out []uint64, series string, mint, maxt int64, through uint64) ([]uint64, error) {
	lo, _, err := k.lowerBound(ctx, blockKey{series: series, time: mint})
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
func (d *chunkDisk) sealedSeries(ctx context.Context, through uint64) ([]string, error) {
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
