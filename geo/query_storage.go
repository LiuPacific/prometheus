// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"cmp"
	"context"
	"math"
	"slices"
)

// visitSeries streams visible labels and avoids allocating an unbounded list
// before the query can apply its limits. Labels may repeat across blocks.
func (d *disk) visitSeries(ctx context.Context, through uint64, visit func(string) error) error {
	return d.walkKeyIndexes(ctx, through, func(index *keyIndex) error {
		// Most short series use a single buffered pass. Once a long run is
		// known to be visible, seek directly to the next label set.
		for pos := uint64(0); pos < index.count; {
			var previous string
			var repeats int
			var found, skip bool
			var visitErr error
			err := index.scan(ctx, pos, func(key blockKey) bool {
				pos++
				if key.series != previous {
					previous = key.series
					found = false
					repeats = 0
				}
				if !found && key.lsn <= through {
					visitErr = visit(key.series)
					found = true
				}
				repeats++
				skip = found && repeats >= 32
				return visitErr == nil && !skip
			})
			if err != nil {
				return err
			}
			if visitErr != nil {
				return visitErr
			}
			if skip {
				pos, err = index.lowerBound(ctx, blockKey{series: previous + "\x00", time: math.MinInt64})
				if err != nil {
					return err
				}
			}
		}
		return nil
	})
}

// queryKeys reads only time and LSN from the index. A latest query finds the
// rightmost eligible observation in each block without replaying its history.
func (d *disk) queryKeys(ctx context.Context, series string, mint, maxt int64, through uint64, latest bool, visit func(blockKey) error) error {
	return d.walkKeyIndexes(ctx, through, func(index *keyIndex) error {
		if latest {
			i, err := index.lowerBound(ctx, blockKey{series: series, time: maxt})
			if err != nil {
				return err
			}
			if i < index.count {
				key, err := index.at(i)
				if err != nil {
					return err
				}
				if key.series == series && key.time == maxt {
					i++
				}
			}
			for i > 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
				i--
				key, err := index.at(i)
				if err != nil {
					return err
				}
				if key.series != series || key.time < mint {
					break
				}
				if key.lsn <= through {
					return visit(key)
				}
			}
			return nil
		}
		i, err := index.lowerBound(ctx, blockKey{series: series, time: mint})
		if err != nil {
			return err
		}
		var visitErr error
		err = index.scan(ctx, i, func(key blockKey) bool {
			if key.series != series || key.time > maxt {
				return false
			}
			if key.lsn <= through {
				visitErr = visit(key)
			}
			return visitErr == nil
		})
		if err != nil {
			return err
		}
		return visitErr
	})
}

func (q *Query) keys(ctx context.Context, series string, mint, maxt int64, latest bool) ([]blockKey, error) {
	var keys []blockKey
	visit := func(k blockKey) error {
		if latest && len(keys) > 0 {
			if k.time > keys[0].time {
				keys[0] = k
			}
			return nil
		}
		if err := spend(&q.left.MaxObservations, 1, "observations"); err != nil {
			return err
		}
		keys = append(keys, k)
		return nil
	}
	s := q.view.s
	s.indexMu.RLock()
	cut := min(s.sealed, q.view.lsn)
	if idx := s.series[series]; idx != nil {
		for t, n := range idx.times {
			if err := ctx.Err(); err != nil {
				s.indexMu.RUnlock()
				return nil, err
			}
			if n <= q.view.lsn && t >= mint && t <= maxt {
				if err := visit(blockKey{time: t, lsn: n}); err != nil {
					s.indexMu.RUnlock()
					return nil, err
				}
			}
		}
	}
	s.indexMu.RUnlock()
	if cut > 0 {
		if err := s.log.queryKeys(ctx, series, mint, maxt, cut, latest, visit); err != nil {
			return nil, err
		}
	}
	slices.SortFunc(keys, func(a, b blockKey) int { return cmp.Compare(a.time, b.time) })
	return keys, nil
}

// The left endpoint of a raw window is excluded unless it lies outside the
// representable Unix millisecond domain.
func windowStart(t, window int64, history bool) int64 {
	if t < math.MinInt64+window {
		return math.MinInt64
	}
	start := t - window
	if history && start < math.MaxInt64 {
		return start + 1
	}
	return start
}
