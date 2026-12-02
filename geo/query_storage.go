// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"math"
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

// latestKey visits the newest observation visible in each sealed index at maxt.
func (d *disk) latestKey(ctx context.Context, series string, maxt int64, through uint64, inspect func() error, visit func(blockKey)) error {
	return d.walkKeyIndexes(ctx, through, func(index *keyIndex) error {
		i, err := index.lowerBound(ctx, blockKey{series: series, time: maxt})
		if err != nil {
			return err
		}
		if i < index.count {
			if err := inspect(); err != nil {
				return err
			}
			key, err := index.at(i)
			if err != nil {
				return err
			}
			if key.series == series && key.time == maxt {
				i++
			}
		}
		for i > 0 {
			if err := inspect(); err != nil {
				return err
			}
			i--
			key, err := index.at(i)
			if err != nil {
				return err
			}
			if key.series != series {
				break
			}
			if key.lsn <= through {
				visit(key)
				return nil
			}
		}
		return nil
	})
}

func (q *Query) latest(ctx context.Context, series string, maxt int64) (blockKey, bool, error) {
	var best blockKey
	visit := func(k blockKey) {
		if best.lsn == 0 || k.time > best.time {
			best = k
		}
	}
	inspect := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		return spend(&q.left.MaxObservations, 1, "observation candidates")
	}
	if k, ok := q.view.s.latestCandidate(series, maxt, q.view.lsn); ok {
		if err := inspect(); err != nil {
			return blockKey{}, false, err
		}
		return k, true, nil
	}
	err := q.view.visitHead(ctx, series, math.MinInt64, math.MaxInt64, func(ts int64, n uint64) error {
		if err := inspect(); err != nil {
			return err
		}
		if ts <= maxt {
			visit(blockKey{time: ts, lsn: n})
		}
		return nil
	})
	if err != nil {
		return blockKey{}, false, err
	}
	if best.lsn != 0 && best.time == maxt {
		return best, true, nil
	}
	// Sealed windows may already own keys above the WAL recycling frontier.
	if best.lsn == 0 {
		err = q.view.s.log.latestKey(ctx, series, maxt, q.view.lsn, inspect, visit)
	} else {
		err = q.view.s.storage.latestKeyAfter(ctx, series, best.time, maxt, q.view.lsn, inspect, visit)
	}
	return best, best.lsn != 0, err
}

// The first durable LSN of a series remains its identity across all windows.
// The summary table covers every visible series, including fully archived ones.
func (v View) visitSeries(ctx context.Context, visit func(string) error) error {
	return v.visitSeriesSummaries(ctx, func(name string, _ *seriesSummary) error { return visit(name) })
}

func (v View) visitSeriesSummaries(ctx context.Context, visit func(string, *seriesSummary) error) error {
	s := v.s
	s.indexMu.RLock()
	defer s.indexMu.RUnlock()
	for name, summary := range s.summaries {
		if err := ctx.Err(); err != nil {
			return err
		}
		if summary.id <= v.lsn {
			if err := visit(name, summary); err != nil {
				return err
			}
		}
	}
	return ctx.Err()
}

// Visit committed rows under the lock that protects chunk append and removal.
func (v View) visitHead(ctx context.Context, series string, mint, maxt int64, visit func(int64, uint64) error) error {
	s := v.s
	s.indexMu.RLock()
	defer s.indexMu.RUnlock()
	return s.visitHeadRows(series, mint, maxt, v.lsn, func(ts int64, lsn uint64) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		return visit(ts, lsn)
	})
}
