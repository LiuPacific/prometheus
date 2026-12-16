// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"math"
)

// visitSeries streams visible labels and avoids allocating an unbounded list
// before the query can apply its limits. Labels may repeat across blocks.
func (d *chunkDisk) visitSeries(ctx context.Context, through uint64, visit func(string) error) error {
	return d.walkIndexes(ctx, through, func(index *keyIndex) error {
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
				pos, _, err = index.lowerBound(ctx, blockKey{series: previous + "\x00", time: math.MinInt64})
				if err != nil {
					return err
				}
			}
		}
		return nil
	})
}

func (q *Query) latest(ctx context.Context, series string, maxt int64) (latestMatch, error) {
	var best latestMatch
	inspect := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		return spend(&q.left.MaxObservations, 1, "observation candidates")
	}
	if k, ok := q.view.s.latestCandidate(series, maxt, q.view.lsn); ok {
		if err := inspect(); err != nil {
			return latestMatch{}, err
		}
		return latestMatch{blockKey: k}, nil
	}
	s := q.view.s
	// A bounded L0 or L1 newer than the evaluation instant can be
	// skipped before touching its row index. Keep the legacy Head's
	// full traversal and observation budget unchanged.
	throughTime := int64(math.MaxInt64)
	if s.opts.ParallelParts {
		throughTime = maxt
	}
	s.indexMu.RLock()
	err := s.visitResident(series, math.MinInt64, throughTime, q.view.lsn, &q.probes, func(ts int64, n uint64) error {
		if err := inspect(); err != nil {
			return err
		}
		if ts <= maxt && (best.lsn == 0 || ts > best.time) {
			best.blockKey = blockKey{time: ts, lsn: n}
		}
		return nil
	})
	s.indexMu.RUnlock()
	if err != nil {
		return latestMatch{}, err
	}
	if best.lsn != 0 && best.time == maxt {
		return best, nil
	}
	// Sealed windows can already own keys above the WAL recycling frontier.
	mint := int64(math.MinInt64)
	if best.lsn != 0 {
		mint = best.time + 1
	}
	disk, err := q.view.s.storage.latestBetween(ctx, series, mint, maxt, q.view.lsn, inspect, q)
	if disk.lsn != 0 {
		best = disk
	}
	return best, err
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
	return v.scanSummaries(ctx, visit)
}

func (v View) scanSummaries(ctx context.Context, visit func(string, *seriesSummary) error) error {
	for name, summary := range v.s.summaries {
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
