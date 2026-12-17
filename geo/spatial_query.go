// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"errors"
	"math"

	"github.com/prometheus/prometheus/model/labels"
)

// bindSpatial runs after validation, before reading the first row. The
// enclosing result operator can provide a region even without geo_contain.
func (it *ObservationIterator) bindSpatial(b spatialBox) {
	it.spatial = true
	it.region = b
	if len(it.chosen) == 1 {
		for name, schema := range it.chosen {
			it.index = it.query.view.s.spatial.Load().match(name, schema)
		}
	}
}

// A broad selector can borrow the already ordered dictionary. A partial
// generation cannot prove the set of visible identities. Keep using the
// ordinary postings path for keyed selectors and during those gaps.
func (it *ObservationIterator) orderedSeries(visit func(string, *seriesSummary, uint64) error) (bool, error) {
	if len(it.chosen) != 1 {
		return false, nil
	}
	v := it.query.view
	var x *spatialIndex
	for name, schema := range it.chosen {
		x = v.s.spatial.Load().match(name, schema)
	}
	if x == nil {
		return false, nil
	}
	x.mu.RLock()
	defer x.mu.RUnlock()
	if !x.built || x.moving || x.through < v.lsn || x.sorted != len(x.ordered) {
		return false, nil
	}
	// A window deliberately forgets inactive series. Only a complete
	// identity set can replace the ordinary selector and its diagnostics.
	if x.window > 0 {
		v.s.indexMu.RLock()
		complete := len(x.ordered) == len(v.s.summaries)
		v.s.indexMu.RUnlock()
		if !complete {
			return false, nil
		}
	}
	for _, entry := range x.ordered {
		if err := it.ctx.Err(); err != nil {
			return true, err
		}
		ss := entry.summary
		if ss.id <= v.lsn {
			if err := visit(ss.name, ss, entry.latest.lsn); err != nil {
				return true, err
			}
		}
	}
	return true, nil
}

// spatialKey chooses the temporal version before testing its envelope.
// An unavailable proof falls through to the exact original resolver.
func (it *ObservationIterator) spatialKey(c observationCandidate, schema MetricSchema, age int64) (latestMatch, bool, error) {
	x := it.index
	if len(it.chosen) != 1 {
		x = it.query.view.s.spatial.Load().match(c.labels.Get(labels.MetricName), schema)
	}
	if x == nil {
		return latestMatch{}, false, nil
	}
	x.mu.RLock()
	defer x.mu.RUnlock()
	row, reason, err := x.resolve(it, c)
	if err == nil && reason == spatialUsed && row.conflict {
		reason = spatialConflict
	}
	if err == nil && reason == spatialUsed && (it.atMS < math.MinInt64+age || row.time >= it.atMS-age) {
		if x.kind == scanBody {
			it.ordinals, err = x.selectedMembers(it.ctx, it.query, row, it.region)
		} else if !it.region.overlaps(row.box) {
			it.elided = true
		}
	}
	if errors.Is(err, errSpatialRead) {
		reason, err = spatialDamaged, nil
	}
	if err != nil {
		return latestMatch{}, false, err
	}
	x.stats.selections[reason].Add(1)
	if reason != spatialUsed {
		return latestMatch{}, false, nil
	}
	q := it.query
	if err := spend(&q.left.MaxObservations, 1, "observation candidates"); err != nil {
		return latestMatch{}, false, err
	}
	if err := spend(&q.left.MaxBytes, uint64(x.rowWidth()), "spatial index bytes"); err != nil {
		return latestMatch{}, false, err
	}
	return latestMatch{blockKey: blockKey{time: row.time, lsn: row.lsn}}, true, nil
}

// resolve holds x.mu for the directory, the tail and optional scratch
// reads. It returns no references to storage outside the caller's lease.
func (x *spatialIndex) resolve(it *ObservationIterator, c observationCandidate) (spatialRow, int, error) {
	q := it.query
	v := q.view
	if x.invalid.Load() {
		return spatialRow{}, spatialDamaged, nil
	}
	if !x.built || x.moving {
		if reason := x.stats.lastFailure.Load(); reason != 0 {
			return spatialRow{}, int(reason), nil
		}
		return spatialRow{}, spatialBuilding, nil
	}
	// A current summary may already prove the latest row despite an
	// unrelated publication above the index frontier.
	if x.through < v.lsn && (x.scope != "latest" || c.latest == 0 || c.latest > x.through) {
		return spatialRow{}, spatialBehind, nil
	}
	s := x.series[c.id]
	if s == nil {
		return spatialRow{}, spatialOutside, nil
	}
	if x.scope == "latest" {
		r := s.latest
		if r.lsn > v.lsn {
			return spatialRow{}, spatialSnapshot, nil
		}
		if r.lsn == 0 || r.time > it.atMS {
			return spatialRow{}, spatialOutside, nil
		}
		return r, spatialUsed, nil
	}
	if s.history == nil {
		return spatialRow{}, spatialOutside, nil
	}
	if x.window > 0 {
		if it.atMS > v.nowMS || it.atMS < windowStart(v.nowMS, x.window) || it.atMS >= x.next {
			return spatialRow{}, spatialOutside, nil
		}
	}
	r, err := s.history.lookup(it.ctx, q, it.atMS, x)
	if err != nil {
		return spatialRow{}, spatialDamaged, err
	}
	if r.lsn == 0 || x.window > 0 && r.time < windowStart(v.nowMS, x.window) {
		return spatialRow{}, spatialOutside, nil
	}
	return r, spatialUsed, nil
}
