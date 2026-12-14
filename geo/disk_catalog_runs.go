// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"errors"
	"iter"
	"os"
)

// A small publication writes one new, sorted table of recent additions.
// Keep at most two immutable tables in any read view. A removal or a full
// addition table merges both back into a single ordered generation. This
// limits write amplification without building a resident copy of the index.
const recentCatalogParts = 128

// A pin on a split catalog protects the earlier generation as well as the
// table of additions. Intermediate generations can be collected together
// at the next consolidation, bounded by recentCatalogParts publications.
func (m chunkCatalog) oldestIndex() uint64 {
	if m.BaseCount != 0 {
		return m.BaseGeneration
	}
	return m.Generation
}

func (m chunkCatalog) baseIndex() chunkCatalog {
	if m.BaseCount != 0 {
		m.Count, m.Generation, m.path = m.BaseCount, m.BaseGeneration, ""
		m.BaseCount, m.BaseGeneration = 0, 0
	}
	return m
}

func (m chunkCatalog) recentIndex() chunkCatalog {
	m.Count -= m.BaseCount
	m.BaseCount, m.BaseGeneration = 0, 0
	return m
}

func (m chunkCatalog) validateIndexFiles() error {
	if m.BaseCount == 0 {
		if m.BaseGeneration != 0 {
			return errors.New("invalid Geo catalog base generation")
		}
	} else {
		added := m.Count - m.BaseCount
		if m.BaseCount < recentCatalogParts || m.BaseGeneration == 0 || m.BaseGeneration >= m.Generation ||
			added < 1 || added > recentCatalogParts || m.Generation-m.BaseGeneration > uint64(added) {
			return errors.New("invalid Geo incremental catalog boundary")
		}
		if err := m.baseIndex().validateExtent(); err != nil {
			return err
		}
	}
	if m.Generation != 0 || m.Count != 0 {
		return m.recentIndex().validateExtent()
	}
	return nil
}

func (m chunkCatalog) validateExtent() error {
	info, err := os.Lstat(m.table())
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() != m.Count*catalogRowBytes*int64(catalogOrders) {
		return errors.New("catalog extent does not match root")
	}
	return nil
}

func (m chunkCatalog) withParts(add []chunkPart, remove map[string]bool, stats ...*storeMetrics) (chunkCatalog, error) {
	if len(remove) != 0 || len(add) == 0 || m.Count < recentCatalogParts || len(add) > recentCatalogParts {
		return m.mergeIndex(add, remove, stats...)
	}
	base, recent := m.baseIndex(), m.recentIndex()
	if m.BaseCount == 0 {
		recent.Count = 0
	}
	if recent.Count+int64(len(add)) > recentCatalogParts {
		return m.mergeIndex(add, remove, stats...)
	}
	next, err := recent.mergeIndex(add, nil, stats...)
	if err != nil {
		return m, err
	}
	next.BaseGeneration = base.Generation
	next.BaseCount = base.Count
	next.Count += base.Count
	return next, nil
}

// Both streams seek independently, share the original read-ahead allowance,
// and stop as soon as the caller has found its answer.
func (m chunkCatalog) parts(order catalogOrder, seek func(chunkPart) bool) iter.Seq2[chunkPart, error] {
	if m.BaseCount == 0 {
		return m.indexRows(order, seek)
	}
	base, recent := m.baseIndex(), m.recentIndex()
	recent.page = m.page / 2
	base.page = m.page - recent.page
	return func(yield func(chunkPart, error) bool) {
		next, stop := iter.Pull2(recent.indexRows(order, seek))
		defer stop()
		other, e, ok := next()
		for p, err := range base.indexRows(order, seek) {
			if err != nil {
				yield(p, err)
				return
			}
			for ok && (e != nil || partCompare(other, p, order) < 0) {
				if !yield(other, e) || e != nil {
					return
				}
				other, e, ok = next()
			}
			if !yield(p, nil) {
				return
			}
		}
		for ok {
			if !yield(other, e) || e != nil {
				return
			}
			other, e, ok = next()
		}
	}
}
