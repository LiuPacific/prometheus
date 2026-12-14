// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"math/bits"
	"slices"
	"strings"
	"sync"
	"unsafe"

	"github.com/cespare/xxhash/v2"

	"github.com/prometheus/prometheus/model/labels"
)

// The first selective equality or literal-set query can populate one bounded, evictable
// postings table. No postings work is done by the ingest coordinator. The
// dictionary only grows: a count mismatch requires a full scan and rebuild.
// Hashes are hints; the normal matcher always rechecks the complete labels.
type equalityPostings struct {
	mu    sync.RWMutex
	label string
	heads []*posting
	links []posting
	bytes int
}
type posting struct {
	summary *seriesSummary
	next    *posting
}

// Called under indexMu.RLock, before claiming a new series definition.
func (p *equalityPostings) clear(b *ledger) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.drop(b)
}

func (p *equalityPostings) drop(b *ledger) {
	if p.bytes != 0 {
		p.label, p.heads, p.links = "", nil, nil
		b.take(metadataStage, -p.bytes)
		p.bytes = 0
	}
}

func (p *equalityPostings) bucket(value string) int {
	return int(xxhash.Sum64String(value)) & (len(p.heads) - 1)
}

// The visitor has already populated the immutable parsed label sets. Only
// build from a complete dictionary, never the prefix of an older snapshot.
func (p *equalityPostings) fill(ctx context.Context, s *Store, label string) {
	n := len(s.summaries)
	if s.budget == nil || n < 64 || len(label) > 256 || n > s.opts.MetadataBytes/32 || !p.mu.TryLock() {
		return
	}
	defer p.mu.Unlock()
	if len(p.links) == n && p.label == label {
		return
	}
	p.drop(s.budget)
	slots := 1 << bits.Len(uint(n-1))
	cost := n*int(unsafe.Sizeof(posting{})) + slots*int(unsafe.Sizeof((*posting)(nil))) + len(label) + 128
	if cost > s.opts.MetadataBytes/16 || !s.budget.takeNew(metadataStage, cost) {
		return
	}
	p.bytes = cost
	p.heads = make([]*posting, slots)
	p.links = make([]posting, n)
	i := 0
	for _, ss := range s.summaries {
		ls := ss.parsedLabels.Load()
		if ls == nil || ctx.Err() != nil {
			p.drop(s.budget)
			return
		}
		b := p.bucket(ls.Get(label))
		p.links[i] = posting{summary: ss, next: p.heads[b]}
		p.heads[b] = &p.links[i]
		i++
	}
	p.label = strings.Clone(label)
}

// Only positive finite matchers select a subset of buckets. A missing
// label maps to the same bucket as the empty value. Prefer equality over a
// set, so adding a regexp to a selective query does not increase its cost.
func postingKey(matchers []*labels.Matcher) (string, []string) {
	for _, m := range matchers {
		if m.Type == labels.MatchEqual && m.Value != "" && m.Name != labels.MetricName {
			return m.Name, []string{m.Value}
		}
	}
	for _, m := range matchers {
		if m.Type == labels.MatchRegexp && m.Name != labels.MetricName {
			if set := m.SetMatches(); len(set) > 0 {
				return m.Name, set
			}
		}
	}
	return "", nil
}

func (v View) visitMatchingSeries(ctx context.Context, matchers []*labels.Matcher, visit func(string, *seriesSummary) error) error {
	label, values := postingKey(matchers)
	if len(values) == 0 {
		return v.visitSeriesSummaries(ctx, visit)
	}
	s := v.s
	s.indexMu.RLock()
	defer s.indexMu.RUnlock()
	p := &s.postings
	p.mu.RLock()
	if p.label == label && len(p.heads) > 0 && len(p.links) == len(s.summaries) {
		defer p.mu.RUnlock()
		// Distinct literals can hash to the same chain. Visit each chain
		// once, then let the caller recheck all matchers for each series.
		buckets := make([]int, len(values))
		for i, v := range values {
			buckets[i] = p.bucket(v)
		}
		if len(buckets) > 1 {
			slices.Sort(buckets)
			buckets = slices.Compact(buckets)
		}
		for _, b := range buckets {
			for link := p.heads[b]; link != nil; link = link.next {
				if err := ctx.Err(); err != nil {
					return err
				}
				ss := link.summary
				if ss.id <= v.lsn {
					if err := visit(ss.name, ss); err != nil {
						return err
					}
				}
			}
		}
		return ctx.Err()
	}
	p.mu.RUnlock()
	if err := v.scanSummaries(ctx, visit); err != nil {
		return err
	}
	if v.lsn == s.last {
		p.fill(ctx, s, label)
	}
	return ctx.Err()
}
