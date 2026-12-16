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
	heads []*postingLinks
	links []*postingLinks
	count int
	mask  uint32
	bytes int
}

// Each bucket holds its first posting inline. Only collisions need
// another page lookup. Zero is the end of a chain. The caller must
// still compare the complete labels on every potential hit.
type (
	postingLinks [1024]posting
	posting      struct {
		summary   *seriesSummary
		next, tag uint32
	}
)

func (p *equalityPostings) head(b uint32) *posting {
	return &p.heads[b/1024][b%1024]
}

func (p *equalityPostings) link(id uint32) *posting {
	if id == 0 {
		return nil
	}
	i := id - 1
	return &p.links[i/1024][i%1024]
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
		p.bytes, p.count, p.mask = 0, 0, 0
	}
}

func (p *equalityPostings) hash(value string) uint64 {
	h := xxhash.Sum64String(value)
	return uint64(uint32(h)&p.mask)<<32 | h>>32
}

// The visitor has already populated the immutable parsed label sets. Only
// build from a complete dictionary, never the prefix of an older snapshot.
func (p *equalityPostings) fill(ctx context.Context, s *Store, label string) {
	n := len(s.summaries)
	if s.budget == nil || n < 64 || len(label) > 256 || n > s.opts.MetadataBytes/32 || uint64(n) > 1<<31 || !p.mu.TryLock() {
		return
	}
	defer p.mu.Unlock()
	if p.count == n && p.label == label {
		return
	}
	p.drop(s.budget)
	slots := 1 << bits.Len(uint(n-1))
	h, l := (slots-1)/1024+1, (n-1)/1024+1
	const page = int(unsafe.Sizeof(postingLinks{}))
	limit := s.opts.MetadataBytes / 16
	cost := h*page + (h+l)*int(unsafe.Sizeof(uintptr(0))) + len(label) + 128
	if cost > limit || !s.budget.takeNew(metadataStage, cost) {
		return
	}
	p.bytes, p.mask = cost, uint32(slots-1)
	p.heads = make([]*postingLinks, h)
	for i := range p.heads {
		p.heads[i] = new(postingLinks)
	}
	p.links = make([]*postingLinks, l)
	var overflow uint32
	for _, ss := range s.summaries {
		ls := ss.parsedLabels.Load()
		if ls == nil || ctx.Err() != nil {
			p.drop(s.budget)
			return
		}
		hash := p.hash(ls.Get(label))
		head := p.head(uint32(hash >> 32))
		if head.summary != nil {
			if overflow%1024 == 0 {
				if p.bytes+page > limit || !s.budget.takeNew(metadataStage, page) {
					p.drop(s.budget)
					return
				}
				p.bytes += page
				p.links[overflow/1024] = new(postingLinks)
			}
			overflow++
			*p.link(overflow) = *head
			head.next = overflow
		}
		head.summary, head.tag = ss, uint32(hash)
		p.count++
	}
	p.label = strings.Clone(label)
}

// Only positive finite matchers select a subset of buckets. A missing
// label maps to the same bucket as the empty value. Prefer equality over a
// set, so adding a regexp to a selective query does not increase its cost.
func postingKey(matchers []*labels.Matcher, key *[1]string) (string, []string) {
	for _, m := range matchers {
		if m.Type == labels.MatchEqual && m.Value != "" && m.Name != labels.MetricName {
			key[0] = m.Value
			return m.Name, key[:]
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

func (v View) visitPostingKeys(ctx context.Context, label string, values []string, visit func(string, *seriesSummary) error) error {
	if len(values) == 0 {
		return v.visitSeriesSummaries(ctx, visit)
	}
	s := v.s
	s.indexMu.RLock()
	defer s.indexMu.RUnlock()
	p := &s.postings
	p.mu.RLock()
	if p.label == label && len(p.heads) > 0 && p.count == len(s.summaries) {
		defer p.mu.RUnlock()
		// Group by bucket and retain a second 32 bits for a negative
		// test before following a pointer to a possibly cold summary.
		var small [8]uint64
		keys := small[:0]
		if len(values) > len(small) {
			keys = make([]uint64, 0, len(values))
		}
		for _, v := range values {
			keys = append(keys, p.hash(v))
		}
		if len(keys) > 1 {
			slices.Sort(keys)
			keys = slices.Compact(keys)
		}
		for len(keys) > 0 {
			b := uint32(keys[0] >> 32)
			end := 1
			for end < len(keys) && uint32(keys[end]>>32) == b {
				end++
			}
			for link := p.head(b); link != nil && link.summary != nil; link = p.link(link.next) {
				if err := ctx.Err(); err != nil {
					return err
				}
				if link.tag != uint32(keys[0]) {
					if end == 1 {
						continue
					}
					if _, ok := slices.BinarySearch(keys[1:end], uint64(b)<<32|uint64(link.tag)); !ok {
						continue
					}
				}
				ss := link.summary
				if ss.id <= v.lsn {
					if err := visit(ss.name, ss); err != nil {
						return err
					}
				}
			}
			keys = keys[end:]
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
