// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"sync"
	"unsafe"

	"github.com/cespare/xxhash/v2"
	"github.com/prometheus/common/model"
	"go.uber.org/atomic"

	v2 "github.com/prometheus/prometheus/geo/writepb/v2"
	"github.com/prometheus/prometheus/model/labels"
)

type parsedSeriesLabels = atomic.Pointer[labels.Labels]

// A column signature includes the complete name, positions, offsets and text.
// The hash only selects a shard. A hit requires exact equality of all fields.
// Keys are immutable. Incoming timestamps and observation data are never cached.
type labelCache struct {
	store  *Store
	shards [16]labelShard
	limit  int
	budget *ledger
}

type labelShard struct {
	mu      sync.RWMutex
	entries map[string][]seriesKey
	headers map[string]*batchHeader
	bytes   int
}

// A header is the immutable labels and reference vector of one validated
// batch. Never put a timestamp, a schema pointer, or a body in this cache.
// Identical wire bytes can bypass decoding these vectors the second time.
type batchHeader struct {
	metric   string
	geometry v2.Geometry
	keys     []seriesKey
	refs     []uint32
}

func (c *labelCache) header(data []byte) (*labelShard, *batchHeader) {
	s := &c.shards[xxhash.Sum64(data)%uint64(len(c.shards))]
	s.mu.RLock()
	header := s.headers[string(data)]
	s.mu.RUnlock()
	return s, header
}

func (c *labelCache) remember(s *labelShard, data []byte, b *v2.Batch, keys []seriesKey) {
	size := 256 + len(data) + len(b.Metric) + len(b.Series)*4 + cap(keys)*int(unsafe.Sizeof(seriesKey{}))
	limit := c.limit / len(c.shards)
	if size > limit || !c.bind(keys) {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.headers[string(data)] != nil {
		return
	}
	if s.bytes+size > limit {
		s.drop(c.budget)
	}
	if !c.budget.takeNew(metadataStage, size) {
		return
	}
	if s.headers == nil {
		s.headers = make(map[string]*batchHeader)
	}
	h := &batchHeader{metric: b.Metric, geometry: b.Geometry, keys: keys, refs: make([]uint32, len(b.Series))}
	copy(h.refs, b.Series)
	s.headers[string(data)] = h
	s.bytes += size
}

type seriesKey struct {
	name  string
	known *seriesSummary
}

// A published identity lives for the lifetime of the dictionary. Cache
// only an exact label signature and references to these permanent keys.
// No copy of a decoded string outlives D and no uncommitted definition
// can escape into the cache. Release indexMu before taking the shard lock.
func (c *labelCache) bind(keys []seriesKey) bool {
	s := c.store
	s.indexMu.RLock()
	defer s.indexMu.RUnlock()
	all := true
	for j, k := range keys {
		ss := s.summaries[k.name]
		if ss == nil {
			all = false
			continue
		}
		keys[j] = seriesKey{name: ss.name, known: ss}
	}
	return all
}

func appendJSONText(dst, text []byte) []byte {
	for _, ch := range text {
		if ch < 32 || ch >= 128 || ch == '"' || ch == '\\' || ch == '<' || ch == '>' || ch == '&' {
			// Use the same escaping as the canonical JSON label map, including
			// U+2028 and U+2029. Invalid UTF-8 was rejected during validation.
			b, _ := json.Marshal(string(text))
			return append(dst, b...)
		}
	}
	dst = append(dst, '"')
	dst = append(dst, text...)
	return append(dst, '"')
}

func appendLabelField(dst []byte, name string, text []byte) []byte {
	if len(dst) > 1 {
		dst = append(dst, ',')
	}
	dst = appendJSONText(dst, columnStringBytes(name))
	dst = append(dst, ':')
	return appendJSONText(dst, text)
}

func appendLabelVector(buf []byte, data []uint32) []byte {
	buf = binary.AppendUvarint(buf, uint64(len(data)))
	for _, v := range data {
		buf = little.AppendUint32(buf, v)
	}
	return buf
}

func labelSignature(b *v2.Batch, dst []byte) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(b.Metric)))
	dst = append(dst, b.Metric...)
	dst = little.AppendUint32(dst, b.SeriesCount)
	for _, c := range b.Labels {
		dst = binary.AppendUvarint(dst, uint64(len(c.Name)))
		dst = append(dst, c.Name...)
		dst = appendLabelVector(dst, c.Positions)
		dst = appendLabelVector(dst, c.ByteOffsets)
		dst = binary.AppendUvarint(dst, uint64(len(c.Text)))
		dst = append(dst, c.Text...)
	}
	return dst
}

// Columns have already been sorted and normalized. Scatter only present values
// into the per-series ranges, inserting the metric at its canonical sort position.
func v2SeriesKeys(b *v2.Batch, opts *ReceiverOptions, reserve nativeReservation) ([]seriesKey, error) {
	n := int(b.SeriesCount)
	offsets := make([]int, n+1)
	for _, ref := range b.Series {
		if ref >= b.SeriesCount {
			return nil, errors.New("invalid Geo series reference index")
		}
		offsets[ref] = 1
	}
	if slices.Contains(offsets[:n], 0) {
		return nil, errors.New("unused Geo series definition")
	}
	clear(offsets)
	signatureSize := 16 + len(b.Metric)
	for _, c := range b.Labels {
		signatureSize += 40 + len(c.Name) + len(c.Text) + 4*(len(c.Positions)+len(c.ByteOffsets))
	}
	var signature []byte
	var shard *labelShard
	cache := opts.labelCache
	if cache != nil && signatureSize <= cache.limit/len(cache.shards) {
		if err := reserve.take(signatureSize); err != nil {
			return nil, err
		}
		defer func() { _ = reserve.take(-signatureSize) }()
		var local [2048]byte
		signature = local[:0]
		if signatureSize > cap(signature) {
			signature = make([]byte, 0, signatureSize)
		}
		signature = labelSignature(b, signature)
		shard = &cache.shards[xxhash.Sum64(signature)%uint64(len(cache.shards))]
		shard.mu.RLock()
		hit := shard.entries[string(signature)]
		shard.mu.RUnlock()
		if hit != nil {
			return hit, nil
		}
	}
	type ref struct{ column, rank uint32 }
	values, expanded := 0, uint64(n)*uint64(len(b.Metric)+len(model.MetricNameLabel)+8)
	for _, c := range b.Labels {
		values += int(c.Count)
		expanded += uint64(len(c.Text)) + uint64(c.Count)*uint64(len(c.Name)+6)
		for k := range int(c.Count) {
			offsets[v2Position(c, k)+1]++
		}
	}
	if expanded > math.MaxInt/16 {
		return nil, ErrTooLarge
	}
	scratch := 8*values + int(expanded)*12 + 256
	if err := reserve.take(scratch); err != nil {
		return nil, err
	}
	defer func() { _ = reserve.take(-scratch) }()
	for i := 1; i <= n; i++ {
		offsets[i] += offsets[i-1]
	}
	refs := make([]ref, values)
	for j, c := range b.Labels {
		for k := range int(c.Count) {
			at := v2Position(c, k)
			refs[offsets[at]] = ref{uint32(j), uint32(k)}
			offsets[at]++
		}
	}
	keys := make([]seriesKey, n)
	buf := make([]byte, 0, 128)
	first, cost := 0, len(signature)+n*int(unsafe.Sizeof(seriesKey{}))+128
	for i, end := range offsets[:n] {
		buf = append(buf[:0], '{')
		metric := false
		for _, loc := range refs[first:end] {
			c, k := b.Labels[loc.column], loc.rank
			if !metric && c.Name > model.MetricNameLabel {
				buf = appendLabelField(buf, model.MetricNameLabel, columnStringBytes(b.Metric))
				metric = true
			}
			buf = appendLabelField(buf, c.Name, c.Text[c.ByteOffsets[k]:c.ByteOffsets[k+1]])
		}
		if !metric {
			buf = appendLabelField(buf, model.MetricNameLabel, columnStringBytes(b.Metric))
		}
		buf = append(buf, '}')
		if err := reserve.take(len(buf)); err != nil {
			return nil, err
		}
		keys[i].name = string(buf)
		first = end
	}
	if shard != nil && cost <= cache.limit/len(cache.shards) && cache.bind(keys) {
		shard.mu.Lock()
		defer shard.mu.Unlock()
		if hit := shard.entries[string(signature)]; hit != nil {
			return hit, nil
		}
		if shard.bytes+cost > cache.limit/len(cache.shards) {
			shard.drop(cache.budget)
		}
		if shard.entries == nil {
			shard.entries = make(map[string][]seriesKey)
		}
		if !cache.budget.takeNew(metadataStage, cost) {
			return keys, nil
		}
		shard.entries[string(signature)] = keys
		shard.bytes += cost
	}
	return keys, nil
}

func (s *labelShard) drop(b *ledger) {
	s.entries = nil
	s.headers = nil
	if s.bytes != 0 {
		b.take(metadataStage, -s.bytes)
		s.bytes = 0
	}
}

func (c *labelCache) clear() {
	for i := range c.shards {
		sh := &c.shards[i]
		sh.mu.Lock()
		sh.drop(c.budget)
		sh.mu.Unlock()
	}
}
