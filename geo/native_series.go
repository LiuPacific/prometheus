// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"unicode/utf8"

	"github.com/cespare/xxhash/v2"
	"github.com/prometheus/common/model"
	"go.uber.org/atomic"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/prometheus/prometheus/model/labels"
)

type parsedSeriesLabels = atomic.Pointer[labels.Labels]

type nativeSeries struct {
	key, metric string
}

type seriesCacheShard struct {
	mu      sync.RWMutex
	entries map[string]nativeSeries
	bytes   int
}

// Exact encoded label fields are the key. On a miss (including label order
// changes) canonical JSON still establishes identity. Cache generations
// follow config replacement and total retained bytes are bounded.
type seriesWireCache [16]seriesCacheShard

func (c *seriesWireCache) resolve(raw []byte, shardBudget int, charge nativeReservation) (nativeSeries, error) {
	var shard *seriesCacheShard
	if c != nil {
		shard = &c[xxhash.Sum64(raw)%uint64(len(c))]
		shard.mu.RLock()
		hit, ok := shard.entries[string(raw)]
		shard.mu.RUnlock()
		if ok {
			return hit, nil
		}
	}
	var out nativeSeries
	// Both the decoder's strings and map, and JSON's escaped temporary and
	// result, are live on the miss path. Return this local scratch reservation
	// before expanding the observations.
	scratch := 0
	defer func() { _ = charge.take(-scratch) }()
	reserve := func(n int) error {
		if err := charge.take(n); err != nil {
			return err
		}
		scratch += n
		return nil
	}
	if err := reserve(len(raw)*14 + 128); err != nil {
		return out, err
	}
	ls := map[string]string{}
	err := visitMessages(raw, 1, func(entry []byte) error {
		if err := reserve(160); err != nil {
			return err
		}
		var key, val string
		for len(entry) > 0 {
			f, err := nextField(&entry)
			if err != nil {
				return err
			}
			if f.typ != protowire.BytesType || (f.num != 1 && f.num != 2) {
				continue
			}
			if !utf8.Valid(f.data) {
				return errors.New("invalid UTF-8 in Geo labels")
			}
			if f.num == 1 {
				key = string(f.data)
			} else {
				val = string(f.data)
			}
		}
		if !model.UTF8Validation.IsValidLabelName(key) {
			return errors.New("invalid Geo label name")
		}
		ls[key] = val
		return nil
	})
	if err != nil {
		return out, err
	}
	key, err := json.Marshal(ls)
	if err != nil {
		return out, err
	}
	out = nativeSeries{string(key), ls[model.MetricNameLabel]}
	if shard != nil {
		size := len(raw) + len(key) + len(out.metric) + 112
		if size <= shardBudget {
			shard.mu.Lock()
			if shard.entries == nil || shard.bytes+size > shardBudget {
				shard.entries = make(map[string]nativeSeries)
				shard.bytes = 0
			}
			if _, exists := shard.entries[string(raw)]; !exists {
				shard.entries[string(raw)] = out
				shard.bytes += size
			}
			shard.mu.Unlock()
		}
	}
	return out, nil
}

// Producers usually emit all labels together. The common path borrows that
// wire prefix without a copy. Interleaved fields are legal protobuf too.
func seriesLabelFields(raw []byte, charge nativeReservation) ([]byte, int, error) {
	var first, end, size int
	for pos := 0; pos < len(raw); {
		tail := raw[pos:]
		f, err := nextField(&tail)
		if err != nil {
			return nil, 0, err
		}
		next := len(raw) - len(tail)
		if f.num == 1 && f.typ == protowire.BytesType {
			if end == 0 {
				first = pos
			}
			end = next
			size += next - pos
		}
		pos = next
	}
	if size == end-first {
		return raw[first:end], 0, nil
	}
	if err := charge.take(size); err != nil {
		return nil, 0, err
	}
	out := make([]byte, 0, size)
	for len(raw) > 0 {
		start := raw
		f, _ := nextField(&raw) // This exact byte sequence was checked above.
		if f.num == 1 && f.typ == protowire.BytesType {
			out = append(out, start[:len(start)-len(raw)]...)
		}
	}
	return out, size, nil
}

func decodeNativeRecords(data []byte, opts *ReceiverOptions, charge nativeReservation) ([]Record, error) {
	// Count framed observations without decoding their contents. Reserve both
	// the output and the per-request duplicate index before allocating them.
	count := 0
	err := visitMessages(data, 6, func(series []byte) error {
		return visitMessages(series, 2, func(body []byte) error {
			count++
			if count > opts.MaxObservations || len(body) > opts.MaxObservationBytes {
				return ErrTooLarge
			}
			return charge.take(144)
		})
	})
	if err != nil {
		return nil, err
	}
	records := make([]Record, 0, count)
	type key struct {
		series string
		t      int64
	}
	seen := make(map[key]int, count)
	err = visitMessages(data, 6, func(raw []byte) error {
		encoded, scratch, err := seriesLabelFields(raw, charge)
		if err != nil {
			return err
		}
		s, err := opts.wireCache.resolve(encoded, min(512<<10, opts.DecodeBudgetBytes/128), charge)
		_ = charge.take(-scratch)
		if err != nil {
			return err
		}
		schema, ok := opts.Metrics[s.metric]
		if !ok {
			return fmt.Errorf("undeclared Geo metric %q", s.metric)
		}
		layout := opts.layouts[s.metric]
		start := len(records)
		err = visitMessages(raw, 2, func(body []byte) error {
			if err := charge.take(len(s.key)); err != nil {
				return err
			}
			ts, o, err := parseNativeBudget(body, opts.MaxMembers, layout, charge)
			if err != nil {
				return err
			}
			if err = o.validate(schema); err != nil {
				return fmt.Errorf("metric %q: %w", s.metric, err)
			}
			crs := schema.DefaultCRS
			for _, a := range o.attrs {
				if a.name == "crs" {
					crs = a.text
					break
				}
			}
			r := Record{Series: s.key, Time: ts, CRS: crs, native: o}
			k := key{s.key, ts}
			if i, ok := seen[k]; ok && !recordsEqual(records[i], r) {
				return fmt.Errorf("%w: series %s, time %d", ErrConflict, s.key, ts)
			}
			seen[k] = len(records)
			records = append(records, r)
			return nil
		})
		if err != nil {
			return err
		}
		if start == len(records) {
			return errors.New("geo series has no observations")
		}
		return nil
	})
	if err == nil && len(records) == 0 {
		err = errors.New("empty Geo write request")
	}
	return records, err
}
