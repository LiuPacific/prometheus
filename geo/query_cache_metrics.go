// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/atomic"
)

const (
	cacheHeader = iota
	cacheValue
)

const (
	blockRequest = iota
	blockHit
	blockMiss
	blockFill
	blockEvict
	blockTrim
	blockSnappy
	blockDelta
	blockCold
	blockTooLarge
	blockQueryLimit
	blockBusy
	blockConflict
	blockPinned
	blockPressure
	blockTarget
	blockUnmapped
	blockDisabled
	blockCancelled
	blockEvents
)

var blockEventNames = [blockEvents]string{
	"request", "hit", "miss", "fill", "evict_capacity", "evict_pressure", "snappy", "delta",
	"bypass_cold", "bypass_size", "bypass_query_limit", "bypass_busy", "bypass_conflict",
	"bypass_pinned", "bypass_pressure", "bypass_target", "bypass_mapping", "bypass_disabled", "bypass_cancelled",
}

// Separate actual decompressions from logical reads. The disabled control
// records the same physical work and the same set of eligible column reads.
type queryBlockStats struct {
	blocks, bytes                      [blockEvents]atomic.Uint64
	resident, borrowed, building, peak atomic.Int64
}

func (s *queryBlockStats) add(event, bytes int) {
	s.blocks[event].Add(1)
	s.bytes[event].Add(uint64(bytes))
}

func (s *queryBlockStats) admitted(n int) {
	s.add(blockFill, n)
	count := s.resident.Add(1)
	for peak := s.peak.Load(); count > peak && !s.peak.CompareAndSwap(peak, count); peak = s.peak.Load() {
	}
}

type columnCacheCollector struct {
	recent                          *recentPages
	blocks, bytes, current, sources *prometheus.Desc
}

func newColumnCacheCollector(b *ledger) *columnCacheCollector {
	return &columnCacheCollector{
		recent:  &b.recent,
		blocks:  prometheus.NewDesc("prometheus_geo_query_column_blocks_total", "Archive Point header and encoded value block events, including actual Snappy decodes and delta expansions.", []string{"kind", "event"}, nil),
		bytes:   prometheus.NewDesc("prometheus_geo_query_column_bytes_total", "Uncompressed bytes per archive Point event, or intermediate Snappy output bytes for Snappy decodes.", []string{"kind", "event"}, nil),
		current: prometheus.NewDesc("prometheus_geo_query_column_blocks", "Retained blocks, active reader references, fills in progress and peak retained blocks.", []string{"kind", "state"}, nil),
		sources: prometheus.NewDesc("prometheus_geo_query_record_reads_total", "Records served per query source before applying any column cache.", []string{"source"}, nil),
	}
}

func (m *columnCacheCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- m.blocks
	ch <- m.bytes
	ch <- m.current
	ch <- m.sources
}

func (m *columnCacheCollector) Collect(ch chan<- prometheus.Metric) {
	for i, name := range [...]string{"header", "value"} {
		s := &m.recent.stats[i]
		for j, event := range blockEventNames {
			ch <- prometheus.MustNewConstMetric(m.blocks, prometheus.CounterValue, float64(s.blocks[j].Load()), name, event)
			ch <- prometheus.MustNewConstMetric(m.bytes, prometheus.CounterValue, float64(s.bytes[j].Load()), name, event)
		}
		for j, size := range [...]int64{s.resident.Load(), s.borrowed.Load(), s.building.Load(), s.peak.Load()} {
			ch <- prometheus.MustNewConstMetric(m.current, prometheus.GaugeValue, float64(size), name, [...]string{"resident", "borrowed", "building", "peak"}[j])
		}
	}
	for i, name := range [...]string{"head", "part", "archive_exact", "archive_lsn"} {
		ch <- prometheus.MustNewConstMetric(m.sources, prometheus.CounterValue, float64(m.recent.reads[i].Load()), name)
	}
}
