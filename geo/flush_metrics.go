// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

type flushMetrics struct {
	workLimit, concurrency, groupLimit, reserved, builders, stagedRows, stagedBytes, unpublished, queuedBatches prometheus.Gauge
	persisted, flushFallbacks, flushDispatched, flushDispatchedRows                                             *prometheus.CounterVec
	released, buildSeconds, overlapSeconds                                                                      prometheus.Counter
	headWait, flushBatchSize, flushGroupSize, releaseLead                                                       prometheus.Histogram
	buildMu                                                                                                     sync.Mutex
	activeBuilds                                                                                                int
	lastTransition                                                                                              time.Time
}

func newFlushMetrics(f promauto.Factory, seconds []float64) flushMetrics {
	gauge := func(name, help string) prometheus.Gauge {
		return f.NewGauge(prometheus.GaugeOpts{Name: "flush_" + name, Help: help})
	}
	hist := func(name, help string, buckets []float64) prometheus.Histogram {
		return f.NewHistogram(prometheus.HistogramOpts{Name: "flush_" + name, Help: help, Buckets: buckets})
	}
	return flushMetrics{
		workLimit:           gauge("work_bytes", "Effective workspace per disk builder."),
		concurrency:         gauge("concurrency", "Maximum concurrent flush builds."),
		groupLimit:          gauge("publish_batches", "Maximum ready batches per manifest."),
		reserved:            gauge("reserved_bytes", "Minimum workspace protected for progress, including history and publication."),
		builders:            gauge("builders", "Currently running regular disk builders."),
		stagedRows:          gauge("staged_observations", "Readable staged observations awaiting durable publication."),
		stagedBytes:         gauge("staged_bytes", "Bytes transferred to staged read sources awaiting publication."),
		queuedBatches:       gauge("pending_batches", "Reserved batches from dispatch until durable publication."),
		unpublished:         gauge("unpublished_observations", "New observations awaiting durable publication."),
		persisted:           f.NewCounterVec(prometheus.CounterOpts{Name: "flush_persisted_observations_total", Help: "First publications by path."}, []string{"path"}),
		flushDispatched:     f.NewCounterVec(prometheus.CounterOpts{Name: "flush_dispatches_total", Help: "Regular disk batches admitted for building, by primary trigger."}, []string{"reason"}),
		flushDispatchedRows: f.NewCounterVec(prometheus.CounterOpts{Name: "flush_dispatched_observations_total", Help: "Observations in regular disk batches at admission, before durable publication."}, []string{"reason"}),
		flushFallbacks:      f.NewCounterVec(prometheus.CounterOpts{Name: "flush_fallbacks_total", Help: "Flushes without early handoff, by reason."}, []string{"reason"}),
		released:            f.NewCounter(prometheus.CounterOpts{Name: "flush_released_bytes_total", Help: "Accounted part bytes released at readable handoff before manifest publication."}),
		buildSeconds:        f.NewCounter(prometheus.CounterOpts{Name: "flush_build_seconds_total", Help: "Sum of wall time spent building regular disk batches across workers."}),
		overlapSeconds:      f.NewCounter(prometheus.CounterOpts{Name: "flush_overlap_seconds_total", Help: "Wall time when two regular disk builders were running concurrently."}),
		headWait:            hist("head_wait_seconds", "Coordinator wait for actual admission space.", seconds),
		releaseLead:         hist("handoff_seconds", "Time from readable handoff to durable publication.", seconds),
		flushBatchSize:      hist("batch_observations", "Observations per regular flush batch.", []float64{512, 4096, 8192, 16384, 28672, 32768, 65536, 100000, 114688, 131072, 218750, 250000}),
		flushGroupSize:      hist("group_batches", "Regular batches published in one manifest.", []float64{1, 2, 3, 4}),
	}
}

// Measure the union and intersection of worker intervals independently of
// coordinator scheduling and scrape resolution. No data I/O holds this lock.
func (m *storeMetrics) changeBuilders(delta int) {
	if m == nil {
		return
	}
	m.buildMu.Lock()
	defer m.buildMu.Unlock()
	now := time.Now()
	if m.activeBuilds > 0 {
		elapsed := now.Sub(m.lastTransition).Seconds()
		m.buildSeconds.Add(elapsed * float64(m.activeBuilds))
		if m.activeBuilds > 1 {
			m.overlapSeconds.Add(elapsed)
		}
	}
	m.lastTransition = now
	m.activeBuilds += delta
}

func (m *storeMetrics) setFlushSettings(cfg flushLimits) {
	m.workLimit.Set(float64(cfg.WorkBytes))
	m.concurrency.Set(float64(cfg.Concurrency))
	m.groupLimit.Set(float64(cfg.PublishBatches))
	m.reserved.Set(float64(cfg.MinimumBytes))
	for _, reason := range []string{"close", "drain", "age", "pressure", "count", "capacity", "prediction", "reclaim", "install", "sealed"} {
		m.flushDispatched.WithLabelValues(reason)
		m.flushDispatchedRows.WithLabelValues(reason)
	}
	for _, p := range []string{"direct", "regular", "fallback"} {
		m.persisted.WithLabelValues(p)
	}
}

func (m *storeMetrics) observePersisted(path string, n int) {
	if m != nil {
		m.persisted.WithLabelValues(path).Add(float64(n))
		m.unpublished.Sub(float64(n))
	}
}
