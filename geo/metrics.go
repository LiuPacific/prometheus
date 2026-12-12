// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

type geometryMetrics struct {
	newObservations, duplicates prometheus.Counter
	queueBytes                  prometheus.Gauge
	wait, visibility            prometheus.Observer
}

type storeMetrics struct {
	walWriterSyncs                                                *prometheus.CounterVec
	hot                                                           prometheus.Gauge
	registry                                                      *prometheus.Registry
	point, scan                                                   geometryMetrics
	newMembers, duplicateMembers                                  prometheus.Counter
	work, highWater, summaryBytes, pending, windowsPending        prometheus.Gauge
	flushed, compacted                                            prometheus.Counter
	active, frozen, walBytes, recovery                            prometheus.Gauge
	checkpointSpill                                               prometheus.Gauge
	streamedRows, spilledPages                                    prometheus.Counter
	historySpill, historyScratch, oldestUnflushed, unflushedBytes prometheus.Gauge
	walSync, groupBytes, groupObservations, checkpoint            prometheus.Histogram
	rejected                                                      *prometheus.CounterVec
	queries                                                       *prometheus.HistogramVec
	queryObservations, queryMembers                               *prometheus.CounterVec
	storageStage                                                  *prometheus.HistogramVec
	memoryParts, memoryPartBytes, memoryPartRetiredBytes, workers prometheus.Gauge
	memoryMerges                                                  prometheus.Counter
	partPublications, partOutputs                                 *prometheus.CounterVec
}

func newStoreMetrics() *storeMetrics {
	reg := prometheus.NewRegistry()
	f := promauto.With(prometheus.WrapRegistererWithPrefix("prometheus_geo_", reg))
	seconds := prometheus.ExponentialBuckets(0.0000625, 2, 19)
	observations := f.NewCounterVec(prometheus.CounterOpts{Name: "write_observations_total", Help: "Published observations and confirmed identical observations, including individually committed items in partially acknowledged requests."}, []string{"geometry", "result"})
	members := f.NewCounterVec(prometheus.CounterOpts{Name: "write_scan_members_total", Help: "Members of new or confirmed identical MultiPoint observations. Empty scans contribute zero."}, []string{"result"})
	queue := f.NewGaugeVec(prometheus.GaugeOpts{Name: "write_queue_bytes", Help: "GeoStore admission bytes held by queued and in-flight observations."}, []string{"geometry"})
	wait := f.NewHistogramVec(prometheus.HistogramOpts{Name: "write_queue_wait_seconds", Help: "Time from admission to group selection, per dequeued observation.", Buckets: seconds}, []string{"geometry"})
	visibility := f.NewHistogramVec(prometheus.HistogramOpts{Name: "write_visibility_duration_seconds", Help: "Time from admission to publication or confirmation of an already visible observation.", Buckets: seconds}, []string{"geometry"})
	geometry := func(kind string) geometryMetrics {
		return geometryMetrics{
			newObservations: observations.WithLabelValues(kind, "new"),
			duplicates:      observations.WithLabelValues(kind, "duplicate"),
			queueBytes:      queue.WithLabelValues(kind),
			wait:            wait.WithLabelValues(kind),
			visibility:      visibility.WithLabelValues(kind),
		}
	}
	head := f.NewGaugeVec(prometheus.GaugeOpts{Name: "head_bytes", Help: "GeoStore accounted Head bytes by checkpoint state."}, []string{"state"})
	rejected := f.NewCounterVec(prometheus.CounterOpts{Name: "write_rejected_requests_total", Help: "Geo write requests rejected by the receiver or store, by reason."}, []string{"reason"})
	for _, reason := range []string{"method", "media_type", "bad_data", "decode_busy", "store_busy", "too_large", "conflict", "canceled", "storage"} {
		rejected.WithLabelValues(reason)
	}
	publications := f.NewCounterVec(prometheus.CounterOpts{Name: "part_publications_total", Help: "Successful disk part publication batches by operation."}, []string{"operation"})
	outputs := f.NewCounterVec(prometheus.CounterOpts{Name: "part_outputs_total", Help: "New disk parts installed by successful publication batches, by operation."}, []string{"operation"})
	for _, operation := range []string{"flush", "compact"} {
		publications.WithLabelValues(operation)
		outputs.WithLabelValues(operation)
	}
	return &storeMetrics{
		walWriterSyncs:         f.NewCounterVec(prometheus.CounterOpts{Name: "wal_writer_syncs_total", Help: "Successful Geo WAL data syncs by writer."}, []string{"writer"}),
		partPublications:       publications,
		partOutputs:            outputs,
		storageStage:           f.NewHistogramVec(prometheus.HistogramOpts{Name: "storage_stage_duration_seconds", Help: "Wall time spent in an individual storage stage, by operation and stage. Concurrent observations may overlap.", Buckets: seconds}, []string{"operation", "stage"}),
		memoryParts:            f.NewGauge(prometheus.GaugeOpts{Name: "memory_parts", Help: "Immutable memory parts available to queries or background maintenance."}),
		memoryPartBytes:        f.NewGauge(prometheus.GaugeOpts{Name: "memory_part_bytes", Help: "Accounted unique geometry-page and index bytes held by live memory parts or pinned readers."}),
		memoryPartRetiredBytes: f.NewGauge(prometheus.GaugeOpts{Name: "memory_part_retired_bytes", Help: "Conservative diagnostic bytes retained by readers after part retirement. Already included in memory_part_bytes; do not add."}),
		workers:                f.NewGauge(prometheus.GaugeOpts{Name: "storage_workers", Help: "Active background storage tasks."}),
		memoryMerges:           f.NewCounter(prometheus.CounterOpts{Name: "memory_part_merges_total", Help: "Completed immutable memory part merges."}),
		hot:                    head.WithLabelValues("cached"),
		registry:               reg,
		point:                  geometry("point"),
		scan:                   geometry("multipoint"),
		newMembers:             members.WithLabelValues("new"),
		duplicateMembers:       members.WithLabelValues("duplicate"),
		active:                 head.WithLabelValues("active"),
		frozen:                 head.WithLabelValues("frozen"),
		work:                   head.WithLabelValues("work"),
		highWater:              f.NewGauge(prometheus.GaugeOpts{Name: "head_high_water_bytes", Help: "Peak accounted Head bytes including background work reservations."}),
		summaryBytes:           f.NewGauge(prometheus.GaugeOpts{Name: "series_summary_bytes", Help: "Estimated persistent series summary and label bytes, outside the Head."}),
		pending:                f.NewGauge(prometheus.GaugeOpts{Name: "head_chunks_pending", Help: "Frozen per-series chunks waiting for or undergoing publication."}),
		checkpointSpill:        f.NewGauge(prometheus.GaugeOpts{Name: "checkpoint_spill_bytes", Help: "Current file-backed scratch bytes for oversized native scan page encoding."}),
		streamedRows:           f.NewCounter(prometheus.CounterOpts{Name: "checkpoint_streamed_row_bytes_total", Help: "Native row bytes emitted directly without a row-sized heap buffer."}),
		spilledPages:           f.NewCounter(prometheus.CounterOpts{Name: "checkpoint_spill_bytes_total", Help: "File-backed raw and worst-case compressed bytes reserved for oversized native scan pages."}),
		historySpill:           f.NewGauge(prometheus.GaugeOpts{Name: "history_scan_spill_bytes", Help: "File-backed decoded scan page bytes held by current cold comparisons."}),
		historyScratch:         f.NewGauge(prometheus.GaugeOpts{Name: "history_scratch_active_bytes", Help: "Part of the Head work reservation held by active historical duplicate checks."}),
		oldestUnflushed:        f.NewGauge(prometheus.GaugeOpts{Name: "oldest_unflushed_timestamp_seconds", Help: "Unix time of the oldest resident page awaiting durable publication, or zero when all pages are durable."}),
		unflushedBytes:         f.NewGauge(prometheus.GaugeOpts{Name: "unflushed_bytes", Help: "Accounted Head bytes for observations awaiting durable part publication."}),
		windowsPending:         f.NewGauge(prometheus.GaugeOpts{Name: "windows_pending", Help: "Published old windows awaiting compaction."}),
		flushed:                f.NewCounter(prometheus.CounterOpts{Name: "head_chunks_flushed_total", Help: "Per-series chunks durably published."}),
		compacted:              f.NewCounter(prometheus.CounterOpts{Name: "window_compactions_total", Help: "Completed old-window compaction publications."}),
		walBytes:               f.NewGauge(prometheus.GaugeOpts{Name: "wal_uncheckpointed_bytes", Help: "Durable WAL frame bytes not yet covered by a published checkpoint."}),
		recovery:               f.NewGauge(prometheus.GaugeOpts{Name: "recovery_duration_seconds", Help: "Seconds spent opening and recovering GeoStore, including checkpointing the recovered WAL prefix."}),
		walSync:                f.NewHistogram(prometheus.HistogramOpts{Name: "wal_sync_duration_seconds", Help: "Time spent in the WAL file sync operation, once per attempted group sync.", Buckets: seconds}),
		groupBytes:             f.NewHistogram(prometheus.HistogramOpts{Name: "wal_group_bytes", Help: "Actual WAL frame bytes per successfully synced group.", Buckets: prometheus.ExponentialBuckets(64, 2, 19)}),
		groupObservations:      f.NewHistogram(prometheus.HistogramOpts{Name: "wal_group_observations", Help: "New observations per successfully synced WAL group.", Buckets: prometheus.ExponentialBuckets(1, 2, 15)}),
		checkpoint:             f.NewHistogram(prometheus.HistogramOpts{Name: "checkpoint_duration_seconds", Help: "Time spent building, validating and publishing a checkpoint and reclaiming its WAL.", Buckets: seconds}),
		rejected:               rejected,
		queries:                f.NewHistogramVec(prometheus.HistogramOpts{Name: "query_duration_seconds", Help: "Time spent reading geometry from a request snapshot.", Buckets: seconds}, []string{"kind", "result"}),
		queryObservations:      f.NewCounterVec(prometheus.CounterOpts{Name: "query_observations_total", Help: "Observation candidates charged to Geo query budgets."}, []string{"kind"}),
		queryMembers:           f.NewCounterVec(prometheus.CounterOpts{Name: "query_members_total", Help: "Member visits charged to Geo query budgets."}, []string{"kind"}),
	}
}

func (m *storeMetrics) observeStorageStage(operation, stage string, start time.Time) {
	m.observeStorageStageDuration(operation, stage, time.Since(start))
}

func (m *storeMetrics) observeStorageStageDuration(operation, stage string, elapsed time.Duration) {
	if m != nil {
		m.storageStage.WithLabelValues(operation, stage).Observe(elapsed.Seconds())
	}
}

func (m *storeMetrics) observePartPublication(operation string, outputs int) {
	if m != nil {
		m.partPublications.WithLabelValues(operation).Inc()
		m.partOutputs.WithLabelValues(operation).Add(float64(outputs))
	}
}

// The receiver validated this payload. Locating a MultiPoint skips its wire
// bytes in constant time, so queue admission never walks the member array.
func (m *storeMetrics) inputGeometry(body []byte) (*geometryMetrics, []byte) {
	g := &m.point
	var points []byte
	_ = visitMessages(body, 4, func(scan []byte) error {
		g, points = &m.scan, scan
		return nil
	})
	return g, points
}

// Count length-delimited member messages without materializing coordinates or attributes.
func countInputMembers(points []byte) float64 {
	var n int
	_ = visitMessages(points, 1, func([]byte) error {
		n++
		return nil
	})
	return float64(n)
}

func (m *storeMetrics) observeQuery(kind string, start time.Time, before, after QueryLimits, err error) {
	result := "success"
	if err != nil {
		result = "error"
	}
	m.queries.WithLabelValues(kind, result).Observe(time.Since(start).Seconds())
	m.queryObservations.WithLabelValues(kind).Add(float64(before.MaxObservations - after.MaxObservations))
	m.queryMembers.WithLabelValues(kind).Add(float64(before.MaxMembers - after.MaxMembers))
}
