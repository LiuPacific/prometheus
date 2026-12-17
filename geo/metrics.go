// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"go.uber.org/atomic"
)

type geometryMetrics struct {
	newObservations, duplicates prometheus.Counter
	queueBytes                  prometheus.Gauge
	wait, visibility            prometheus.Observer
}

type storeMetrics struct {
	spatialReads [len(geometryNames)]spatialReads
	stageMetrics
	compactPublishing atomic.Bool
	flushMetrics
	pageSeals                                                                   *prometheus.CounterVec
	pageFrames, pageFill, pageWait, syncPages, syncL0                           prometheus.Histogram
	slotFill, freeWait, writerWait, dispatchDuration                            prometheus.Histogram
	syncBuffers, syncEncoded, syncObservations                                  prometheus.Histogram
	writerFrames, writerBytes, writerRows, writerSeconds                        *prometheus.CounterVec
	decodedColumns, decodedColumnBytes, decodedColumnValues, skippedColumns     prometheus.Counter
	slotCapacity, slotPeak                                                      *prometheus.GaugeVec
	slotRows                                                                    *prometheus.CounterVec
	slotFrames, slotBytes, slotOverflow, slotRefills, syncTriggers, walFailures *prometheus.CounterVec
	syncFrames, walWrite, walWait, walPredecessor, walPublish                   prometheus.Histogram
	walWriterSyncs                                                              *prometheus.CounterVec
	registry                                                                    *prometheus.Registry
	shapes                                                                      [multiLineBody + 1]geometryMetrics
	point, scan                                                                 geometryMetrics
	newMembers, duplicateMembers                                                prometheus.Counter
	work, summaryBytes, pending, windowsPending                                 prometheus.Gauge
	flushed, compacted                                                          prometheus.Counter
	active, frozen, walBytes, recovery                                          prometheus.Gauge
	checkpointSpill                                                             prometheus.Gauge
	streamedRows, spilledPages                                                  prometheus.Counter
	historySpill, historyScratch, oldestUnflushed, unflushedBytes               prometheus.Gauge
	walSync, groupBytes, groupObservations, checkpoint                          prometheus.Histogram
	rejected                                                                    *prometheus.CounterVec
	querySuccess, queryError                                                    prometheus.Observer
	queryObservations, queryMembers                                             prometheus.Counter
	queryL0, queryL1, queryDisk                                                 prometheus.Observer
	querySkipped                                                                prometheus.Counter
	seriesPageBytes, seriesPageRows, seriesBuilding                             prometheus.Gauge
	seriesHits, seriesLocators                                                  prometheus.Counter
	seriesBuilds                                                                *prometheus.CounterVec
	storageStage                                                                *prometheus.HistogramVec
	memoryParts, memoryPartBytes, workers                                       prometheus.Gauge
	memoryMerges                                                                prometheus.Counter
	partPublications, partOutputs                                               *prometheus.CounterVec
}

func newStoreMetrics() *storeMetrics {
	reg := prometheus.NewRegistry()
	f := promauto.With(prometheus.WrapRegistererWithPrefix("prometheus_geo_", reg))
	seconds := prometheus.ExponentialBuckets(0.0000625, 2, 19)
	observations := f.NewCounterVec(prometheus.CounterOpts{Name: "write_observations_total", Help: "Published observations and confirmed identical observations, including individually committed items in partially acknowledged requests."}, []string{"geometry", "result"})
	members := f.NewCounterVec(prometheus.CounterOpts{Name: "write_scan_members_total", Help: "Members of new or confirmed identical MultiPoint observations. Empty scans contribute zero."}, []string{"result"})
	queue := f.NewGaugeVec(prometheus.GaugeOpts{Name: "write_queue_bytes", Help: "Logical Geo input bytes waiting for dispatch."}, []string{"geometry"})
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
	head := f.NewGaugeVec(prometheus.GaugeOpts{Name: "head_bytes", Help: "Active or frozen memory held by each Head stage."}, []string{"state"})
	rejected := f.NewCounterVec(prometheus.CounterOpts{Name: "write_rejected_requests_total", Help: "Geo write requests rejected by the receiver or store, by reason."}, []string{"reason"})
	for _, reason := range []string{"method", "media_type", "bad_data", "decode_busy", "store_busy", "series_limit", "too_large", "conflict", "canceled", "storage"} {
		rejected.WithLabelValues(reason)
	}
	publications := f.NewCounterVec(prometheus.CounterOpts{Name: "part_publications_total", Help: "Successful disk part publication batches by operation."}, []string{"operation"})
	outputs := f.NewCounterVec(prometheus.CounterOpts{Name: "part_outputs_total", Help: "New disk parts installed by successful publication batches, by operation."}, []string{"operation"})
	for _, operation := range []string{"flush", "compact"} {
		publications.WithLabelValues(operation)
		outputs.WithLabelValues(operation)
	}
	slotLabels := []string{"writer", "slot"}
	// Resolve the fixed labels once. A query can then update the counters
	// without repeatedly looking up or locking their metric vectors.
	duration := f.NewHistogramVec(prometheus.HistogramOpts{Name: "query_duration_seconds", Help: "Time spent reading geometry from a request snapshot.", Buckets: seconds}, []string{"kind", "result"})
	queryObservations := f.NewCounterVec(prometheus.CounterOpts{Name: "query_observations_total", Help: "Observation candidates charged to Geo query budgets."}, []string{"kind"})
	queryMembers := f.NewCounterVec(prometheus.CounterOpts{Name: "query_members_total", Help: "Member visits charged to Geo query budgets."}, []string{"kind"})
	parts := f.NewHistogramVec(prometheus.HistogramOpts{Name: "query_part_probes", Help: "Index or payload part probes per Geo selection, including repeated visits. An exact disk read under the same index lease counts once.", Buckets: append([]float64{0}, prometheus.ExponentialBuckets(1, 2, 15)...)}, []string{"level"})
	return &storeMetrics{
		querySuccess:      duration.WithLabelValues("latest", "success"),
		queryError:        duration.WithLabelValues("latest", "error"),
		queryObservations: queryObservations.WithLabelValues("latest"),
		queryMembers:      queryMembers.WithLabelValues("latest"),
		queryL0:           parts.WithLabelValues("l0"),
		queryL1:           parts.WithLabelValues("l1"),
		queryDisk:         parts.WithLabelValues("disk"),
		stageMetrics:      newStageMetrics(f, seconds),
		flushMetrics:      newFlushMetrics(f, seconds),
		pageWait:          f.NewHistogram(prometheus.HistogramOpts{Name: "wal_page_wait_seconds", Help: "Active waits for additional WAL frames on an open page.", Buckets: seconds}),
		syncPages:         f.NewHistogram(prometheus.HistogramOpts{Name: "wal_sync_pages", Help: "Sealed pages per successful sync in WAL page mode, counting reuse of a physical block separately.", Buckets: []float64{1, 2, 3, 4, 6, 8, 12, 16, 24, 32, 48, 64, 128}}),
		syncL0:            f.NewHistogram(prometheus.HistogramOpts{Name: "wal_sync_l0_groups", Help: "Groups with a reserved L0 per successful WAL sync, before ordered publication. Excludes direct and legacy groups.", Buckets: []float64{0, 1, 2, 3, 4, 6, 8, 12, 16, 24, 32, 48, 64, 128}}),
		pageFrames:        f.NewHistogram(prometheus.HistogramOpts{Name: "wal_page_frames", Help: "Encoded frames per sealed WAL page, including streamed observations.", Buckets: []float64{1, 2, 4, 8, 12, 16, 24, 32, 48, 64, 128, 256, 512, 1024}}),
		pageFill:          f.NewHistogram(prometheus.HistogramOpts{Name: "wal_page_fill_ratio", Help: "Fraction of a sealed non-streaming WAL page occupied by encoded frames.", Buckets: []float64{.1, .25, .5, .75, .9, 1}}),
		pageSeals:         f.NewCounterVec(prometheus.CounterOpts{Name: "wal_page_seals_total", Help: "Geo WAL pages sealed by trigger before writing."}, []string{"reason"}),
		slotFill:          f.NewHistogram(prometheus.HistogramOpts{Name: "wal_slot_fill_ratio", Help: "Encoded bytes per fixed buffer capacity for each successfully synced non-streaming WAL slot.", Buckets: []float64{0.01, 0.05, 0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99, 0.999, 1}}),
		freeWait:          f.NewHistogram(prometheus.HistogramOpts{Name: "wal_free_slot_wait_seconds", Help: "Time blocked on the oldest slot when all WAL buffers are occupied.", Buckets: seconds}),
		writerWait:        f.NewHistogram(prometheus.HistogramOpts{Name: "wal_writer_wait_seconds", Help: "Time a prepared WAL slot waits for the file writer.", Buckets: seconds}),
		dispatchDuration:  f.NewHistogram(prometheus.HistogramOpts{Name: "wal_dispatch_duration_seconds", Help: "Time from sealing a WAL slot to dispatch, including encoding and admission.", Buckets: seconds}),
		syncBuffers:       f.NewHistogram(prometheus.HistogramOpts{Name: "wal_sync_buffers", Help: "Distinct physical encoding buffers used per successful Geo WAL sync.", Buckets: []float64{1, 2, 3, 4}}),
		syncEncoded:       f.NewHistogram(prometheus.HistogramOpts{Name: "wal_sync_encoded_bytes", Help: "Encoded bytes per successful Geo WAL sync.", Buckets: prometheus.ExponentialBuckets(64, 2, 19)}),
		syncObservations:  f.NewHistogram(prometheus.HistogramOpts{Name: "wal_sync_observations", Help: "New observations per successful Geo WAL sync.", Buckets: prometheus.ExponentialBuckets(1, 2, 16)}),
		writerFrames:      f.NewCounterVec(prometheus.CounterOpts{Name: "wal_writer_sync_frames_total", Help: "Frames synced successfully per WAL writer."}, []string{"writer"}),
		writerRows:        f.NewCounterVec(prometheus.CounterOpts{Name: "wal_writer_sync_observations_total", Help: "Observations synced successfully per WAL writer."}, []string{"writer"}),
		writerBytes:       f.NewCounterVec(prometheus.CounterOpts{Name: "wal_writer_sync_bytes_total", Help: "Encoded bytes synced successfully per WAL writer."}, []string{"writer"}),
		writerSeconds:     f.NewCounterVec(prometheus.CounterOpts{Name: "wal_writer_sync_seconds_total", Help: "Time spent in file sync per WAL writer."}, []string{"writer"}),
		slotCapacity:      f.NewGaugeVec(prometheus.GaugeOpts{Name: "wal_slot_capacity_bytes", Help: "Allocated bytes in each fixed Geo WAL encoder buffer."}, slotLabels),
		slotPeak:          f.NewGaugeVec(prometheus.GaugeOpts{Name: "wal_slot_peak_used_bytes", Help: "Peak occupied bytes in each Geo WAL encoder buffer."}, slotLabels),
		slotFrames:        f.NewCounterVec(prometheus.CounterOpts{Name: "wal_slot_frames_total", Help: "Column frames successfully synced by each Geo WAL slot."}, slotLabels),
		slotRows:          f.NewCounterVec(prometheus.CounterOpts{Name: "wal_slot_observations_total", Help: "Observations successfully synced by each Geo WAL slot."}, slotLabels),
		slotBytes:         f.NewCounterVec(prometheus.CounterOpts{Name: "wal_slot_encoded_bytes_total", Help: "Encoded bytes successfully synced by each Geo WAL slot."}, slotLabels),
		slotOverflow:      f.NewCounterVec(prometheus.CounterOpts{Name: "wal_slot_overflow_total", Help: "Frames larger than the fixed Geo WAL slot capacity and encoded incrementally."}, slotLabels),
		slotRefills:       f.NewCounterVec(prometheus.CounterOpts{Name: "wal_slot_refills_total", Help: "Geo WAL buffer refills before a slot completes, including multi-frame writes."}, slotLabels),
		walFailures:       f.NewCounterVec(prometheus.CounterOpts{Name: "wal_writer_failures_total", Help: "Geo WAL appends or syncs failing by writer."}, []string{"writer"}),
		syncTriggers:      f.NewCounterVec(prometheus.CounterOpts{Name: "wal_sync_trigger_total", Help: "Successfully synced Geo WAL slots by reason for closing the slot."}, []string{"reason"}),
		syncFrames:        f.NewHistogram(prometheus.HistogramOpts{Name: "wal_sync_frames", Help: "Column frames per successful Geo WAL sync, including block reuse.", Buckets: []float64{1, 2, 3, 4, 6, 8, 12, 16, 24, 32, 48, 64, 128}}),
		walWrite:          f.NewHistogram(prometheus.HistogramOpts{Name: "wal_write_duration_seconds", Help: "Writing Geo WAL frames, including streamed input and excluding sync.", Buckets: seconds}),
		walWait:           f.NewHistogram(prometheus.HistogramOpts{Name: "wal_batch_wait_seconds", Help: "Active waiting for additional observations in a Geo WAL slot.", Buckets: seconds}),
		walPredecessor:    f.NewHistogram(prometheus.HistogramOpts{Name: "wal_predecessor_wait_seconds", Help: "Wait for ordered retirement after sync, excluding Active capacity and publication.", Buckets: seconds}),
		walPublish:        f.NewHistogram(prometheus.HistogramOpts{Name: "wal_publish_duration_seconds", Help: "Time publishing admitted Geo WAL observations to readers.", Buckets: seconds}),
		walWriterSyncs:    f.NewCounterVec(prometheus.CounterOpts{Name: "wal_writer_syncs_total", Help: "Successful Geo WAL data syncs by writer."}, []string{"writer"}),
		partPublications:  publications,
		partOutputs:       outputs,
		storageStage:      f.NewHistogramVec(prometheus.HistogramOpts{Name: "storage_stage_duration_seconds", Help: "Wall time spent in an individual storage stage, by operation and stage. Concurrent observations may overlap.", Buckets: seconds}, []string{"operation", "stage"}),
		memoryParts:       f.NewGauge(prometheus.GaugeOpts{Name: "memory_parts", Help: "Immutable memory parts available to queries or background maintenance."}),
		memoryPartBytes:   f.NewGauge(prometheus.GaugeOpts{Name: "memory_part_bytes", Help: "Bytes owned by installed memory parts."}),
		workers:           f.NewGauge(prometheus.GaugeOpts{Name: "storage_workers", Help: "Active background storage tasks."}),
		memoryMerges:      f.NewCounter(prometheus.CounterOpts{Name: "memory_part_merges_total", Help: "Completed immutable memory part merges."}),
		registry:          reg,
		shapes: [multiLineBody + 1]geometryMetrics{
			polygonBody: geometry("polygon"), multiPolygonBody: geometry("multipolygon"), lineBody: geometry("linestring"), multiLineBody: geometry("multilinestring"),
		},
		point:               geometry("point"),
		scan:                geometry("multipoint"),
		newMembers:          members.WithLabelValues("new"),
		duplicateMembers:    members.WithLabelValues("duplicate"),
		active:              head.WithLabelValues("active"),
		frozen:              head.WithLabelValues("frozen"),
		work:                f.NewGauge(prometheus.GaugeOpts{Name: "background_committed_bytes", Help: "Committed Geo background workspace."}),
		summaryBytes:        f.NewGauge(prometheus.GaugeOpts{Name: "series_summary_bytes", Help: "Estimated persistent series summary and label bytes, outside the Head."}),
		pending:             f.NewGauge(prometheus.GaugeOpts{Name: "locator_pages_pending", Help: "Locator pages waiting for or undergoing publication."}),
		checkpointSpill:     f.NewGauge(prometheus.GaugeOpts{Name: "checkpoint_spill_bytes", Help: "Current file-backed scratch bytes for oversized native scan page encoding."}),
		streamedRows:        f.NewCounter(prometheus.CounterOpts{Name: "checkpoint_streamed_row_bytes_total", Help: "Native row bytes emitted directly without a row-sized heap buffer."}),
		spilledPages:        f.NewCounter(prometheus.CounterOpts{Name: "checkpoint_spill_bytes_total", Help: "File-backed raw and worst-case compressed bytes reserved for oversized native scan pages."}),
		historySpill:        f.NewGauge(prometheus.GaugeOpts{Name: "history_scan_spill_bytes", Help: "File-backed decoded scan page bytes held by current cold comparisons."}),
		historyScratch:      f.NewGauge(prometheus.GaugeOpts{Name: "history_scratch_active_bytes", Help: "Part of the background workspace held by active historical duplicate checks."}),
		oldestUnflushed:     f.NewGauge(prometheus.GaugeOpts{Name: "oldest_unflushed_timestamp_seconds", Help: "Unix time of the oldest resident page awaiting durable publication, or zero when all pages are durable."}),
		unflushedBytes:      f.NewGauge(prometheus.GaugeOpts{Name: "unflushed_bytes", Help: "Accounted Head bytes for observations awaiting durable part publication."}),
		windowsPending:      f.NewGauge(prometheus.GaugeOpts{Name: "windows_pending", Help: "Published old windows awaiting compaction."}),
		flushed:             f.NewCounter(prometheus.CounterOpts{Name: "locator_pages_flushed_total", Help: "Locator pages durably published."}),
		compacted:           f.NewCounter(prometheus.CounterOpts{Name: "window_compactions_total", Help: "Completed old-window compaction publications."}),
		walBytes:            f.NewGauge(prometheus.GaugeOpts{Name: "wal_retained_bytes", Help: "Complete WAL frame bytes written in segments not yet retired, including frames awaiting synchronization."}),
		recovery:            f.NewGauge(prometheus.GaugeOpts{Name: "recovery_duration_seconds", Help: "Seconds spent opening and recovering GeoStore, including checkpointing the recovered WAL prefix."}),
		walSync:             f.NewHistogram(prometheus.HistogramOpts{Name: "wal_sync_duration_seconds", Help: "Time spent in the WAL file sync operation, once per attempted group sync.", Buckets: seconds}),
		groupBytes:          f.NewHistogram(prometheus.HistogramOpts{Name: "wal_group_bytes", Help: "Actual WAL frame bytes per successfully synced group.", Buckets: prometheus.ExponentialBuckets(64, 2, 19)}),
		groupObservations:   f.NewHistogram(prometheus.HistogramOpts{Name: "wal_group_observations", Help: "New observations per successfully synced WAL group.", Buckets: prometheus.ExponentialBuckets(1, 2, 15)}),
		checkpoint:          f.NewHistogram(prometheus.HistogramOpts{Name: "checkpoint_duration_seconds", Help: "Time spent building, validating and publishing a checkpoint and reclaiming its WAL.", Buckets: seconds}),
		rejected:            rejected,
		decodedColumns:      f.NewCounter(prometheus.CounterOpts{Name: "query_decoded_columns_total", Help: "Disk column payloads decoded by Geo observations."}),
		decodedColumnBytes:  f.NewCounter(prometheus.CounterOpts{Name: "query_decoded_column_bytes_total", Help: "Uncompressed bytes of selected Geo disk column payloads, including neighboring values."}),
		decodedColumnValues: f.NewCounter(prometheus.CounterOpts{Name: "query_decoded_column_values_total", Help: "Stored scalar and text values visited by Geo column reads."}),
		skippedColumns:      f.NewCounter(prometheus.CounterOpts{Name: "query_skipped_columns_total", Help: "Geo disk column payloads skipped by projection."}),
		seriesPageBytes:     f.NewGauge(prometheus.GaugeOpts{Name: "query_series_page_bytes", Help: "Bytes owned by published time-ordered query pages, including the index."}),
		seriesPageRows:      f.NewGauge(prometheus.GaugeOpts{Name: "query_series_page_rows", Help: "Archived observations indexed by time-ordered query pages."}),
		seriesBuilding:      f.NewGauge(prometheus.GaugeOpts{Name: "query_series_page_building", Help: "Whether an on-demand query page build is in progress."}),
		seriesHits:          f.NewCounter(prometheus.CounterOpts{Name: "query_series_page_hits_total", Help: "Observations served from numeric series pages."}),
		seriesLocators:      f.NewCounter(prometheus.CounterOpts{Name: "query_series_locator_hits_total", Help: "Timestamp lookups served from series pages, including locators requiring a separate body read."}),
		seriesBuilds:        f.NewCounterVec(prometheus.CounterOpts{Name: "query_series_page_builds_total", Help: "Completed on-demand query page builds by outcome."}, []string{"result"}),
		querySkipped:        f.NewCounter(prometheus.CounterOpts{Name: "query_part_skips_total", Help: "Memory indexes skipped by time or LSN bounds during Geo selections."}),
	}
}

func (m *storeMetrics) observeStorageStage(operation, stage string, start time.Time) {
	m.observeStorageStageDuration(operation, stage, time.Since(start))
}

func (m *storeMetrics) observeStorageStageDuration(operation, stage string, elapsed time.Duration) {
	if m != nil {
		if operation == "publish" && stage == "fsync" && m.compactPublishing.Load() {
			operation = "compact_publish"
		}
		m.storageStage.WithLabelValues(operation, stage).Observe(elapsed.Seconds())
	}
}

func (m *storeMetrics) observePartPublication(operation string, outputs int) {
	if m != nil {
		m.partPublications.WithLabelValues(operation).Inc()
		m.partOutputs.WithLabelValues(operation).Add(float64(outputs))
	}
}

func (m *storeMetrics) observeQuery(start time.Time, before, after QueryLimits, err error) {
	result := m.querySuccess
	if err != nil {
		result = m.queryError
	}
	result.Observe(time.Since(start).Seconds())
	m.queryObservations.Add(float64(before.MaxObservations - after.MaxObservations))
	m.queryMembers.Add(float64(before.MaxMembers - after.MaxMembers))
}

type partProbes struct{ l0, l1, disk, skipped int }

func (p *partProbes) visit(part *memoryPartState) {
	if part.l0 {
		p.l0++
	} else {
		p.l1++
	}
}

func (m *storeMetrics) observeParts(before, after partProbes) {
	m.queryL0.Observe(float64(after.l0 - before.l0))
	m.queryL1.Observe(float64(after.l1 - before.l1))
	m.queryDisk.Observe(float64(after.disk - before.disk))
	if after.skipped > before.skipped {
		m.querySkipped.Add(float64(after.skipped - before.skipped))
	}
}
