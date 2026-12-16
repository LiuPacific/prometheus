// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"container/list"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

type decodeBacklog struct {
	mu    sync.Mutex
	rows  list.List
	bytes int
}

type stageMetrics struct {
	walPackedFrames, walPackedBytes         prometheus.Counter
	walBusyPeak, walGrowBusy, walGrowFrom   prometheus.Gauge
	catalogReused                           prometheus.Counter
	walRowStorage                           *prometheus.CounterVec
	catalogWrites, catalogBytes             *prometheus.CounterVec
	mappingHits, mappingMisses              prometheus.Counter
	mappedBytes                             prometheus.Gauge
	decodeBlocked                           *prometheus.CounterVec
	decoderGrants                           prometheus.Counter
	decoding                                *decodeBacklog
	walOldest, syncedPending, directDurable prometheus.Gauge
	syncedFailed                            prometheus.Counter
	walReturn                               prometheus.Histogram
	walSegment                              *prometheus.HistogramVec
	activeRows, frozenRows                  prometheus.Gauge
	freezeRows, freezeBytes, freezeAge      *prometheus.HistogramVec
	partBuilds                              *prometheus.CounterVec
	partSlotPeak                            prometheus.Gauge
	partSize, partRows                      prometheus.Histogram
	mergeInputs, mergePages                 prometheus.Histogram
	queue, backlog, age                     *prometheus.GaugeVec
	reservation, actual, wait               *prometheus.HistogramVec
	lastObservation                         time.Time
	inflightYields, walEncodingInput        prometheus.Counter
}

func newStageMetrics(f promauto.Factory, seconds []float64) stageMetrics {
	rows := prometheus.ExponentialBuckets(1, 2, 20)
	sizes := prometheus.ExponentialBuckets(256, 2, 20)
	hist := func(name, help, label string, buckets []float64) *prometheus.HistogramVec {
		return f.NewHistogramVec(prometheus.HistogramOpts{Name: name, Help: help, Buckets: buckets}, []string{label})
	}
	states := f.NewGaugeVec(prometheus.GaugeOpts{Name: "head_observations", Help: "Visible observations in each independently admitted write stage."}, []string{"state"})
	pool := f.NewGaugeVec(prometheus.GaugeOpts{Name: "wal_pool_blocks", Help: "Physical encoding blocks per writer. Peak busy is the highest occupancy on any lane. Growth samples refer to the lane that triggered the last expansion."}, []string{"kind"})
	m := stageMetrics{
		partSlotPeak:     f.NewGauge(prometheus.GaugeOpts{Name: "memory_part_slots_peak", Help: "Maximum combined count of visible memory parts and reserved output slots, including pending merges."}),
		walBusyPeak:      pool.WithLabelValues("peak_busy"),
		walGrowBusy:      pool.WithLabelValues("busy_at_growth"),
		walGrowFrom:      pool.WithLabelValues("before_growth"),
		walPackedFrames:  f.NewCounter(prometheus.CounterOpts{Name: "wal_packed_frames_total", Help: "Successfully synced WAL frames sharing a block with a preceding frame."}),
		walPackedBytes:   f.NewCounter(prometheus.CounterOpts{Name: "wal_packed_bytes_total", Help: "Encoded bytes of successfully synced frames sharing a block with a preceding frame."}),
		syncedPending:    f.NewGauge(prometheus.GaugeOpts{Name: "wal_synced_pending_observations", Help: "Successfully synchronized WAL observations awaiting ordered visibility, including direct flushes."}),
		syncedFailed:     f.NewCounter(prometheus.CounterOpts{Name: "wal_synced_failed_observations_total", Help: "Successfully synchronized WAL observations retired without visibility after a storage failure."}),
		directDurable:    f.NewGauge(prometheus.GaugeOpts{Name: "flush_direct_pending_observations", Help: "Direct observations with a durable manifest, still outside the visible LSN. Included in WAL synced pending when applicable."}),
		catalogReused:    f.NewCounter(prometheus.CounterOpts{Name: "catalog_reused_bytes_total", Help: "Bytes of unchanged base index tables referenced again across Geo catalog installations."}),
		walRowStorage:    f.NewCounterVec(prometheus.CounterOpts{Name: "wal_descriptors_total", Help: "Row descriptors transferred by ownership or copied to fit the in-flight reservation."}, []string{"action"}),
		catalogWrites:    f.NewCounterVec(prometheus.CounterOpts{Name: "catalog_publications_total", Help: "Durable Geo catalog installations by index layout."}, []string{"layout"}),
		catalogBytes:     f.NewCounterVec(prometheus.CounterOpts{Name: "catalog_written_bytes_total", Help: "Bytes of newly synchronized catalog indexes including all three sort orders."}, []string{"layout"}),
		mappingHits:      f.NewCounter(prometheus.CounterOpts{Name: "query_file_mapping_hits_total", Help: "Read-only index and segment mappings reused by a lookup."}),
		mappingMisses:    f.NewCounter(prometheus.CounterOpts{Name: "query_file_mapping_misses_total", Help: "Eligible immutable file lookups requiring a new mapping."}),
		mappedBytes:      f.NewGauge(prometheus.GaugeOpts{Name: "query_cached_mapping_bytes", Help: "Virtual bytes of retained immutable file mappings, independent of resident memory."}),
		walEncodingInput: f.NewCounter(prometheus.CounterOpts{Name: "wal_encoding_input_bytes_total", Help: "Raw column frame bytes, before optional fixed-width encoding, for successfully synchronized WAL slots."}),
		decodeBlocked:    f.NewCounterVec(prometheus.CounterOpts{Name: "decode_rejections_total", Help: "HTTP decode capacity rejections by the resource or expansion step that failed."}, []string{"cause"}),
		decoderGrants:    f.NewCounter(prometheus.CounterOpts{Name: "decode_handoffs_total", Help: "Queued decoders given a slot and its byte and receipt reservations before being woken."}),
		decoding:         &decodeBacklog{},
		walOldest:        f.NewGauge(prometheus.GaugeOpts{Name: "wal_oldest_uncovered_seconds", Help: "Age since dispatch or publication of the oldest WAL observation awaiting durable Part coverage."}),
		walReturn:        f.NewHistogram(prometheus.HistogramOpts{Name: "wal_buffer_return_to_publish_seconds", Help: "Delay from completing the WAL write to publication. Page mode retains the block through ordered publication.", Buckets: seconds}),
		walSegment:       hist("wal_segment_duration_seconds", "Duration of each WAL segment transition.", "operation", seconds),
		inflightYields:   f.NewCounter(prometheus.CounterOpts{Name: "wal_inflight_yields_total", Help: "Independent groups dispatched while a larger head-of-line item awaits in-flight space."}),
		activeRows:       states.WithLabelValues("active"), frozenRows: states.WithLabelValues("frozen"),
		freezeRows:  hist("freeze_observations", "Observations per sealed shared buffer, by primary trigger.", "reason", rows),
		freezeBytes: hist("freeze_bytes", "Bytes per sealed buffer, including referenced column payload.", "reason", sizes),
		freezeAge:   hist("freeze_age_seconds", "Age at sealing, measured since the oldest publication in that buffer.", "reason", seconds),
		partBuilds:  f.NewCounterVec(prometheus.CounterOpts{Name: "memory_part_builds_total", Help: "Initial memory part builds dispatched, by the first boundary ending input selection."}, []string{"limit"}),
		partSize:    f.NewHistogram(prometheus.HistogramOpts{Name: "memory_part_size_bytes", Help: "Standalone memory part size at installation.", Buckets: sizes}),
		partRows:    f.NewHistogram(prometheus.HistogramOpts{Name: "memory_part_observations", Help: "Observations per memory part at installation.", Buckets: rows}),
		mergeInputs: f.NewHistogram(prometheus.HistogramOpts{Name: "memory_merge_inputs", Help: "Input parts per completed memory merge.", Buckets: rows}),
		mergePages:  f.NewHistogram(prometheus.HistogramOpts{Name: "memory_merge_pages", Help: "Distinct immutable payload pages reused per completed memory merge.", Buckets: rows}),
		queue:       f.NewGaugeVec(prometheus.GaugeOpts{Name: "stage_queue_length", Help: "Pending units per stage. Active counts rows still charged to A. Frozen counts sealed pages awaiting build or flush, including pages still charged to A."}, []string{"stage"}),
		backlog:     f.NewGaugeVec(prometheus.GaugeOpts{Name: "stage_queue_bytes", Help: "Queued payload or physical bytes per stage."}, []string{"stage"}),
		age:         f.NewGaugeVec(prometheus.GaugeOpts{Name: "stage_oldest_age_seconds", Help: "Age of oldest waiting unit per stage."}, []string{"stage"}),
		reservation: hist("wal_reserved_bytes", "Memory promised at WAL dispatch per group.", "kind", sizes),
		actual:      hist("wal_allocated_bytes", "Memory retained for the prepared group or over-reservation.", "kind", sizes),
		wait:        hist("stage_wait_seconds", "Wait for a required stage resource.", "stage", seconds),
	}
	// Keep a genuine zero distinct from a missing scrape.
	for _, key := range []string{"decode", "write_queue", "wal_inflight", "wal_groups", "wal_buffer", "wal_encoder", "wal_writer", "wal_sync", "wal_rotate", "publication", "active", "frozen", "memory_parts", "part_slots", "background", "global"} {
		m.wait.WithLabelValues(key)
	}
	for _, limit := range []string{"input", "target", "part_size", "workspace"} {
		m.partBuilds.WithLabelValues(limit)
	}
	for _, reason := range []string{"capacity", "age", "window", "pressure", "drain", "close"} {
		m.freezeRows.WithLabelValues(reason)
		m.freezeAge.WithLabelValues(reason)
		m.freezeBytes.WithLabelValues(reason)
	}
	return m
}

func (m *storeMetrics) observeStall(stage string, since *time.Time, blocked bool) {
	if blocked && since.IsZero() {
		*since = time.Now()
	}
	if !blocked && !since.IsZero() {
		m.observeWait(stage, *since)
		*since = time.Time{}
	}
}

func (m *storeMetrics) observeWait(stage string, started time.Time) {
	if m != nil && !started.IsZero() {
		m.wait.WithLabelValues(stage).Observe(time.Since(started).Seconds())
	}
}

func (m *storeMetrics) observeFreeze(reason string, bytes, rows int, age time.Duration) {
	m.freezeRows.WithLabelValues(reason).Observe(float64(rows))
	m.freezeBytes.WithLabelValues(reason).Observe(float64(bytes))
	m.freezeAge.WithLabelValues(reason).Observe(age.Seconds())
}

func (m *storeMetrics) observeDispatch(planned, retained, shared int) {
	m.reservation.WithLabelValues("total").Observe(float64(planned + shared))
	m.actual.WithLabelValues("total").Observe(float64(retained + shared))
	m.reservation.WithLabelValues("private").Observe(float64(planned))
	m.actual.WithLabelValues("private").Observe(float64(retained))
	m.actual.WithLabelValues("unused").Observe(float64(planned - retained))
}

func (m *storeMetrics) observeLedger(b *ledger) {
	m.registry.MustRegister(newColumnCacheCollector(b))
	m.registry.MustRegister(&ledgerCollector{
		ledger:       b,
		pointPages:   prometheus.NewDesc("prometheus_geo_dense_point_pages_total", "Dense numeric Point pages obtained by the receiver.", []string{"source"}, nil),
		indexes:      prometheus.NewDesc("prometheus_geo_l0_index_blocks_total", "Exact-length row and reverse-index blocks acquired by L0 builders.", []string{"source"}, nil),
		scans:        prometheus.NewDesc("prometheus_geo_scan_blocks_total", "Dense numeric member blocks obtained by the receiver.", []string{"source"}, nil),
		changes:      prometheus.NewDesc("prometheus_geo_quota_changes_bytes_total", "Target bytes granted, returned or rolled back.", []string{"stage", "action"}, nil),
		attempts:     prometheus.NewDesc("prometheus_geo_quota_checks_total", "Admission decisions and limiting resource.", []string{"stage", "kind"}, nil),
		wait:         prometheus.NewDesc("prometheus_geo_quota_wait_seconds_total", "Union of intervals waiting for a stage target.", []string{"stage"}, nil),
		guardEvents:  prometheus.NewDesc("prometheus_geo_memory_guard_uses_total", "Intervals during which Geo used protected admission or installation capacity.", nil, nil),
		guardSeconds: prometheus.NewDesc("prometheus_geo_memory_guard_seconds_total", "Time spent using protected capacity, including an open interval.", nil, nil),
		receipts:     prometheus.NewDesc("prometheus_geo_write_receipts", "Requests holding an acknowledgement slot during decoding or writing.", nil, nil),
		stalls:       prometheus.NewDesc("prometheus_geo_memory_waiters", "Active decoder and queue admissions waiting for global space.", nil, nil),
		released:     prometheus.NewDesc("prometheus_geo_memory_released_bytes_total", "Net decreases of owned bytes at completed ledger transactions, excluding transfers and returned reservations.", nil, nil),
		stage:        prometheus.NewDesc("prometheus_geo_stage_memory_bytes", "Per-stage physical ownership, admission union, promises and peaks.", []string{"stage", "kind"}, nil),
		blocks:       prometheus.NewDesc("prometheus_geo_stage_blocks", "Number of fixed-size blocks assigned to a stage, excluding its immutable byte remainder.", []string{"stage", "kind"}, nil),
		total:        prometheus.NewDesc("prometheus_geo_memory_bytes", "GeoStore byte limit, physical memory, promises and protected capacity.", []string{"kind"}, nil),
	})
}

type ledgerCollector struct {
	blocks, scans, pointPages, indexes          *prometheus.Desc
	changes, attempts, wait                     *prometheus.Desc
	ledger                                      *ledger
	guardEvents, guardSeconds, receipts, stalls *prometheus.Desc
	stage, total, released                      *prometheus.Desc
}

func (c *ledgerCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.pointPages
	ch <- c.indexes
	ch <- c.scans
	ch <- c.changes
	ch <- c.attempts
	ch <- c.wait
	ch <- c.stage
	ch <- c.blocks
	ch <- c.total
	ch <- c.released
	ch <- c.guardEvents
	ch <- c.guardSeconds
	ch <- c.receipts
	ch <- c.stalls
}

func (c *ledgerCollector) Collect(ch chan<- prometheus.Metric) {
	b := c.ledger
	b.mu.Lock()
	accounts := b.accounts
	floor, goals, samples := b.floor, b.goals, b.samples
	var gap, moving, unit, base, count [stageCount]int
	for s := stage(1); s < stageCount; s++ {
		gap[s] = b.gap(s)
		_, moving[s] = b.exposure(s)
		unit[s], base[s], count[s] = b.blockSize(s), b.blockBase(s), b.blockCount(s)
	}
	if b.walBlockSize > 0 {
		unit[bufferStage] = b.walBlockSize
		count[bufferStage] = goals[bufferStage] / b.walBlockSize
	}
	overlap, progress, install, build := b.overlap, b.progressUsed, b.installUsed, b.buildLimit
	now := time.Now()
	idle, blocks, released := b.wires.bytes+b.wires.columnBytes, b.blocks.bytes, b.released
	requested, reused := b.scanRequested, b.scanReused
	pointRequested, pointReused := b.pointRequested, b.pointReused
	indexRequested, indexReused, indexIdle := b.indexes.requests, b.indexes.reuse, b.indexes.bytes
	limit, peak, charged, promised := b.limit, b.peak, b.charge(), b.total-b.overlap
	elastic, guards := b.free(), b.progress+b.install
	guardElapsed, guardEvents, guardPeak := b.guardElapsed, b.guardEvents, b.guardPeak
	if !b.guardStart.IsZero() {
		guardElapsed += time.Since(b.guardStart)
	}
	receipts, waiters, retention := b.receipts, b.pressureWaiters, b.retentionRoom()
	b.mu.Unlock()
	ch <- prometheus.MustNewConstMetric(c.pointPages, prometheus.CounterValue, float64(pointRequested-pointReused), "new")
	ch <- prometheus.MustNewConstMetric(c.pointPages, prometheus.CounterValue, float64(pointReused), "reused")
	ch <- prometheus.MustNewConstMetric(c.indexes, prometheus.CounterValue, float64(indexRequested-indexReused), "new")
	ch <- prometheus.MustNewConstMetric(c.indexes, prometheus.CounterValue, float64(indexReused), "reused")
	ch <- prometheus.MustNewConstMetric(c.scans, prometheus.CounterValue, float64(requested-reused), "new")
	ch <- prometheus.MustNewConstMetric(c.scans, prometheus.CounterValue, float64(reused), "reused")
	ch <- prometheus.MustNewConstMetric(c.guardEvents, prometheus.CounterValue, float64(guardEvents))
	ch <- prometheus.MustNewConstMetric(c.guardSeconds, prometheus.CounterValue, guardElapsed.Seconds())
	ch <- prometheus.MustNewConstMetric(c.receipts, prometheus.GaugeValue, float64(receipts))
	ch <- prometheus.MustNewConstMetric(c.stalls, prometheus.GaugeValue, float64(waiters))
	ch <- prometheus.MustNewConstMetric(c.released, prometheus.CounterValue, float64(released))
	var owned int
	for s := stage(1); s < stageCount; s++ {
		a := accounts[s]
		owned += a.owned
		q := samples[s]
		q.split(now)
		ch <- prometheus.MustNewConstMetric(c.wait, prometheus.CounterValue, q.waitTotal.Seconds(), stageNames[s])
		for k, v := range [...]uint64{q.grown, q.shrunk, q.rolled} {
			ch <- prometheus.MustNewConstMetric(c.changes, prometheus.CounterValue, float64(v), stageNames[s], [...]string{"grow", "shrink", "rollback"}[k])
		}
		for k, v := range [...]uint64{q.attempts, q.blocked, q.hard, q.global, q.bypass} {
			ch <- prometheus.MustNewConstMetric(c.attempts, prometheus.CounterValue, float64(v), stageNames[s], [...]string{"attempt", "target", "hard", "global", "bypass"}[k])
		}
		if unit[s] != 0 {
			ch <- prometheus.MustNewConstMetric(c.blocks, prometheus.GaugeValue, float64(count[s]), stageNames[s], "target")
			ch <- prometheus.MustNewConstMetric(c.stage, prometheus.GaugeValue, float64(unit[s]), stageNames[s], "block_size")
			ch <- prometheus.MustNewConstMetric(c.stage, prometheus.GaugeValue, float64(base[s]), stageNames[s], "block_base")
		}
		values := [...]int{a.limit, a.owned, a.held, a.reserved, a.high, a.peak, floor[s], goals[s], moving[s], gap[s], q.pendingBytes(), max(0, a.used()-goals[s]), q.missing}
		for k, name := range [...]string{"limit", "owned", "held", "reserved", "owned_peak", "admission_peak", "minimum", "target", "transfer", "deficit", "pending", "reclaim", "shortfall"} {
			ch <- prometheus.MustNewConstMetric(c.stage, prometheus.GaugeValue, float64(values[k]), stageNames[s], name)
		}
	}
	values := [...]int{limit, charged, owned, promised - owned, charged - promised, peak, max(0, elastic), guards, max(0, -elastic), b.base, idle, blocks, guardPeak, retention, overlap, progress, install, charged + guards - progress - install, build, indexIdle}
	for k, name := range [...]string{"limit", "charged", "owned", "reserved", "protected", "peak", "elastic_free", "guard_limit", "guard_used", "system_limit", "decode_idle", "write_queue_idle", "guard_peak", "retention_free", "overlap", "progress_used", "install_used", "inclusive", "build_target", "part_index_idle"} {
		ch <- prometheus.MustNewConstMetric(c.total, prometheus.GaugeValue, float64(values[k]), name)
	}
}

func (s *Store) observeBacklog() {
	m := s.metrics
	now := time.Now()
	if now.Sub(m.lastObservation) < 10*time.Millisecond && !s.draining && s.drain == nil {
		return
	}
	m.lastObservation = now
	report := func(name string, n, size int, oldest time.Time) {
		age := 0.0
		if !oldest.IsZero() {
			age = max(0, now.Sub(oldest).Seconds())
		}
		m.queue.WithLabelValues(name).Set(float64(n))
		m.backlog.WithLabelValues(name).Set(float64(size))
		m.age.WithLabelValues(name).Set(age)
	}
	var oldest time.Time
	d := m.decoding
	d.mu.Lock()
	if e := d.rows.Front(); e != nil {
		oldest = e.Value.(time.Time)
	}
	waiters, waiting := d.rows.Len(), d.bytes
	d.mu.Unlock()
	report("decode", waiters, waiting, oldest)
	oldest = time.Time{}
	s.mu.Lock()
	if s.queueFirst != nil {
		oldest = s.queueFirst.queued
	}
	accounts := s.budget.snapshot()
	s.mu.Unlock()
	// A queued row keeps its planning promise while staging, looking up
	// a historical value, or awaiting the publication of a definition.
	report("write_queue", accounts[queueStage].reserved/s.opts.queueReservationBytes(), accounts[queueStage].held, oldest)
	oldest = time.Time{}
	// A sealed page can stay in A when F is full, even after dispatch
	// to a worker. The append list alone no longer contains it.
	if s.activeRows > 0 {
		for p := s.oldestUnflushed; p != nil; p = p.unflushedNext {
			if p.stage == activeStage {
				oldest = p.born
				break
			}
		}
	}
	report("active", s.activeRows, accounts[activeStage].held, oldest)
	oldest = time.Time{}
	buffered := 0
	for _, batch := range s.flush.queue {
		if oldest.IsZero() || batch.started.Before(oldest) {
			oldest = batch.started
		}
		buffered += batch.transferred
	}
	report("flush", len(s.flush.queue), buffered, oldest)
	oldest = time.Time{}
	if s.ready.first != nil {
		oldest = s.ready.first.readyAt
	}
	report("frozen", s.ready.length, s.readyBytes, oldest)
	oldest = time.Time{}
	size := 0
	var levels [2]int
	var sizes [2]int
	var ages [2]time.Time
	for _, p := range s.parts {
		if oldest.IsZero() || p.part.oldest.Before(oldest) {
			oldest = p.part.oldest
		}
		size += p.part.logicalBytes
		i := 1
		if p.l0 {
			i = 0
		}
		levels[i]++
		sizes[i] += p.part.logicalBytes
		if ages[i].IsZero() || p.part.oldest.Before(ages[i]) {
			ages[i] = p.part.oldest
		}
	}
	if s.opts.ParallelParts {
		report("l0", levels[0], sizes[0], ages[0])
		report("l1", levels[1], sizes[1], ages[1])
		// One reserved slot per pending publication, including a merge
		// output while all of its source parts are still readable.
		m.queue.WithLabelValues("part_install").Set(float64(s.pendingParts))
		m.backlog.WithLabelValues("part_install").Set(float64(accounts[partStage].reserved))
	}
	report("memory_parts", len(s.parts), size, oldest)
	var age [2]time.Time
	var groups, bytes [2]int
	if p := s.pipeline; p != nil {
		for j := range p.count {
			h := p.at(j)
			phase, begin, size := 0, h.dispatched, h.plan.bytes
			select {
			case <-h.done:
				phase, begin, size = 1, h.completed, h.encoded
			default:
			}
			if age[phase].IsZero() || begin.Before(age[phase]) {
				age[phase] = begin
			}
			if p.pages != nil {
				for frame := h.next; frame != nil; frame = frame.next {
					if phase == 0 {
						size += frame.plan.bytes
					} else {
						size += frame.encoded
					}
				}
			}
			groups[phase]++
			bytes[phase] += size
		}
	}
	report("wal_sync", groups[0], bytes[0], age[0])
	report("publication", groups[1], bytes[1], age[1])
	if p := s.pipeline; p != nil {
		if c := s.oldestUnflushed; c != nil && (oldest.IsZero() || c.born.Before(oldest)) {
			oldest = c.born
		}
		for _, b := range s.flush.queue {
			if !b.oldest.IsZero() && (oldest.IsZero() || b.oldest.Before(oldest)) {
				oldest = b.oldest
			}
		}
		if p.count > 0 && (oldest.IsZero() || p.at(0).dispatched.Before(oldest)) {
			oldest = p.at(0).dispatched
		}
		value := 0.0
		if !oldest.IsZero() {
			value = max(0, now.Sub(oldest).Seconds())
		}
		m.walOldest.Set(value)
	}
}

func (m *storeMetrics) trackDecoder(bytes int) func() {
	now := time.Now()
	q := m.decoding
	q.mu.Lock()
	entry := q.rows.PushBack(now)
	q.bytes += bytes
	q.mu.Unlock()
	return func() {
		q.mu.Lock()
		q.rows.Remove(entry)
		q.bytes -= bytes
		q.mu.Unlock()
		m.observeWait("decode", now)
	}
}

// Called under Store.mu, once per fragment entering Q and once per row
// leaving it. The coordinator may complete the batches out of order.
func (s *Store) trackQueue(b *writeBatch, n int) {
	if b.inQueue == 0 {
		b.queuePrev = s.queueLast
		if s.queueLast != nil {
			s.queueLast.queueNext = b
		} else {
			s.queueFirst = b
		}
		s.queueLast = b
	}
	b.inQueue += n
	if b.inQueue == 0 {
		if b.queuePrev != nil {
			b.queuePrev.queueNext = b.queueNext
		} else {
			s.queueFirst = b.queueNext
		}
		if b.queueNext != nil {
			b.queueNext.queuePrev = b.queuePrev
		} else {
			s.queueLast = b.queuePrev
		}
		b.queuePrev, b.queueNext = nil, nil
	}
}

func (s *Store) onTick(now time.Time) {
	s.freezeThrough(now.Add(-min(s.opts.ActiveMaxAge, s.opts.FlushInterval)))
	if s.metrics != nil {
		s.observeBacklog()
	}
}
