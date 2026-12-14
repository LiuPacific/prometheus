// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"path/filepath"
	"slices"
	"time"
)

// Only the Store coordinator touches this queue. A slot is reserved before
// dispatch and survives out-of-order completion until the manifest is durable.
type flushCoordinator struct {
	settings                  flushLimits
	queue                     []*flushBatch
	builders, metadata, files int
	publishing                bool
}

type flushBatch struct {
	first                         uint64
	sources                       []flushSelection
	files, metadata               int
	chunks                        []*stagedChunk
	started, handed, oldest       time.Time
	rows, headChunks, transferred int
}

func (s *Store) canBuildFlush() bool {
	return len(s.flush.queue)-s.opts.FlushConcurrency < s.opts.FlushPublishBatches && s.flush.builders < s.opts.FlushConcurrency && s.opts.FlushOpenFiles-s.flush.files >= 11 &&
		s.opts.FlushMetadataBytes-s.flush.metadata >= 4096+selectionMetadata+windowMetadata
}

func (s *Store) startFlush(b *flushBatch, reason string) bool {
	if b.rows == 0 || !s.budget.acquireWork(s.opts.FlushWorkBytes, true) {
		return false
	}
	if m := s.metrics; m != nil {
		m.flushDispatched.WithLabelValues(reason).Inc()
		m.flushDispatchedRows.WithLabelValues(reason).Add(float64(b.rows))
	}
	s.flush.files += b.files
	s.flush.metadata += b.metadata
	s.budget.mu.Lock()
	s.budget.useWork(b.metadata)
	s.budget.commit(workStage)
	s.budget.mu.Unlock()
	for _, v := range b.sources {
		if v.source != nil {
			v.source.busy = true
		} else {
			s.removeReady(v.page)
		}
	}
	s.flush.queue = append(s.flush.queue, b)
	s.flush.builders++
	j := &maintenanceJob{kind: flushParts, window: s.window, batch: b, work: s.opts.FlushWorkBytes}
	s.launch(j, func() maintenanceResult {
		start := time.Now()
		s.metrics.changeBuilders(1)
		if hook := s.storage.afterSealStep; hook != nil {
			hook("flush-build")
		}
		out, err := s.storage.buildFlush(b.inputs(s.metrics), j.window)
		s.metrics.changeBuilders(-1)
		s.metrics.observeStorageStage("flush", "build", start)
		return maintenanceResult{job: j, outputs: out, err: err}
	})
	return true
}

func (s *Store) handoff(b *flushBatch) {
	if !b.handed.IsZero() {
		return
	}
	desc := make([]chunkPart, len(b.chunks))
	for i, c := range b.chunks {
		desc[i] = c.part
	}
	// Install the read overlay before retiring sources. Range reads observe
	// memory first and de-duplicate any overlap by LSN.
	if !s.storage.stageReadable(desc) {
		if s.metrics != nil {
			s.metrics.flushFallbacks.WithLabelValues("readers").Inc()
		}
		return
	}
	b.handed = time.Now()
	s.indexMu.Lock()
	s.releaseSources(b)
	s.indexMu.Unlock()
}

// Only the leading ready batches can be published. A builder never waits for
// publication while owning a worker, even with a single background slot.
func (s *Store) startPublication() {
	f := &s.flush
	if s.maintenanceFailed || f.publishing || len(f.queue) == 0 || len(s.jobs) >= s.opts.BackgroundConcurrency {
		return
	}
	n := 0
	for n < min(f.settings.PublishBatches, len(f.queue)) && len(f.queue[n].chunks) > 0 {
		n++
	}
	if n == 0 {
		return
	}
	group := slices.Clone(f.queue[:n])
	f.publishing = true
	job := &maintenanceJob{kind: syncParts, group: group}
	s.launch(job, func() maintenanceResult {
		return maintenanceResult{job: job, err: s.storage.syncFlushGroup(group)}
	})
}

func (c *chunkDisk) syncFlushGroup(group []*flushBatch) error {
	started := time.Now()
	defer c.metrics.observeStorageStage("flush", "sync_group", started)
	for _, b := range group {
		for _, out := range b.chunks {
			if err := out.sync(c); err != nil {
				return err
			}
		}
	}
	if err := c.syncPartDirectory("flush", filepath.Join(c.dir, "blocks")); err != nil {
		return err
	}
	if c.afterSealStep != nil {
		c.afterSealStep("block-renamed")
	}
	return nil
}

func (c *chunkDisk) publishFlushGroup(group []*flushBatch) error {
	started := time.Now()
	defer c.metrics.observeStorageStage("flush", "publish_group", started)
	if c.afterSealStep != nil {
		c.afterSealStep("flush-before-publish")
	}
	var parts []chunkPart
	for _, b := range group {
		for _, ch := range b.chunks {
			parts = append(parts, ch.part)
		}
	}
	return c.publishBuiltParts(parts, func(visit func(uint64) error) error {
		return c.eachFlushLSN(group, visit)
	})
}

// The sync completion is an event on the regular maintenance channel. In
// memory mode it is the earliest point at which staged files can take over.
func (s *Store) finishFlush(result maintenanceResult) {
	j := result.job
	switch j.kind {
	case flushParts:
		s.flush.builders--
		b := j.batch
		b.chunks = result.outputs
		if s.opts.Durability == "wal" {
			s.handoff(b)
		}
	case syncParts:
		if s.opts.Durability == "memory" {
			for _, b := range j.group {
				s.handoff(b)
			}
		}
		j.kind = publishParts
		go func() { s.maintenance <- maintenanceResult{job: j, err: s.storage.publishFlushGroup(j.group)} }()
		s.reportHead()
		return
	case publishParts:
		completed := time.Now()
		s.flush.publishing = false
		s.flush.queue = slices.Delete(s.flush.queue, 0, len(j.group))
		s.indexMu.Lock()
		for _, b := range j.group {
			s.releaseSources(b)
			s.flush.files -= b.files
			s.flush.metadata -= b.metadata
			s.budget.mu.Lock()
			work := &s.budget.samples[workStage]
			work.age = max(work.age, completed.Sub(b.started))
			s.budget.useWork(-b.metadata)
			s.budget.commit(workStage)
			s.budget.mu.Unlock()
			for _, out := range b.chunks {
				if out.part.Window < s.window {
					s.compact = true
				}
			}
		}
		s.sealed = s.storage.sealedLSN()
		s.indexMu.Unlock()
		if m := s.metrics; m != nil {
			// A scrape immediately after the final durable handoff must
			// not see an aged queue from the previous sampling interval.
			m.lastObservation = time.Time{}
			m.flushGroupSize.Observe(float64(len(j.group)))
			now := time.Now()
			for _, b := range j.group {
				m.checkpoint.Observe(now.Sub(b.started).Seconds())
				m.flushBatchSize.Observe(float64(b.rows))
				m.observePersisted("regular", b.rows)
				m.flushed.Add(float64(b.headChunks))
				if !b.handed.IsZero() {
					m.releaseLead.Observe(now.Sub(b.handed).Seconds())
				}
			}
			m.windowsPending.Set(float64(s.storage.pendingWindows(s.window)))
		}
	}
	s.jobs = slices.DeleteFunc(s.jobs, func(other *maintenanceJob) bool { return other == j })
	s.reportHead()
}

// Wait for the last worker before closing descriptors it could still be
// syncing. Failed outputs which took over reads stay on disk until recovery.
func (s *Store) discardFlush(result maintenanceResult) {
	for _, out := range result.outputs {
		out.close()
	}
	if len(s.jobs) != 0 {
		return
	}
	for _, b := range s.flush.queue {
		for _, out := range b.chunks {
			out.close()
		}
	}
	s.budget.mu.Lock()
	s.budget.useWork(-s.flush.metadata)
	s.flush.metadata = 0
	s.budget.commit(workStage)
	s.budget.mu.Unlock()
	s.flush.builders = 0
	s.flush.publishing = false
}
