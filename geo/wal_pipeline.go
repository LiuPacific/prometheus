// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Only Store.run assigns LSNs, selects records, updates the catalog and
// publishes acknowledgements. A writer owns a slot from dispatch until it
// closes done. A slot is never recycled before ordered publication.
type walSlot struct {
	group    commitGroup
	first    uint64
	seg      *walSegment
	file     *os.File
	index    []byte
	frames   bytes.Buffer
	encoder  *bufio.Writer
	stream   bool
	bytes    int
	reserved int
	done     chan struct{}
	err      error
}

type walPipeline struct {
	disk                       *disk
	jobs                       [walStreamCount]chan *walSlot
	files                      [walStreamCount]*os.File
	syncs                      [walStreamCount]prometheus.Counter
	workers                    sync.WaitGroup
	ring                       [walStreamCount * walBuffersPerStream]walSlot
	head, count                int
	pending                    map[string]bool
	assigned                   uint64 // Includes reserved but not yet visible LSNs.
	segment                    *walSegment
	offsets                    [walStreamCount]int64
	segmentBytes, segmentLimit int64
	beforeSync                 func(uint64) error // Test hook, set before the first write.
}

func newWALPipeline(d *disk) *walPipeline {
	p := &walPipeline{disk: d, assigned: d.last, pending: make(map[string]bool), segmentLimit: walStreamCount * (16 << 20)}
	for i := range p.ring {
		p.ring[i].group = newCommitGroup()
	}
	for i := range p.jobs {
		if d.metrics != nil {
			p.syncs[i] = d.metrics.walWriterSyncs.WithLabelValues(strconv.Itoa(i))
		}
		jobs := make(chan *walSlot, walBuffersPerStream-1)
		p.jobs[i] = jobs
		p.workers.Add(1)
		go func() {
			defer p.workers.Done()
			// A partial frame must remain at the tail of its stream.
			var failure error
			for h := range jobs {
				if failure == nil {
					failure = p.write(i, h)
				}
				h.err = failure
				close(h.done)
			}
		}()
	}
	return p
}

func (p *walPipeline) close(s *Store) {
	p.drain(s)
	for _, jobs := range p.jobs {
		close(jobs)
	}
	p.workers.Wait()
	if err := closeWALStreams(&p.files); err != nil {
		s.fail(err)
	}
}

func (p *walPipeline) openSegment() error {
	d := p.disk
	if p.segment != nil {
		if err := closeWALStreams(&p.files); err != nil {
			return err
		}
		if err := d.newSegment(p.assigned + 1); err != nil {
			return err
		}
	}
	d.mu.RLock()
	seg := d.segments[len(d.segments)-1]
	d.mu.RUnlock()
	if seg.first != p.assigned+1 || seg.count != 0 {
		return errors.New("expected unused Geo WAL segment")
	}
	files, err := createWALStreams(seg.path)
	if err != nil {
		return err
	}
	// Fail closed if a backup loses the entire stream directory. The
	// directory and its four files are already durable at this point.
	if _, err = d.active.WriteAt([]byte(walStreamMarker), 0); err == nil {
		err = d.active.Sync()
	}
	if err != nil {
		return errors.Join(err, closeWALStreams(&files))
	}
	d.mu.Lock()
	seg.streamed = true
	d.mu.Unlock()
	p.segment = seg
	p.files = files
	p.offsets = [walStreamCount]int64{}
	p.segmentBytes = 0
	p.head = 0
	return nil
}

// A second group for a series may depend on a pending definition, duplicate
// or maximum timestamp. Retire its predecessors before running normal stage.
func (p *walPipeline) beforeStage(s *Store, items []*item) {
	if p.count == 0 {
		return
	}
	for _, i := range items {
		for p.pending[i.record.Series] {
			p.finish(s)
		}
	}
}

func (s *Store) assignedLSN() uint64 {
	if s.pipeline != nil {
		return s.pipeline.assigned
	}
	return s.last
}

// The worst possible page growth is also the bound used by fittingRows.
// A reservation includes each resident body until it becomes actual Head
// usage. Under pressure drain and run the normal bounded admission path
// before syncing anything that might have to be rejected.
func (p *walPipeline) submit(s *Store, g *commitGroup) {
	if len(g.fresh) == 0 {
		s.complete(g.items, nil)
		g.reset()
		return
	}
	growth := max(headGrowth(0), headGrowth(headChunkRows/2))
	free := s.opts.HeadBytes - s.usedHeadBytes()
	reserved := 0
	for _, r := range g.fresh {
		charge := residentCharge(r) + growth
		if charge > free-reserved {
			p.drain(s)
			if s.failure != nil {
				s.complete(g.items, s.failure)
			} else {
				s.publishGroup(g)
			}
			g.reset()
			return
		}
		reserved += charge
	}
	if err := p.dispatch(s, g, reserved); err != nil {
		s.fail(err)
		s.complete(g.items, err)
	}
	g.reset()
}

// publishGroup already established exact admission for this prefix. No
// other groups are in flight during the bounded, synchronous fallback.
func (p *walPipeline) appendAdmitted(s *Store, rows []Record) error {
	g := commitGroup{fresh: rows}
	if err := p.dispatch(s, &g, 0); err != nil {
		return err
	}
	h := p.pop(s)
	// The slice belongs to publishGroup and is still needed to populate Head.
	h.group = g
	return h.err
}

func (p *walPipeline) dispatch(s *Store, g *commitGroup, reserved int) error {
	if p.segment == nil || p.segmentBytes >= p.segmentLimit {
		p.drain(s)
		if s.failure != nil {
			return s.failure
		}
		if err := p.openSegment(); err != nil {
			return err
		}
	}
	slot := (p.head + p.count) % len(p.ring)
	id := slot % walStreamCount
	h := &p.ring[slot]
	h.first = p.assigned + 1
	h.seg = p.segment
	h.file = p.files[id]
	h.done = make(chan struct{})
	h.reserved = reserved
	h.index = h.index[:0]
	h.frames.Reset()
	off := p.offsets[id]
	for j, r := range g.fresh {
		n := h.first + uint64(j)
		if r.SeriesID == 0 || r.SeriesID > n || r.Series == "" {
			return errors.New("invalid WAL series")
		}
		if r.SeriesID < h.first {
			if p.disk.seriesNames[r.SeriesID] != r.Series {
				return errors.New("unknown WAL series")
			}
		} else if def := g.fresh[r.SeriesID-h.first]; def.SeriesID != r.SeriesID || def.Series != r.Series {
			return errors.New("inconsistent WAL definition")
		}
		h.index = little.AppendUint64(h.index, uint64(id)<<walStreamShift|uint64(off))
		off += int64(walRecordSize(r, r.SeriesID == n))
	}
	h.bytes = int(off - p.offsets[id])
	// Avoid retaining a copy of each oversized MultiPoint in all eight slots.
	// Its queue-owned body stays immutable until completion. The writer streams
	// its frame through the same bounded encoder and verifies the byte count.
	h.stream = h.bytes > min(s.opts.GroupBytes, 256<<10)
	if h.encoder == nil {
		h.encoder = bufio.NewWriterSize(&h.frames, 32<<10)
	}
	if !h.stream {
		h.encoder.Reset(&h.frames)
		if err := h.encode(g.fresh, p.disk.v3.workBytes/16); err != nil {
			return err
		}
	}
	p.offsets[id] = off
	p.segmentBytes += int64(h.bytes)
	p.assigned += uint64(len(g.fresh))
	for _, r := range g.fresh {
		p.pending[r.Series] = true
	}
	h.group, *g = *g, h.group
	p.count++
	s.walReserved += reserved
	p.jobs[id] <- h
	return nil
}

func (h *walSlot) encode(rows []Record, scratch int) error {
	total := 0
	for i, r := range rows {
		n, err := writeWALFrame(h.encoder, h.first+uint64(i), r, "GWL3", scratch)
		if err != nil {
			return err
		}
		total += n
	}
	if total != h.bytes {
		return fmt.Errorf("encoded WAL size %d, expected %d", total, h.bytes)
	}
	return h.encoder.Flush()
}

func (p *walPipeline) write(id int, h *walSlot) error {
	if h.stream {
		h.encoder.Reset(h.file)
		if err := h.encode(h.group.fresh, p.disk.v3.workBytes/16); err != nil {
			return err
		}
	} else if _, err := h.file.Write(h.frames.Bytes()); err != nil {
		return err
	}
	if _, err := h.seg.locations.WriteAt(h.index, int64(h.first-h.seg.first)*8); err != nil {
		return err
	}
	if p.beforeSync != nil {
		if err := p.beforeSync(h.first); err != nil {
			return err
		}
	}
	start := time.Now()
	err := h.file.Sync()
	if m := p.disk.metrics; m != nil {
		m.walSync.Observe(time.Since(start).Seconds())
		if err == nil {
			p.syncs[id].Inc()
		}
	}
	return err
}

func (p *walPipeline) firstDone() <-chan struct{} {
	if p == nil || p.count == 0 {
		return nil
	}
	return p.ring[p.head].done
}

func (p *walPipeline) retireReady(s *Store) {
	for p.count > 0 {
		if p.count < len(p.ring) {
			select {
			case <-p.firstDone():
			default:
				return
			}
		}
		p.finish(s)
	}
}

func (p *walPipeline) drain(s *Store) {
	for p.count > 0 {
		p.finish(s)
	}
}

// Only the next contiguous durable prefix may be published. If it failed,
// later completions release their reservations without advancing either LSN.
func (p *walPipeline) pop(s *Store) *walSlot {
	h := &p.ring[p.head]
	<-h.done
	p.head = (p.head + 1) % len(p.ring)
	p.count--
	s.walReserved -= h.reserved
	for _, r := range h.group.fresh {
		delete(p.pending, r.Series)
	}
	d := p.disk
	switch {
	case s.failure != nil:
		h.err = s.failure
	case h.err != nil:
		h.err = fmt.Errorf("Geo WAL group from LSN %d: %w", h.first, h.err)
	case h.first != d.last+1 || h.first != s.last+1:
		h.err = errors.New("non-contiguous WAL publication")
	default:
		d.recordGroup(h.seg, h.first, h.group.fresh, int64(h.bytes), nil)
	}
	return h
}

func (p *walPipeline) finish(s *Store) {
	h := p.pop(s)
	if h.err != nil {
		s.fail(h.err)
	} else {
		s.publishResident(h.group.fresh, false)
	}
	s.complete(h.group.items, h.err)
	h.group.reset()
}
