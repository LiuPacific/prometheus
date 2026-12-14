// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

const (
	columnWALMagic  = "GW28"
	columnWALHeader = 56
	columnWALFooter = 4
)

// An estimate controls speculative staging only. A sealed group is measured
// exactly once the canonical definitions and column layouts are known.
func walRecordSize(r Record, definition bool) int {
	size := 32 + len(r.CRS) + r.wireBodySize()
	if definition {
		size += unsignedSize(uint64(len(r.Series))) + len(r.Series)
	}
	return size
}

func estimatedFrameBytes(r Record, definition bool) int {
	if r.native.columns == nil || r.native.columns.walBytes == 0 {
		return walRecordSize(r, definition)
	}
	size := 25 + 4 + len(r.CRS) + r.native.columns.walBytes
	if definition {
		size += unsignedSize(uint64(len(r.Series))) + len(r.Series)
	}
	for _, a := range r.native.attrs {
		size += 25 + len(a.name) + 8 + len(a.text)
	}
	return size
}

// One logical group is one independently checksummed frame.
type walPlan struct {
	rows, bytes, definitions int
	trigger                  string
	sealed                   time.Time
}

func (p *walPlan) end() int { return p.rows }
func (p *walPlan) add(first uint64, batch []Record) error {
	if len(batch) == 0 || len(batch) > math.MaxUint32 || first > math.MaxUint64-uint64(len(batch)) {
		return errors.New("invalid Geo WAL frame size")
	}
	size, err := columnRowsSize(batch)
	if err != nil {
		return err
	}
	defs := 0
	for j := range batch {
		if batch[j].SeriesID == first+uint64(j) {
			n := len(batch[j].Series)
			defs += unsignedSize(uint64(n)) + n
		}
	}
	size += columnWALHeader + columnWALFooter + 8 + defs
	if size <= 0 || size > math.MaxInt-p.bytes {
		return errors.New("geo WAL slot size overflow")
	}
	p.rows, p.bytes, p.definitions = len(batch), size, defs
	return nil
}

// The encoding block can stream a single large observation in pieces.
type walBuffer struct {
	elastic                       bool // Only extra slots can be returned to the pool.
	refs                          int  // Queued frames still using this block, protected by walLane.mu.
	stats                         *bufferSyncStats
	fit                           bool
	saved                         int
	data                          []byte
	file                          io.Writer
	used, written, crcStart, peak int
	sum                           uint32
	checksumming                  bool
	overflow, refills             prometheus.Counter
	highWater, capacity           prometheus.Gauge
}

// Only the writer advances synchronization counters. It can finish
// accounting for a previous frame after the encoder has reused the block.
type bufferSyncStats struct {
	first                 uint64
	capacity              int
	frames, rows, encoded prometheus.Counter
}

func newWALBuffer(size, id, slot int, m *storeMetrics) walBuffer {
	b := walBuffer{data: make([]byte, size)}
	if m != nil {
		a, c := strconv.Itoa(id), strconv.Itoa(slot)
		b.capacity = m.slotCapacity.WithLabelValues(a, c)
		b.capacity.Set(float64(cap(b.data)))
		b.stats = &bufferSyncStats{capacity: size}
		b.stats.frames = m.slotFrames.WithLabelValues(a, c)
		b.stats.rows = m.slotRows.WithLabelValues(a, c)
		b.stats.encoded = m.slotBytes.WithLabelValues(a, c)
		b.overflow = m.slotOverflow.WithLabelValues(a, c)
		b.refills = m.slotRefills.WithLabelValues(a, c)
		b.highWater = m.slotPeak.WithLabelValues(a, c)
	}
	return b
}

func (b *walBuffer) checksum() {
	if b.checksumming {
		b.sum = crc32.Update(b.sum, checksums, b.data[b.crcStart:b.used])
	}
}

func (b *walBuffer) observePeak(n int) {
	if n > b.peak {
		b.peak = n
		if b.highWater != nil {
			b.highWater.Set(float64(n))
		}
	}
}

func (b *walBuffer) flush() error {
	if b.used == 0 {
		return nil
	}
	b.checksum()
	b.observePeak(b.used)
	if b.file == nil {
		return errors.New("geo WAL slot exceeds prepared size")
	}
	n, err := b.file.Write(b.data[:b.used])
	if err != nil {
		return err
	}
	if n != b.used {
		return io.ErrShortWrite
	}
	b.written += n
	b.used, b.crcStart = 0, 0
	return nil
}

func (b *walBuffer) Write(p []byte) (int, error) {
	n := len(p)
	for len(p) > 0 {
		if b.used == len(b.data) {
			if err := b.flush(); err != nil {
				return n - len(p), err
			}
			if b.refills != nil {
				b.refills.Inc()
			}
		}
		k := copy(b.data[b.used:], p)
		b.used += k
		p = p[k:]
	}
	return n, nil
}

func (b *walBuffer) encode(file io.Writer, plan walPlan, first, slot, storeID, serial uint64, lanes int, rows []Record) error {
	b.used, b.written, b.checksumming, b.file = 0, 0, false, file
	b.fit, b.saved = plan.bytes <= len(b.data), 0
	var h [columnWALHeader]byte
	batch := rows
	if plan.bytes > len(b.data) && b.overflow != nil {
		b.overflow.Inc()
	}
	copy(h[:], columnWALMagic)
	n := first
	little.PutUint64(h[4:], n)
	little.PutUint64(h[12:], uint64(plan.bytes-columnWALHeader-columnWALFooter))
	little.PutUint64(h[20:], slot)
	little.PutUint32(h[28:], uint32(len(batch)))
	h[32], h[33] = byte(slot%uint64(lanes)), byte(lanes)
	little.PutUint64(h[36:], storeID)
	little.PutUint64(h[44:], serial)
	little.PutUint32(h[52:], crc32.Checksum(h[:52], checksums))
	if _, err := b.Write(h[:]); err != nil {
		return err
	}
	b.checksumming, b.crcStart, b.sum = true, b.used, 0
	little.PutUint64(h[:], uint64(plan.definitions))
	if _, err := b.Write(h[:8]); err != nil {
		return err
	}
	for i := range batch {
		if batch[i].SeriesID != n+uint64(i) {
			continue
		}
		name := batch[i].Series
		k := binary.PutUvarint(h[:], uint64(len(name)))
		if _, err := b.Write(h[:k]); err != nil {
			return err
		}
		if _, err := b.Write(columnStringBytes(name)); err != nil {
			return err
		}
	}
	if err := writeWALColumns(b, batch); err != nil {
		return err
	}
	b.checksum()
	b.checksumming = false
	little.PutUint32(h[:], b.sum)
	if _, err := b.Write(h[:4]); err != nil {
		return err
	}
	if plan.rows != len(rows) || b.written+b.used != plan.bytes-b.saved {
		return fmt.Errorf("encoded WAL size %d, expected %d", b.written+b.used, plan.bytes-b.saved)
	}
	if b.saved > 0 {
		if b.written != 0 || b.used < columnWALHeader+columnWALFooter {
			return errColumnWAL
		}
		little.PutUint64(b.data[12:], uint64(b.used-columnWALHeader-columnWALFooter))
		little.PutUint32(b.data[52:], crc32.Checksum(b.data[:52], checksums))
	}
	return nil
}

func (b *bufferSyncStats) synced(m *storeMetrics, p walPlan) {
	if m == nil {
		return
	}
	b.frames.Inc()
	b.rows.Add(float64(p.end()))
	b.encoded.Add(float64(p.bytes))
	if p.bytes <= b.capacity {
		m.slotFill.Observe(float64(p.bytes) / float64(b.capacity))
	}
	m.syncTriggers.WithLabelValues(p.trigger).Inc()
}

func (m *storeMetrics) synced(id, buffers, frames, size, rows int) {
	key := strconv.Itoa(id)
	m.walWriterSyncs.WithLabelValues(key).Inc()
	m.writerFrames.WithLabelValues(key).Add(float64(frames))
	m.writerBytes.WithLabelValues(key).Add(float64(size))
	m.writerRows.WithLabelValues(key).Add(float64(rows))
	m.syncBuffers.Observe(float64(buffers))
	m.syncFrames.Observe(float64(frames))
	m.syncEncoded.Observe(float64(size))
	m.syncObservations.Observe(float64(rows))
	m.syncedPending.Add(float64(rows))
}
