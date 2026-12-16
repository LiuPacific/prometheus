// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"fmt"
	"hash/crc32"
	"unsafe"
)

// These are the charges of columnReader when borrowing uncompressed WAL
// text. A dense member column may become sparse when grouped with rows of
// a different schema, so admission always budgets the sparse width.
const (
	replayRowBytes    = 320
	replayScalarBytes = 96
	replayColumnBytes = 352
	replaySparseBytes = 48
)

// Charge one bounded summary to metadata. Pending requests share a
// conservative maximum until all have finished. Dispatched requests are
// retained until the catalog covers their last WAL segment. Collisions
// keep the larger bound through the later segment.
type replayTracker struct {
	pending, pendingMax int
	retired             uint64
	segments            [64]struct {
		last  uint64
		extra int
	}
}

const _ = uint(quotaControlBytes - int(unsafe.Sizeof(quotaController{})) - int(unsafe.Sizeof(replayTracker{})))

// A Point page has a common column directory. Count it once for all slots.
// MultiPoint value counts are measured from the compact column arrays,
// without walking members or allocating another copy of the request.
func replayBound(rows []Record) int {
	high := 0
	for len(rows) > 0 {
		o := rows[0].native
		size := replayRowBytes
		if pg := o.pointPage; pg != nil {
			size += replayScalarBytes * (len(pg.observation) + len(pg.point))
			rows = rows[len(pg.x):]
		} else {
			size += replayScalarBytes * (len(o.attrs) + len(o.point.attrs))
			if m := o.columns; m != nil {
				size += 16*m.len() + m.shape.resident()
				for i := range m.attrs {
					col := &m.attrs[i]
					size += replayColumnBytes + replaySparseBytes*(len(col.numbers)+len(col.texts))
				}
			}
			rows = rows[1:]
		}
		high = max(high, size)
	}
	return high
}

// Called before adding definitions to J. A new high water mark and the
// dictionary must fit the recovery layout together. This does not allocate
// recovery memory online. It only limits what may become permanent.
func (s *Store) claimReplay(rows []Record, batch *writeBatch) error {
	if s.opts.Durability != "wal" {
		return nil
	}
	b := s.budget
	extra := replayBound(rows) - s.opts.FlushWorkBytes/2
	if extra <= b.replayFloor {
		return nil
	}
	if extra > b.recoveryLimit || extra-b.replayFloor > b.limit-b.recoveryMin {
		return ErrTooLarge
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	j := b.accounts[metadataStage].used() - max(0, b.receipts-1)*requestBytes
	if extra-b.replayFloor > b.limit-b.recoveryMin-max(0, j-b.onlineFloor[metadataStage]) {
		return ErrBusy
	}
	batch.replayExtra = extra
	b.replay.pending++
	b.replay.pendingMax = max(b.replay.pendingMax, extra)
	b.recoveryPeak = max(b.recoveryPeak, extra)
	return nil
}

// The last item has completed. Retain the segment charge even if part of
// the request was cancelled, or its acknowledgment was lost.
func (b *ledger) releaseReplay(batch *writeBatch) {
	if batch.replayExtra == 0 {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	r := &b.replay
	r.pending--
	if r.pending == 0 {
		r.pendingMax = 0
	}
	if id := batch.replaySegment; id > r.retired {
		slot := &r.segments[id%uint64(len(r.segments))]
		slot.extra = max(slot.extra, batch.replayExtra)
		slot.last = max(slot.last, id)
	}
	b.refreshReplayPeak()
}

func (b *ledger) retireReplay(covered uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.replay.retired = max(b.replay.retired, covered)
	b.refreshReplayPeak()
}

func (b *ledger) refreshReplayPeak() {
	r := &b.replay
	high := r.pendingMax
	for i := range r.segments {
		s := &r.segments[i]
		if s.last <= r.retired {
			s.extra = 0
		}
		high = max(high, s.extra)
	}
	b.recoveryPeak = high
}

// Inspect a WAL row without allocating the result. The frame checksum
// has already been verified. Recheck offsets and descriptor lengths before
// using them to size the single-row reservation. Multi-row reads are
// already bounded by half the workspace and never use this allowance.
func replayRowBound(raw []byte, index int) (int, error) {
	if len(raw) < 24 || raw[12] != 0 {
		return 0, errColumnPage
	}
	n := int(little.Uint32(raw[4:]))
	if index < 0 || index >= n || n > (len(raw)-24)/25 {
		return 0, errColumnPage
	}
	end := 20 + 25*n
	if crc32.Checksum(raw[:end], checksums) != little.Uint32(raw[end:]) {
		return 0, errColumnPage
	}
	meta := raw[16:end]
	offsets := memberOffsets(meta[21*n:])
	lo, hi, m := offsets.at(index), offsets.at(index+1), offsets.at(n)
	shape := meta[20*n+index]
	if lo > hi || hi > m || m > len(raw)*64 || shape < pointBody || shape > multiLineBody || shape == pointBody && hi-lo != 1 {
		return 0, errColumnPage
	}
	need := replayRowBytes
	if shape != pointBody {
		need += 16 * (hi - lo)
	}
	topo, rest, err := readTopologyBlock(raw[end+4:], n, raw[13])
	if err != nil {
		return 0, err
	}
	if shape > scanBody {
		t := topology{kind: shape, data: topo.row(index)}
		if !t.valid(hi - lo) {
			return 0, errColumnPage
		}
		need += t.residentSize()
	} else if len(topo.row(index)) != 0 {
		return 0, errColumnPage
	}
	for range little.Uint32(raw[8:]) {
		c, tail, err := readColumnDescriptor(rest, n, m)
		if err != nil || c.packed {
			return 0, errColumnPage
		}
		rest = tail
		if c.scope != columnMember && c.scope != columnObservation {
			continue
		}
		start, stop := index, index+1
		if c.scope == columnMember {
			start, stop = lo, hi
		}
		count := stop - start
		if len(c.positions) > 0 || len(c.bitmap) > 0 {
			count = 0
			if err = c.visit(start, stop, func(int, int) error { count++; return nil }); err != nil {
				return 0, err
			}
		}
		if count == 0 {
			continue
		}
		if c.scope == columnMember && shape == 2 {
			need += replayColumnBytes + replaySparseBytes*count
		} else {
			need += replayScalarBytes
		}
	}
	if len(rest) != 0 {
		return 0, errColumnPage
	}
	return need, nil
}

// The single largest workspace remains charged between the read-only
// preflight and the replay. The second pass cannot silently enlarge it.
func (c *chunkDisk) reserveReplay(page []byte, index int, lsn uint64) error {
	n, err := replayRowBound(page, index)
	if err != nil {
		return err
	}
	extra := n - c.workBytes/2
	if extra <= c.replayExtra {
		return nil
	}
	delta := extra - c.replayExtra
	b := c.budget
	if c.replaying || !b.take(recoveryStage, delta) {
		b.mu.Lock()
		have := c.replayExtra + b.room(recoveryStage)
		b.mu.Unlock()
		return fmt.Errorf("insufficient Geo recovery memory at LSN %d: need %d extra bytes, have %d (short by %d)", lsn, extra, have, max(0, extra-have))
	}
	c.replayExtra = extra
	return nil
}
