// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bytes"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"

	"github.com/prometheus/prometheus/tsdb/fileutil"
)

var errColumnWAL = errors.New("invalid Geo column WAL frame")

type walColumnFrame struct {
	first, slot, rows uint64
	payload           []byte
	size              int
}

func columnHeader(raw []byte, seg segmentHeader, slot uint64) (walColumnFrame, error) {
	var f walColumnFrame
	if string(raw[:min(len(raw), 4)]) != columnWALMagic[:min(len(raw), 4)] {
		return f, errColumnWAL
	}
	if len(raw) < columnWALHeader {
		return f, io.ErrUnexpectedEOF
	}
	if little.Uint32(raw[52:]) != crc32.Checksum(raw[:52], checksums) {
		return f, errors.New("invalid Geo WAL header checksum")
	}
	f.first, f.slot, f.rows = little.Uint64(raw[4:]), little.Uint64(raw[20:]), uint64(little.Uint32(raw[28:]))
	n := little.Uint64(raw[12:])
	if f.first < seg.first || f.rows == 0 || f.first > math.MaxInt64/16-f.rows || f.slot != slot ||
		int(raw[33]) != seg.writers || uint64(raw[32]) != slot%uint64(seg.writers) || raw[34] != 0 || raw[35] != 0 ||
		little.Uint64(raw[36:]) != seg.store || little.Uint64(raw[44:]) != seg.number ||
		n > math.MaxInt-columnWALHeader-columnWALFooter || n < 32+25*f.rows {
		return f, errColumnWAL
	}
	f.size = columnWALHeader + int(n) + columnWALFooter
	return f, nil
}

func columnFrame(raw []byte, seg segmentHeader, slot uint64) (walColumnFrame, error) {
	f, err := columnHeader(raw, seg, slot)
	if err != nil {
		return f, err
	}
	end := f.size - columnWALFooter
	if len(raw) < end {
		return f, io.ErrUnexpectedEOF
	}
	f.payload = raw[columnWALHeader:end]
	var checksum [4]byte
	little.PutUint32(checksum[:], crc32.Checksum(f.payload, checksums))
	if !bytes.Equal(raw[end:min(len(raw), f.size)], checksum[:min(columnWALFooter, len(raw)-end)]) {
		return f, errors.New("invalid Geo WAL payload checksum")
	}
	if len(raw) < f.size {
		return f, io.ErrUnexpectedEOF
	}
	return f, nil
}

// Validate all known bytes in a torn header. The payload length and row
// count are unknown unless their complete fields made it to disk.
func checkTail(raw []byte, seg segmentHeader, slot, first uint64) error {
	if len(raw) >= columnWALHeader {
		return nil
	}
	var expected [columnWALHeader]byte
	copy(expected[:], raw)
	copy(expected[:], columnWALMagic)
	if first != 0 {
		little.PutUint64(expected[4:], first)
	}
	little.PutUint64(expected[20:], slot)
	expected[32], expected[33], expected[34], expected[35] = byte(slot%uint64(seg.writers)), byte(seg.writers), 0, 0
	little.PutUint64(expected[36:], seg.store)
	little.PutUint64(expected[44:], seg.number)
	little.PutUint32(expected[52:], crc32.Checksum(expected[:52], checksums))
	if !bytes.Equal(raw, expected[:len(raw)]) || len(raw) >= 32 && little.Uint32(raw[28:]) == 0 {
		return errColumnWAL
	}
	return nil
}

type replayVisitor func(uint64, Record) error

// A column frame is borrowed from one read-only lane mapping. Consume
// bounded row ranges, even if the new instance uses smaller encoding blocks.
func (c *chunkDisk) readFrame(f walColumnFrame, missing uint64, visit replayVisitor) error {
	defs := little.Uint64(f.payload)
	if defs > uint64(len(f.payload)-8) {
		return errColumnWAL
	}
	names, page := f.payload[8:8+defs], f.payload[8+defs:]
	if len(page) < 24 || page[12] != 0 || uint64(little.Uint32(page[4:])) != f.rows {
		return errColumnWAL
	}
	for start := 0; start < int(f.rows); {
		n := min(int(f.rows)-start, max(1, c.workBytes/1024))
		var rows []Record
		for {
			limits := QueryLimits{MaxBytes: math.MaxInt, MaxMembers: math.MaxInt}
			allowance := c.workBytes / 2
			// Shrink ranges first. An indivisible scan may be bigger than
			// the flush worker's workspace. While opening, the foreground
			// is stopped, so only that one scan can borrow unused T. Keep
			// the largest reservation through preflight and replay.
			if n == 1 && c.budget != nil {
				allowance += c.replayExtra
				if !c.replaying {
					c.budget.mu.Lock()
					allowance += max(0, c.budget.free())
					c.budget.mu.Unlock()
				}
			}
			q := &Query{memoryLeft: allowance, left: limits}
			var err error
			rows, err = readColumnRange(page, start, start+n, q, true)
			if err == nil {
				if extra := allowance - q.memoryLeft - c.workBytes/2; extra > c.replayExtra {
					if c.replaying || !c.budget.take(recoveryStage, extra-c.replayExtra) {
						return fmt.Errorf("insufficient Geo recovery memory at LSN %d", f.first+uint64(start))
					}
					c.replayExtra = extra
				}
				break
			}
			if !errors.Is(err, ErrQueryLimit) {
				return err
			}
			if n == 1 {
				return fmt.Errorf("insufficient Geo recovery workspace at LSN %d: %w", f.first+uint64(start), err)
			}
			n /= 2
		}
		for j := range rows {
			r := &rows[j]
			lsn := f.first + uint64(start+j)
			if r.native == nil || r.SeriesID == 0 || r.SeriesID > lsn {
				return errColumnWAL
			}
			if r.SeriesID == lsn {
				name, tail, err := consumeBytes(names)
				if err != nil || len(name) == 0 {
					return errColumnWAL
				}
				names = tail
				r.Series = string(name)
				if old := c.seriesNames[lsn]; old != "" && old != r.Series {
					return errColumnWAL
				}
				if missing == 0 {
					c.seriesNames[lsn] = r.Series
					c.lastDefinedID = max(c.lastDefinedID, lsn)
				}
			} else {
				r.Series = c.seriesNames[r.SeriesID]
				if r.Series == "" && (missing == 0 || r.SeriesID < missing) {
					return fmt.Errorf("missing Geo WAL definition %d", r.SeriesID)
				}
			}
			if missing == 0 {
				if err := visit(lsn, *r); err != nil {
					return err
				}
			}
		}
		start += n
	}
	if len(names) != 0 {
		return errColumnWAL
	}
	return nil
}

func (c *chunkDisk) walkSegment(h segmentHeader, active bool, visit replayVisitor) (next uint64, err error) {
	var lanes [2][]byte
	for i := range h.writers {
		path := filepath.Join(c.walPath(h.number), laneName(i))
		st, e := os.Stat(path)
		if e != nil {
			return 0, e
		}
		if st.Size() == 0 {
			continue
		}
		m, e := fileutil.OpenMmapFile(path)
		if e != nil {
			return 0, e
		}
		defer func() { err = errors.Join(err, m.Close()) }()
		lanes[i] = m.Bytes()
	}
	next = h.first
	var gap, missing, lower, upper uint64
	for slot := uint64(0); len(lanes[0])+len(lanes[1]) > 0; slot++ {
		i := slot % uint64(h.writers)
		raw := lanes[i]
		f, e := columnFrame(raw, h, slot)
		if e != nil && !errors.Is(e, io.ErrUnexpectedEOF) {
			return 0, fmt.Errorf("segment %d group %d: %w", h.number, slot, e)
		}
		if e != nil {
			if !active {
				return 0, errors.New("incomplete closed Geo WAL segment")
			}
			known := uint64(0)
			if missing == 0 {
				gap, missing, known = slot, next, next
				lower, upper = next, next
			}
			if e = checkTail(raw, h, slot, known); e != nil {
				return 0, e
			}
			if f.first != 0 {
				if f.first < lower || f.first > upper {
					return 0, errColumnWAL
				}
				lower, upper = f.first+f.rows, f.first+f.rows
			} else {
				lower++
				upper += math.MaxUint32
			}
			lanes[i] = nil
		} else {
			if missing == 0 {
				if f.first != next {
					return 0, errors.New("non-contiguous Geo WAL sequence")
				}
			} else if f.first < lower || f.first > upper {
				return 0, errors.New("impossible Geo WAL successor")
			}
			if err = c.readFrame(f, missing, visit); err != nil {
				return 0, err
			}
			if missing == 0 {
				next += f.rows
			} else {
				lower, upper = f.first+f.rows, f.first+f.rows
			}
			lanes[i] = raw[f.size:]
		}
		if missing != 0 && slot-gap >= h.groups {
			return 0, errors.New("retained Geo WAL tail exceeds in-flight window")
		}
	}
	if c.replaying {
		if err = c.flushReplay(); err != nil {
			return 0, err
		}
	}
	return next, nil
}

func (c *chunkDisk) walkWAL(visit replayVisitor) (uint64, error) {
	m := c.catalog
	next := m.Prefix + 1
	for id := m.Retired + 1; id <= m.Tail; id++ {
		h, err := c.readSegment(c.walPath(id), id)
		if err != nil {
			return 0, err
		}
		if h.first != next || id == m.Tail && h.first != m.TailFirst {
			return 0, errors.New("missing Geo WAL segment boundary")
		}
		next, err = c.walkSegment(h, id == m.Tail, visit)
		if err != nil {
			return 0, err
		}
	}
	return next - 1, nil
}

func (c *chunkDisk) validateWAL(visit replayVisitor) (uint64, error) {
	if !c.catalog.WALActive {
		return max(c.maxPersisted, c.catalog.Prefix), nil
	}
	last, err := c.walkWAL(func(n uint64, r Record) error { return c.recoverWAL(n, r, visit) })
	if err == nil && last < c.maxPersisted {
		return 0, errors.New("published Geo row beyond continuous WAL")
	}
	return last, err
}
