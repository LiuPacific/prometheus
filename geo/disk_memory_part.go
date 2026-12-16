// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"cmp"
	"errors"
	"slices"
	"sort"
	"time"
)

// The visitor borrows both indexes and the offset buffers for one window.
func (c *chunkDisk) walkMemoryWindows(parts []*memoryPart, visit func([]memoryDiskWindow, int64) error) error {
	if len(parts) == 0 {
		return nil
	}
	if err := c.canBuildParts(); err != nil {
		return err
	}
	indexed := time.Now()
	orders := make([][]int, len(parts))
	var windows []memoryMergeCursor
	for i, part := range parts {
		if part.count() == 0 {
			continue
		}
		// Partition the already ordered LSN index once. Scanning the complete
		// index separately for every window would become quadratic for backfill.
		order, err := memoryWindowLSNs(part)
		if err != nil {
			return err
		}
		orders[i] = order
		windows = append(windows, memoryMergeCursor{part: i})
	}
	lessWindow := func(a, b memoryMergeCursor) bool {
		return parts[a.part].windows[a.at].window < parts[b.part].windows[b.at].window
	}
	for i := len(windows)/2 - 1; i >= 0; i-- {
		memoryHeapDown(windows, i, lessWindow)
	}
	c.metrics.observeStorageStage("flush", "partition", indexed)
	var inputs []memoryDiskWindow
	for len(windows) > 0 {
		window := parts[windows[0].part].windows[windows[0].at].window
		for len(windows) > 0 && parts[windows[0].part].windows[windows[0].at].window == window {
			cursor := windows[0]
			part := parts[cursor.part]
			span := part.windows[cursor.at]
			inputs = append(inputs, memoryDiskWindow{
				part: part, window: span,
				order: orders[cursor.part][span.start:span.end], offsets: make([]uint64, span.end-span.start),
			})
			windows[0].at++
			if windows[0].at == len(part.windows) {
				windows[0] = windows[len(windows)-1]
				windows = windows[:len(windows)-1]
			}
			if len(windows) > 0 {
				memoryHeapDown(windows, 0, lessWindow)
			}
		}
		if err := visit(inputs, window); err != nil {
			return err
		}
		clear(inputs)
		inputs = inputs[:0]
	}
	return nil
}

func memoryWindowLSNs(part *memoryPart) ([]int, error) {
	if len(part.byLSN) != part.count() || len(part.windows) == 0 {
		return nil, errors.New("incomplete memory part indexes")
	}
	if len(part.windows) == 1 {
		return part.byLSN, nil
	}
	ordered := make([]int, part.count())
	positions := make([]int, len(part.windows))
	for i, window := range part.windows {
		positions[i] = window.start
	}
	for _, row := range part.byLSN {
		window := sort.Search(len(part.windows), func(i int) bool { return part.windows[i].end > row })
		if window == len(part.windows) || row < part.windows[window].start || positions[window] >= part.windows[window].end {
			return nil, errors.New("invalid memory part window index")
		}
		ordered[positions[window]] = row
		positions[window]++
	}
	return ordered, nil
}

type memoryDiskWindow struct {
	part    *memoryPart
	window  memoryPartWindow
	order   []int
	offsets []uint64
}

func (c *chunkDisk) encodeMemoryWindow(w *chunkWriter, inputs []memoryDiskWindow, expected []uint64) error {
	w.startNative(c, 0)
	encoded := time.Now()
	at := 0
	var previous string
	var label []byte
	var scratch memoryRecordScratch
	heap := make([]memoryMergeCursor, 0, len(inputs))
	for _, lsnOrder := range []bool{false, true} {
		if lsnOrder && w.packed != nil {
			if err := w.out[3].Flush(); err != nil {
				return err
			}
			dict := w.packed[packedSeries]
			w.packed[packedData].start = dict.start + dict.size
		}
		heap = heap[:0]
		for i := range inputs {
			heap = append(heap, memoryMergeCursor{part: i})
		}
		index := func(cursor memoryMergeCursor) int {
			input := &inputs[cursor.part]
			if lsnOrder {
				return input.order[cursor.at]
			}
			return input.window.start + cursor.at
		}
		less := func(a, b memoryMergeCursor) bool {
			left, right := inputs[a.part].part, inputs[b.part].part
			i, j := index(a), index(b)
			if lsnOrder {
				return left.lsn(i) < right.lsn(j)
			}
			return compareSingleWindow(&left.rows[i], &right.rows[j]) < 0
		}
		// A group occupies one interval in the log. Whole, disjoint
		// intervals can be emitted in order with no per-row heap work.
		// Age/size based merging can interleave LSNs, so prove it first.
		disjoint := lsnOrder
		if lsnOrder {
			slices.SortFunc(heap, func(a, b memoryMergeCursor) int {
				return cmp.Compare(inputs[a.part].part.lsn(index(a)), inputs[b.part].part.lsn(index(b)))
			})
			for i := 1; i < len(heap); i++ {
				prev, next := &inputs[heap[i-1].part], &inputs[heap[i].part]
				if prev.part.lsn(prev.order[len(prev.order)-1]) >= next.part.lsn(next.order[0]) {
					disjoint = false
					break
				}
			}
			// Even when intervals overlap, the sorted cursors form a heap.
		} else {
			for i := len(heap)/2 - 1; i >= 0; i-- {
				memoryHeapDown(heap, i, less)
			}
		}
		for len(heap) > 0 {
			cursor := heap[0]
			input := &inputs[cursor.part]
			part := input.part
			i := index(cursor)
			if lsnOrder {
				var r Record
				row := &part.rows[i]
				if c := w.native.columns; c != nil && len(row.page.x) != 0 {
					// Keep the original sparse columns even if this window or LSN
					// ordering selects only part of the request's Point page.
					if c.points == nil {
						c.points = make([]nativeObservation, cap(c.rows))
					}
					r = part.metadata(i)
					r.native = &c.points[len(c.rows)]
					*r.native = nativeObservation{pointPage: row.page, pointSlot: row.slot, wireFieldsBytes: row.wireFields}
				} else {
					r = part.recordInto(i, &scratch)
				}
				if expected != nil {
					expected[at] = part.lsn(i)
					at++
				}
				if err := w.appendResident(part.lsn(i), r, input.offsets[i-input.window.start]); err != nil {
					return err
				}
			} else {
				row := &part.rows[i]
				if label == nil || row.index.name != previous {
					previous = row.index.name
					label = []byte(previous)
				}
				if err := w.key(chunkKey{label, row.time, row.sequence}); err != nil {
					return err
				}
				input.offsets[i-input.window.start] = w.dictPos
			}
			heap[0].at++
			if heap[0].at == input.window.end-input.window.start {
				if disjoint {
					heap = heap[1:]
					continue
				}
				heap[0] = heap[len(heap)-1]
				heap = heap[:len(heap)-1]
			}
			if !disjoint && len(heap) > 1 {
				memoryHeapDown(heap, 0, less)
			}
		}
	}
	c.metrics.observeStorageStage("flush", "encode", encoded)
	return nil
}
