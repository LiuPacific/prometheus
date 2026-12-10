// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"errors"
	"sort"
	"time"
)

// flushMemoryParts consumes immutable parts without sorting their rows again.
// The Store retains the parts, their shared pages and the worker reservation
// until this call returns. A completed output is visible only after the latest
// catalog has atomically incorporated every part in this publication.
func (c *chunkDisk) flushMemoryParts(parts []*memoryPart, current int64) error {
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
	var outputs []chunkPart
	var inputs []memoryDiskWindow
	for len(windows) > 0 {
		window := parts[windows[0].part].windows[windows[0].at].window
		for len(windows) > 0 && parts[windows[0].part].windows[windows[0].at].window == window {
			cursor := windows[0]
			part := parts[cursor.part]
			span := part.windows[cursor.at]
			inputs = append(inputs, memoryDiskWindow{part: part, window: span,
				order: orders[cursor.part][span.start:span.end], offsets: make([]uint64, span.end-span.start)})
			windows[0].at++
			if windows[0].at == len(part.windows) {
				windows[0] = windows[len(windows)-1]
				windows = windows[:len(windows)-1]
			}
			if len(windows) > 0 {
				memoryHeapDown(windows, 0, lessWindow)
			}
		}
		out, err := retryPartBuild(func() (chunkPart, error) {
			return c.writeMemoryWindow(inputs, window, current)
		})
		if err != nil {
			return err
		}
		outputs = append(outputs, out)
		clear(inputs)
		inputs = inputs[:0]
	}
	if len(outputs) == 0 {
		return nil
	}
	return c.publishBuiltParts(outputs, func(visit func(uint64) error) error {
		for _, part := range parts {
			if part == nil {
				continue
			}
			for _, row := range part.byLSN {
				if err := visit(part.lsn(row)); err != nil {
					return err
				}
			}
		}
		return nil
	})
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

// Merge both preordered indexes into one output for the entire window. Only
// dictionary offsets and O(number of parts) cursors are allocated; geometry
// stays in its shared immutable pages throughout encoding.
func (c *chunkDisk) writeMemoryWindow(inputs []memoryDiskWindow, window, current int64) (chunkPart, error) {
	w, err := c.newWriter()
	if err != nil {
		return chunkPart{}, err
	}
	defer w.abort()
	w.startNative(c, 0)
	encoded := time.Now()
	var previous string
	var label []byte
	var scratch memoryRecordScratch
	heap := make([]memoryMergeCursor, 0, len(inputs))
	for _, lsnOrder := range []bool{false, true} {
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
			x, y := left.metadata(i), right.metadata(j)
			return compareMemoryKeys(0, x.Series, x.Time, left.lsn(i), 0, y.Series, y.Time, right.lsn(j)) < 0
		}
		for i := len(heap)/2 - 1; i >= 0; i-- {
			memoryHeapDown(heap, i, less)
		}
		for len(heap) > 0 {
			cursor := heap[0]
			input := &inputs[cursor.part]
			part := input.part
			i := index(cursor)
			if lsnOrder {
				r := part.recordInto(i, &scratch)
				if err := w.appendResident(part.lsn(i), r, input.offsets[i-input.window.start]); err != nil {
					return chunkPart{}, err
				}
			} else {
				r := part.metadata(i)
				if label == nil || r.Series != previous {
					previous = r.Series
					label = []byte(r.Series)
				}
				if err := w.key(chunkKey{label, r.Time, part.lsn(i)}); err != nil {
					return chunkPart{}, err
				}
				input.offsets[i-input.window.start] = w.dictPos
			}
			heap[0].at++
			if heap[0].at == input.window.end-input.window.start {
				heap[0] = heap[len(heap)-1]
				heap = heap[:len(heap)-1]
			}
			if len(heap) > 0 {
				memoryHeapDown(heap, 0, less)
			}
		}
	}
	c.metrics.observeStorageStage("flush", "encode", encoded)
	kind := "small"
	if window < current {
		kind = "delta"
	}
	return c.finishPart(w, window, kind, func(*mappedChunk) error { return nil })
}
