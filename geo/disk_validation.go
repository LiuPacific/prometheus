// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"errors"
	"runtime"
	"strconv"
	"strings"
	"unsafe"
)

// Disk validation may overlap across parts, but claims on the global LSN
// bitmap, series definitions and summaries are always applied in catalog
// order. A row borrows its label from the part's mapped dictionary. The
// coordinator owns that mapping until it has consumed the final page.
type validatedRow struct {
	lsn, id uint64
	at      int64
	series  string
}

type partValidation struct {
	buffer []validatedRow
	ready  chan []validatedRow
	stop   chan struct{}
	part   *mappedChunk
	id     uint64
	err    error
}

// One flush workspace is reserved by openGeoDisk. Never let speculative
// readers take the headroom needed to rebuild the entire series dictionary.
func (c *chunkDisk) validationWorkers(o StoreOptions) int {
	if c.catalog.Count < 2 || c.workBytes < 1<<20 {
		return 1
	}
	b := c.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	spare := min(b.free()-b.accounts[metadataStage].left(), b.accounts[workStage].left())
	workers := min(o.BackgroundConcurrency, runtime.GOMAXPROCS(0), (o.FlushOpenFiles-8)/2,
		int(c.catalog.Count), 1+max(0, spare)/c.workBytes)
	if workers <= 1 {
		return 1
	}
	b.promise(workStage, (workers-1)*c.workBytes)
	b.commit(workStage)
	return workers
}

type recoveryVisit func(n uint64, r Record, fileID uint64) error

func (c *chunkDisk) checkParts(o StoreOptions, visit recoveryVisit) error {
	workers := c.validationWorkers(o)
	var jobs []partValidation
	if workers > 1 {
		defer c.budget.releaseWork((workers - 1) * c.workBytes)
		jobs = make([]partValidation, workers)
		defer func() {
			for i := range jobs {
				_ = jobs[i].finish(nil)
				jobs[i].chargeRows(c.budget, 0)
				jobs[i].buffer = nil
			}
		}()
	}
	next := 0
	for p, err := range c.catalog.parts(byLSN, nil) {
		if err != nil {
			return err
		}
		id, err := strconv.ParseUint(strings.TrimPrefix(p.Name, "chunk-"), 10, 32)
		if err != nil || p.Name != "chunk-"+strconv.FormatUint(id, 10) {
			return errors.New("invalid Geo chunk file name")
		}
		if workers == 1 {
			v, err := mapChunk(c.partDir(p), p)
			if err != nil {
				return err
			}
			err = v.check(func(n uint64, r Record, _ uint64) error { return visit(n, r, id+1) })
			v.close()
			if err != nil {
				return err
			}
			continue
		}
		j := &jobs[next]
		if err := j.finish(visit); err != nil {
			return err
		}
		j.reserveRows(c, p.Count)
		j.ready = make(chan []validatedRow)
		j.stop = make(chan struct{})
		j.id = id + 1
		go j.validate(c.partDir(p), p)
		next = (next + 1) % workers
	}
	for i := range jobs {
		if err := jobs[(next+i)%workers].finish(visit); err != nil {
			return err
		}
	}
	return nil
}

// A ready checker may look ahead by up to a third of its own slot.
// A larger part cycles through two disjoint pages in that same space.
// During growth even the old and new directories together leave at
// least one third of the slot for column decoding and file bookkeeping.
func (j *partValidation) reserveRows(c *chunkDisk, count uint64) {
	const rowBytes = int(unsafe.Sizeof(validatedRow{}))
	limit := c.workBytes / 3 / rowBytes
	want := int(min(count, uint64(limit)))
	if want <= len(j.buffer) {
		return
	}
	want = min(limit, max(want, 2*len(j.buffer)))
	j.chargeRows(c.budget, want)
	j.buffer = make([]validatedRow, want)
}

func (j *partValidation) chargeRows(b *ledger, count int) {
	change := (count - len(j.buffer)) * int(unsafe.Sizeof(validatedRow{}))
	if change == 0 {
		return
	}
	b.mu.Lock()
	b.useWork(change)
	b.commit(workStage)
	b.mu.Unlock()
}

func (j *partValidation) validate(dir string, p chunkPart) {
	defer close(j.ready)
	j.part, j.err = mapChunk(dir, p)
	if j.err != nil {
		return
	}
	// An unbuffered send transfers one page. Receiving the next one proves
	// that the consumer has finished using the preceding page.
	width := len(j.buffer)
	if p.Count > uint64(width) {
		width /= 2
	}
	index := 0
	rows := j.buffer[:0:width]
	send := func() error {
		select {
		case j.ready <- rows:
			if width < len(j.buffer) {
				index = width - index
			}
			rows = j.buffer[index : index : index+width]
			return nil
		case <-j.stop:
			return errors.New("cancelled Geo validation")
		}
	}
	j.err = j.part.check(func(n uint64, r Record, _ uint64) error {
		rows = append(rows, validatedRow{lsn: n, id: r.SeriesID, at: r.Time, series: r.Series})
		if len(rows) == cap(rows) {
			return send()
		}
		return nil
	})
	if j.err == nil && len(rows) > 0 {
		j.err = send()
	}
}

// A nil visitor cancels a later reader after another part failed. Drain to
// completion in all cases before unmapping the index or releasing workspace.
func (j *partValidation) finish(visit recoveryVisit) error {
	if j.ready == nil {
		return nil
	}
	if visit == nil {
		close(j.stop)
	}
	var err error
	for rows := range j.ready {
		if visit == nil || err != nil {
			continue
		}
		for _, row := range rows {
			r := Record{SeriesID: row.id, Time: row.at, Series: row.series}
			if err = visit(row.lsn, r, j.id); err != nil {
				close(j.stop)
				break
			}
		}
	}
	j.ready = nil
	if j.part != nil {
		clear(j.buffer)
		j.part.close()
		j.part = nil
	}
	if err != nil {
		return err
	}
	return j.err
}
