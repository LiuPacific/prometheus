// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bufio"
	"errors"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"time"

	"github.com/prometheus/prometheus/tsdb/fileutil"
)

// Fixed-size runs keep both coordinate columns sequential and addressable.
// Only the final run may be short. Each run has its own checksum.
const (
	pointRun       = 256
	pointPageBytes = 16*pointRun + 4
)

type pointColumnWriter struct {
	file  *os.File
	out   *bufio.Writer
	count uint64
	x, y  [pointRun * 8]byte
}

func (p *pointColumnWriter) add(path string, x, y float64) (uint64, error) {
	if p.file == nil {
		f, err := os.Create(filepath.Join(path, "points.xy"))
		if err != nil {
			return 0, err
		}
		p.file = f
		p.out = bufio.NewWriterSize(f, 16<<10)
	}
	slot := p.count
	off := int(slot%pointRun) * 8
	little.PutUint64(p.x[off:], math.Float64bits(x))
	little.PutUint64(p.y[off:], math.Float64bits(y))
	p.count++
	if p.count%pointRun == 0 {
		return slot, p.writeRun(pointRun)
	}
	return slot, nil
}

func (p *pointColumnWriter) writeRun(n int) error {
	x, y := p.x[:8*n], p.y[:8*n]
	if _, err := p.out.Write(x); err != nil {
		return err
	}
	if _, err := p.out.Write(y); err != nil {
		return err
	}
	var crc [4]byte
	little.PutUint32(crc[:], crc32.Update(crc32.Checksum(x, checksums), checksums, y))
	_, err := p.out.Write(crc[:])
	return err
}

func (p *pointColumnWriter) finish() error {
	return p.finishMeasured(nil)
}

func (p *pointColumnWriter) finishMeasured(observe func(string, time.Duration)) error {
	if p.file == nil {
		return nil
	}
	encoded := time.Now()
	var err error
	if n := int(p.count % pointRun); n != 0 {
		err = p.writeRun(n)
	}
	err = errors.Join(err, p.out.Flush())
	if observe != nil {
		observe("encode", time.Since(encoded))
	}
	synced := time.Now()
	err = errors.Join(err, p.file.Sync())
	if observe != nil {
		observe("fsync", time.Since(synced))
	}
	err = errors.Join(err, p.file.Close())
	p.file = nil
	return err
}

type pointColumnView struct {
	file    *fileutil.MmapFile
	checked uint64 // One-based page ID.
}

func (v *mappedChunk) pointCoordinates(payload []byte) (float64, float64, partCursor, error) {
	b := partCursor(payload)
	slot, err := b.num()
	if err != nil {
		return 0, 0, nil, err
	}
	p := &v.points
	if p.file == nil {
		p.file, err = fileutil.OpenMmapFile(filepath.Join(v.dir, "points.xy"))
		if err != nil {
			return 0, 0, nil, err
		}
	}
	data := p.file.Bytes()
	page := slot / pointRun
	if page > uint64(len(data)/pointPageBytes) {
		return 0, 0, nil, errNativePart
	}
	start := int(page) * pointPageBytes
	raw := data[start : start+min(len(data)-start, pointPageBytes)]
	if len(raw) < 20 || (len(raw)-4)%16 != 0 {
		return 0, 0, nil, errNativePart
	}
	count := (len(raw) - 4) / 16
	row := int(slot % pointRun)
	if row >= count {
		return 0, 0, nil, errNativePart
	}
	if p.checked != page+1 {
		if crc32.Checksum(raw[:len(raw)-4], checksums) != little.Uint32(raw[len(raw)-4:]) {
			return 0, 0, nil, errNativePart
		}
		p.checked = page + 1
	}
	return math.Float64frombits(little.Uint64(raw[row*8:])), math.Float64frombits(little.Uint64(raw[(count+row)*8:])), b, nil
}
