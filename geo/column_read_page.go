// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import "math"

// One reusable output page for a sequential scan of the durable archive.
// The builder pays for this block in its workspace and consumes the entire
// page before advancing. Nothing in the returned rows may escape that turn.
// The ordinary decoder still checks every extent, logical limit and value.
type columnReadPage struct {
	q       Query
	used    int
	scans   bool
	rows    [maxDiskPageRows]Record
	bodies  [maxDiskPageRows]nativeObservation
	points  [maxDiskPageRows]nativeAttr
	members [maxDiskPageRows]memberColumns
	attrs   [maxDiskPageRows]memoryAttributeColumn
	x, y    [scanPageMembers]float64
	numbers [scanPageMembers]uint64
}

func (p *columnReadPage) decode(raw []byte, limits QueryLimits) ([]Record, error) {
	// Drop overflow columns, names and text even when the preceding page
	// hit its memory limit halfway through. Dense scalars are overwritten.
	clear(p.rows[:p.used])
	clear(p.bodies[:p.used])
	clear(p.points[:p.used])
	if p.scans {
		clear(p.members[:p.used])
		clear(p.attrs[:p.used])
	}
	p.used, p.scans = 0, false
	p.q.left, p.q.memoryLeft = limits, limits.MaxBytes
	p.q.readBuffers, p.q.columnStats = 0, columnReadStats{}
	return readColumnSlice(raw, 0, math.MaxInt, columnReader{page: p, q: &p.q})
}

func (p *columnReadPage) initRow(r *Record, i int, scan bool, count int) {
	o := &p.bodies[i]
	r.native = o
	if !scan {
		o.point.attrs = p.points[i : i : i+1]
		return
	}
	p.scans = true
	o.scan = true
	o.columns = &p.members[i]
	o.columns.count = uint32(count)
	o.columns.attrs = p.attrs[i : i : i+1]
}
