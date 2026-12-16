// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bytes"
	"errors"
	"fmt"
	"hash/crc32"
	"slices"
	"unsafe"

	v2 "github.com/prometheus/prometheus/geo/writepb/v2"
)

// Geometry tags are identical in the write protocol, WAL and row index.
// Point has a scalar or page slot. All other kinds have coordinate columns.
// Only MultiPoint has per-member attributes.
const (
	polygonBody      = byte(v2.Geometry_POLYGON)
	multiPolygonBody = byte(v2.Geometry_MULTIPOLYGON)
	lineBody         = byte(v2.Geometry_LINESTRING)
	multiLineBody    = byte(v2.Geometry_MULTILINESTRING)
)

var (
	geometryNames   = [...]string{"", "Point", "MultiPoint", "Polygon", "MultiPolygon", "LineString", "MultiLineString"}
	geometryConfigs = [...]string{"", "point", "multipoint", "polygon", "multipolygon", "linestring", "multilinestring"}
)

func schemaKind(name string) byte {
	for i, s := range geometryConfigs[1:] {
		if s == name {
			return byte(i + 1)
		}
	}
	return 0
}

func isArea(kind byte) bool { return kind == polygonBody || kind == multiPolygonBody }
func isLine(kind byte) bool { return kind == lineBody || kind == multiLineBody }

func (o *nativeObservation) bodyKind() byte {
	if o.columns == nil {
		return pointBody
	}
	if o.columns.shape == nil {
		return scanBody
	}
	return o.columns.shape.kind
}

func (o *nativeObservation) topology() *topology {
	if o.columns == nil {
		return nil
	}
	return o.columns.shape
}

// A topology is local to exactly one observation. Store little-endian fixed32
// offsets in memory too: comparison with a cold record needs no decode buffer.
// Lines have L, vertex[L+1]. Areas have P, R, ring[P+1], vertex[R+1].
type topology struct {
	kind byte
	data []byte
}

func (t *topology) clone() *topology {
	if t == nil {
		return nil
	}
	return &topology{kind: t.kind, data: slices.Clone(t.data)}
}

func (t *topology) resident() int {
	if t == nil {
		return 0
	}
	return int(unsafe.Sizeof(*t)) + cap(t.data)
}

func (t *topology) residentSize() int { return int(unsafe.Sizeof(*t)) + len(t.data) }

func sameTopology(a, b *topology) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.kind == b.kind && bytes.Equal(a.data, b.data)
}

// Slices borrow the checked, immutable offset tables. A ring range is absent
// for lines. Vertex offsets delimit either lines or rings, never both.
func (t *topology) offsets() (rings, vertices memberOffsets) {
	if isLine(t.kind) {
		return nil, t.data[4:]
	}
	end := 12 + 4*int(little.Uint32(t.data))
	return t.data[8:end], t.data[end:]
}

func (p memberOffsets) parts() int { return len(p)/4 - 1 }

func (p memberOffsets) valid(end, minimum int) bool {
	if len(p) < 4 || len(p)%4 != 0 || p.at(0) != 0 || end < 0 {
		return false
	}
	prev := 0
	for i := range p.parts() {
		// Reject out-of-range uint32 values before subtracting on 32-bit hosts.
		next := p.at(i + 1)
		if next < prev || next > end || next-prev < minimum {
			return false
		}
		prev = next
	}
	return prev == end
}

// Check all sizes against the actual extent before exposing any offsets.
func (t *topology) valid(n int) bool {
	if len(t.data) < 8 {
		return false
	}
	count := int64(little.Uint32(t.data))
	switch {
	case isLine(t.kind):
		if int64(len(t.data)) != 4*(count+2) || t.kind == lineBody && count != 1 {
			return false
		}
		_, vertices := t.offsets()
		return vertices.valid(n, 2)
	case isArea(t.kind):
		r := int64(little.Uint32(t.data[4:]))
		if int64(len(t.data)) != 4*(count+r+4) || t.kind == polygonBody && count != 1 {
			return false
		}
		rings, vertices := t.offsets()
		return rings.valid(int(r), 1) && vertices.valid(n, 4)
	}
	return false
}

func checkOffsets(name string, offsets []uint32, parts, end, minimum int) error {
	if len(offsets) != parts+1 || offsets[0] != 0 || int(offsets[parts]) != end {
		return fmt.Errorf("invalid %s: expected %d offsets from 0 to %d", name, parts+1, end)
	}
	for i, hi := range offsets[1:] {
		if hi < offsets[i] || int(hi-offsets[i]) < minimum {
			return fmt.Errorf("invalid %s interval %d: need at least %d entries", name, i, minimum)
		}
	}
	return nil
}

func validateShapeOffsets(b *v2.Batch, n, m int) error {
	if len(b.PointAttrs) != 0 || len(b.Offsets) != 0 {
		return errors.New("lines and areas do not accept point attributes or MultiPoint offsets")
	}
	parts := len(b.VertexOffsets) - 1
	if parts < 0 {
		return errors.New("missing vertex_offsets")
	}
	if isLine(byte(b.Geometry)) {
		if len(b.PolygonOffsets)+len(b.RingOffsets) > 0 {
			return errors.New("lines do not accept polygon or ring offsets")
		}
		if b.Geometry == v2.Geometry_LINESTRING {
			if len(b.LineOffsets) > 0 || parts != n {
				return errors.New("expected one line per LineString and no line_offsets")
			}
		} else if err := checkOffsets("line_offsets", b.LineOffsets, n, parts, 0); err != nil {
			return err
		}
		return checkOffsets("vertex_offsets", b.VertexOffsets, parts, m, 2)
	}
	if len(b.LineOffsets) > 0 || len(b.RingOffsets) == 0 {
		return errors.New("areas require ring_offsets and no line_offsets")
	}
	if err := checkOffsets("polygon_offsets", b.PolygonOffsets, n, len(b.RingOffsets)-1, 0); err != nil {
		return err
	}
	if b.Geometry == v2.Geometry_POLYGON {
		for i, x := range b.PolygonOffsets {
			if int(x) != i {
				return errors.New("expected one polygon per Polygon")
			}
		}
	}
	if err := checkOffsets("ring_offsets", b.RingOffsets, len(b.RingOffsets)-1, parts, 1); err != nil {
		return err
	}
	return checkOffsets("vertex_offsets", b.VertexOffsets, parts, m, 4)
}

func appendOffsets(buf []byte, offsets []uint32) []byte {
	for _, v := range offsets {
		buf = little.AppendUint32(buf, v-offsets[0])
	}
	return buf
}

// Split a checked batch without retaining other observations' coordinates.
func (p packedScan) decodeShape(b *v2.Batch, i int, opts *ReceiverOptions, reserve nativeReservation, work *shapeWork) (*memberColumns, error) {
	kind := byte(b.Geometry)
	var rings []uint32
	first, last := i, i+1
	switch {
	case isArea(kind):
		rings = b.RingOffsets[b.PolygonOffsets[i] : b.PolygonOffsets[i+1]+1]
		first, last = int(rings[0]), int(rings[len(rings)-1])
	case kind == multiLineBody:
		first, last = int(b.LineOffsets[i]), int(b.LineOffsets[i+1])
	}
	vertices := b.VertexOffsets[first : last+1]
	lo, hi := int(vertices[0]), int(vertices[len(vertices)-1])
	words := 1 + len(vertices)
	if rings != nil {
		words += 1 + len(rings)
	}
	if hi-lo > opts.MaxMembers {
		return nil, fmt.Errorf("%d vertices exceed max_members %d: %w", hi-lo, opts.MaxMembers, ErrTooLarge)
	}
	if 16*(hi-lo)+4*words > opts.MaxObservationBytes {
		return nil, fmt.Errorf("coordinates and offsets exceed max_observation_bytes %d: %w", opts.MaxObservationBytes, ErrTooLarge)
	}
	if err := reserve.take(int(unsafe.Sizeof(topology{})+unsafe.Sizeof(memberColumns{})) + 16*(hi-lo) + 4*words); err != nil {
		return nil, err
	}
	t := &topology{kind: kind, data: make([]byte, 0, 4*words)}
	if rings != nil {
		t.data = little.AppendUint32(t.data, uint32(len(rings)-1))
	}
	t.data = little.AppendUint32(t.data, uint32(len(vertices)-1))
	if rings != nil {
		t.data = appendOffsets(t.data, rings)
	}
	t.data = appendOffsets(t.data, vertices)
	m, err := p.members(b, lo, hi)
	if err != nil {
		return nil, err
	}
	m.shape = t
	if err := m.validateShape(work, reserve); err != nil {
		return nil, err
	}
	return m, nil
}

// CP32 pages with at least one line or area carry a row directory and
// an independently checksummed topology block before the value columns.
type topologyBlock struct {
	offsets memberOffsets
	data    []byte
}

func (p topologyBlock) row(i int) []byte {
	if p.offsets == nil {
		return nil
	}
	return p.data[p.offsets.at(i):p.offsets.at(i+1)]
}

func readTopologyBlock(rest []byte, n int, present byte) (topologyBlock, []byte, error) {
	var p topologyBlock
	if present == 0 {
		return p, rest, nil
	}
	if present != 1 || n <= 0 || n > len(rest)/4-2 {
		return p, nil, errColumnPage
	}
	start := 4 * (n + 1)
	offsets := memberOffsets(rest[:start])
	length := offsets.at(n)
	if length <= 0 || length > len(rest)-start-4 || !offsets.valid(length, 0) {
		return p, nil, errColumnPage
	}
	end := start + length
	if crc32.Checksum(rest[:end], checksums) != little.Uint32(rest[end:]) {
		return p, nil, errColumnPage
	}
	p.offsets, p.data = offsets, rest[start:end]
	return p, rest[end+4:], nil
}

func (e *columnEncoder) writeTopology() {
	e.begin(true, true)
	var end uint32
	e.word(0)
	for _, row := range e.plan.rows {
		if t := row.native.topology(); t != nil {
			end += uint32(len(t.data))
		}
		e.word(end)
	}
	for _, row := range e.plan.rows {
		if t := row.native.topology(); t != nil {
			e.bytes(t.data)
		}
	}
	e.finishChecksum()
}
