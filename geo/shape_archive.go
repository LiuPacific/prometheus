// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"encoding/binary"
	"slices"
)

// Shapes in the optional covering index retain native coordinates rather
// than query results. A row is either complete (topology and both axes)
// or a locator only. The caller holds the archive read lease while copying.
func (b *seriesBuilder) shapeColumns(m *memberColumns) (x, y []byte) {
	x, y = nativeVectorBytes(m.x), nativeVectorBytes(m.y)
	if m.len() < 4 || m.len() > seriesValueWords || binary.NativeEndian.Uint16([]byte{1, 0}) != 1 {
		return x, y
	}
	if b.paths == nil {
		b.paths = new([2][seriesValueWords*8 + 1]byte)
	}
	if packed, ok := decimalDeltas(b.paths[0][:0], x); ok {
		x = packed
	}
	if packed, ok := decimalDeltas(b.paths[1][:0], y); ok {
		y = packed
	}
	return x, y
}

// The two words store the vertex count and byte lengths of the three
// slices. An axis shorter than eight bytes per vertex is delta encoded.
func packSeriesShape(dst []uint64, form *topology, n int, x, y []byte) {
	dst[0] = uint64(n) | uint64(len(form.data))<<32
	dst[1] = uint64(len(x)) | uint64(len(y))<<32
	body := nativeVectorBytes(dst[2:])
	body = body[copy(body, form.data):]
	body = body[copy(body, x):]
	copy(body, y)
}

func (it *ObservationIterator) readSeriesShape(t *numericSeries, data []uint64) (*nativeObservation, error) {
	n, length := int(uint32(data[0])), int(data[0]>>32)
	nx, ny := int(uint32(data[1])), int(data[1]>>32)
	body := nativeVectorBytes(data[2:])
	if n > seriesValueWords || length+nx+ny > len(body) {
		return nil, errColumnPage
	}
	q := it.query
	if err := spend(&q.left.MaxMembers, uint64(n), "geometry vertices"); err != nil {
		return nil, err
	}
	var buf *seriesScanBuffer
	if it.lookup != nil && length <= len(it.lookup.scan.offsets) {
		buf = it.scanBuffer(t, true)
	}
	charge := len(t.crs)
	if buf == nil {
		charge += 512 + length + 16*n
	} else if n > len(buf.x) {
		charge += 16 * n
	}
	if err := q.reserveRead(uint64(charge)); err != nil {
		return nil, err
	}

	var o *nativeObservation
	if buf != nil {
		o = &buf.row
		buf.shape = topology{kind: t.shape, data: buf.offsets[:length:length]}
		copy(buf.shape.data, body)
		buf.columns = memberColumns{shape: &buf.shape}
		if n <= len(buf.x) {
			buf.columns.x, buf.columns.y = buf.x[:n:n], buf.y[:n:n]
		} else {
			if cap(it.lookup.axis) < 2*n {
				it.lookup.axis = make([]float64, 2*n)
			}
			buf.columns.x, buf.columns.y = it.lookup.axis[:n:n], it.lookup.axis[n:2*n:2*n]
		}
		*o = nativeObservation{columns: &buf.columns}
	} else {
		coords := make([]float64, 2*n)
		o = &nativeObservation{columns: &memberColumns{shape: &topology{kind: t.shape, data: slices.Clone(body[:length])}, x: coords[:n:n], y: coords[n:]}}
	}
	if !o.columns.shape.valid(n) {
		return nil, errColumnPage
	}
	body = body[length:]
	if err := unpackShapeAxis(o.columns.x, body[:nx]); err != nil {
		return nil, err
	}
	if err := unpackShapeAxis(o.columns.y, body[nx:nx+ny]); err != nil {
		return nil, err
	}
	return o, nil
}

func unpackShapeAxis(dst []float64, src []byte) error {
	raw := nativeVectorBytes(dst)
	if len(src) == len(raw) {
		copy(raw, src)
		return nil
	}
	_, err := readDecimalDeltas(raw, src, len(raw), false)
	return err
}
