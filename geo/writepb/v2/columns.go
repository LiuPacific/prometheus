// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

// Package v2 describes the column-oriented Geo Remote Write request.
package v2

const (
	// MessageName identifies the v2 request in the protobuf media type.
	MessageName = "geoprometheus.write.v2.Request"
	// ContentType is the Content-Type of a Geo v2 write using Content-Encoding snappy.
	ContentType = "application/x-protobuf;proto=" + MessageName
)

// Numbers constructs a dense numeric column. The caller must keep values
// immutable until the request has been serialized.
func Numbers(name string, values []float64) *Column {
	return &Column{Name: name, Kind: Kind_NUMBER, Count: uint32(len(values)), Numbers: values}
}

// Strings constructs a dense string column. An empty string is a present value.
func Strings(name string, values []string) *Column {
	size := 0
	for _, s := range values {
		size += len(s)
	}
	c := &Column{
		Name: name, Kind: Kind_STRING, Count: uint32(len(values)),
		ByteOffsets: make([]uint32, len(values)+1), Text: make([]byte, 0, size),
	}
	for i, s := range values {
		c.Text = append(c.Text, s...)
		c.ByteOffsets[i+1] = uint32(len(c.Text))
	}
	return c
}

// At assigns the existing values to strictly increasing zero-based positions
// in a logical column of the given length. It mutates and returns c, choosing
// the smaller of a bitmap and fixed-width indices. Caller-supplied positions
// must remain immutable until the request has been serialized.
func (c *Column) At(length int, positions []uint32) *Column {
	c.Encoding, c.Positions, c.Bitmap = Encoding_POSITIONS, positions, nil
	// Leave malformed input in explicit form so it cannot silently become a
	// different set of values through duplicate bits or an out-of-bounds write.
	if length < 0 || uint64(len(positions)) != uint64(c.Count) {
		return c
	}
	for i, p := range positions {
		if uint64(p) >= uint64(length) || i > 0 && p <= positions[i-1] {
			return c
		}
	}
	if len(positions) == 0 || len(positions) == length {
		c.Encoding, c.Positions = Encoding_DENSE, nil
		return c
	}
	n := (uint64(length) + 7) / 8
	if 4*uint64(len(positions)) < n {
		return c
	}
	c.Encoding, c.Positions, c.Bitmap = Encoding_BITMAP, nil, make([]byte, n)
	for _, p := range positions {
		c.Bitmap[p/8] |= 1 << (p % 8)
	}
	return c
}
