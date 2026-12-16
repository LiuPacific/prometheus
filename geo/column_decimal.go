// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"encoding/binary"
	"math"
)

// A decimal representation is optional. Every single value must round-trip
// bit for bit, including the sign of zero. Otherwise use the ordinary
// binary column. Keep the integer exactly representable as a float64 so the
// decoder needs only one division and a checked prefix sum.
const maxDecimal = 1 << 52

var decimalScales = [...]float64{1, 10, 100, 1000, 10000, 100000, 1e6, 1e7, 1e8, 1e9}

// Encode a scale index followed by signed varints of successive differences
// for immutable disk columns and numeric read pages. WAL framing is separate.
func decimalDeltas(dst, raw []byte) ([]byte, bool) {
	if len(raw) < 32 || len(raw)%8 != 0 {
		return dst, false
	}
	// A signed difference is at most 54 bits including its sign.
	if cap(dst) < len(raw)+1 {
		dst = make([]byte, 0, len(raw)+1)
	}
	// Prove the common int32 case with the same bitwise inverse as the
	// WAL. A wider exact value is possible only outside that range. The
	// fallback starts at the current scale, retaining the original rule
	// for unsuitable values late in a column.
	for id, scale := range decimalScales {
		dst = dst[:1]
		dst[0] = byte(id)
		var prev int64
		for pos := 0; pos < len(raw); pos += 8 {
			bits := little.Uint64(raw[pos:])
			v := int64(walInteger(bits, scale))
			if math.Float64bits(float64(v)/scale) != bits {
				if math.Abs(math.Float64frombits(bits)*scale) >= math.MaxInt32 {
					return wideDecimalDeltas(dst, raw, id)
				}
				if pos >= 128 {
					return dst, false
				}
				break
			}
			dst = appendDecimalStep(dst, v-prev)
			prev = v
			if pos+8 == len(raw) {
				return dst, len(dst) < len(raw)
			}
		}
	}
	return dst, false
}

func appendDecimalStep(dst []byte, d int64) []byte {
	if d >= -64 && d < 64 {
		return append(dst, byte(uint64(d<<1)^uint64(d>>63)))
	}
	return binary.AppendVarint(dst, d)
}

func wideDecimalDeltas(dst, raw []byte, first int) ([]byte, bool) {
	for id := first; id < len(decimalScales); id++ {
		scale := decimalScales[id]
		dst = dst[:1]
		dst[0] = byte(id)
		var prev int64
		for pos := 0; pos < len(raw); pos += 8 {
			bits := little.Uint64(raw[pos:])
			f := math.Float64frombits(bits)
			v := int64(math.RoundToEven(f * scale))
			if v < -maxDecimal || v > maxDecimal || math.Float64bits(float64(v)/scale) != bits {
				// Once an arbitrary binary value is seen well into a
				// column, avoid repeatedly scanning the entire prefix.
				if pos >= 128 {
					return dst, false
				}
				break
			}
			dst = appendDecimalStep(dst, v-prev)
			prev = v
			if pos+8 == len(raw) {
				return dst, len(dst) < len(raw)
			}
		}
	}
	return dst, false
}

func expandDecimalDeltas(src []byte, size int) ([]byte, error) {
	return readDecimalDeltas(nil, src, size, false)
}

// With verifyOnly, apply every checked prefix sum and reject trailing
// bytes just as for a materialized column. A bounded integer divided by
// any supported decimal scale is finite.
func readDecimalDeltas(dst, src []byte, size int, verifyOnly bool) ([]byte, error) {
	if size < 32 || size > 64<<10 || size%8 != 0 || len(src) < 1+size/8 || len(src) >= size || int(src[0]) >= len(decimalScales) {
		return nil, errColumnPage
	}
	scale := decimalScales[src[0]]
	src = src[1:]
	switch {
	case verifyOnly:
		dst = nil
	case dst == nil:
		dst = make([]byte, size)
	case len(dst) != size:
		return nil, errColumnPage
	}
	var value int64
	for pos := 0; pos < size; pos += 8 {
		if len(src) == 0 {
			return nil, errColumnPage
		}
		var delta int64
		if x := src[0]; x < 128 {
			delta = int64(x>>1) ^ -int64(x&1)
			src = src[1:]
		} else {
			d, n := binary.Varint(src)
			if n <= 0 || d < -2*maxDecimal || d > 2*maxDecimal || src[n-1] == 0 {
				return nil, errColumnPage
			}
			delta = d
			src = src[n:]
		}
		value += delta
		if value < -maxDecimal || value > maxDecimal {
			return nil, errColumnPage
		}
		if dst != nil {
			little.PutUint64(dst[pos:], math.Float64bits(float64(value)/scale))
		}
	}
	if len(src) != 0 {
		return nil, errColumnPage
	}
	return dst, nil
}
