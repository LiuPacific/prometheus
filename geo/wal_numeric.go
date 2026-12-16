// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"encoding/binary"
	"math"
	"math/bits"
)

// walInteger proposes an int32. Callers must verify the inverse operation
// bit for bit before using the candidate. Binary64 spacing is 1 around
// 1.5*2^52: addition rounds any in-range scaled value to the nearest
// integer, with its signed low 32 bits in the mantissa. Round the product
// separately. Overflow, NaN, and negative zero fail the inverse check.
func walInteger(src uint64, scale float64) int32 {
	const bias = 1.5 * (1 << 52)
	scaled := float64(math.Float64frombits(src) * scale)
	return int32(math.Float64bits(scaled + bias))
}

// A complete WAL frame already has space for every raw column. Quantize a
// numeric column only when *all* values have one exact signed representation.
// Indexed groups or a fixed stride let replay read a slice without inflating
// the whole column. The trailing scale byte also makes a 3-byte read safe.
func packFixedColumn(raw []byte) ([]byte, bool) {
	if len(raw) < 32 || len(raw)%8 != 0 {
		return raw, false
	}
	// Pick a scale on a short prefix. The full proof is fused with the
	// conversion to integers, so a large column is quantized only once.
	prefix := raw[:min(128, len(raw))]
scales:
	for id, scale := range decimalScales {
		for pos := 0; pos < len(prefix); pos += 8 {
			src := little.Uint64(prefix[pos:])
			x := walInteger(src, scale)
			if math.Float64bits(float64(x)/scale) != src {
				continue scales
			}
		}
		return packIntegerSteps(raw, byte(id), scale)
	}
	return raw, false
}

func (c *columnDescriptor) fixedValue(k int) uint64 {
	b := c.data[c.width*k:]
	var z uint32
	switch c.width {
	case 1:
		z = uint32(b[0])
	case 2:
		z = uint32(little.Uint16(b))
	case 3:
		z = little.Uint32(b) & 0xffffff
	default:
		z = little.Uint32(b)
	}
	x := int32(z>>1) ^ -int32(z&1)
	return math.Float64bits(float64(x) / c.scale)
}

// The first item of each group and every jump outside [-127,127] use
// a four-byte literal. A directory points to the first literal per group.
// A replay slice can therefore start anywhere, with at most 63 prior
// deltas to add. No decoder allocates an expanded copy of the column.
const (
	stepGroup   = 64
	stepLiteral = 0x80
	stepScale   = 0x80
	stepWidth   = -1
)

// Integer scratch occupies the upper half of this block. Convert in
// reverse so that no unread float can be overwritten. If the scale is
// unsuitable later in the column, the already proved suffix can be
// restored bit for bit in forward order. No second buffer is needed.
func packIntegerSteps(raw []byte, id byte, scale float64) ([]byte, bool) {
	n := len(raw) / 8
	ints := raw[4*n:]
	for k := n - 1; k >= 0; k-- {
		src := little.Uint64(raw[k*8:])
		x := walInteger(src, scale)
		if math.Float64bits(float64(x)/scale) != src {
			for j := k + 1; j < n; j++ {
				v := int32(little.Uint32(ints[j*4:]))
				little.PutUint64(raw[8*j:], math.Float64bits(float64(v)/scale))
			}
			return raw, false
		}
		little.PutUint32(ints[k*4:], uint32(x))
	}
	if n >= stepGroup {
		if packed, ok := packIntegerRuns(raw[:n:n], ints, id); ok {
			return packed, true
		}
	}
	// Runs need neither a fixed width nor a literal count. Only size
	// the alternatives for columns where the run encoding did not fit.
	var largest uint32
	var last int64
	literals := 0
	for k := range n {
		x := int32(little.Uint32(ints[4*k:]))
		largest |= uint32(x<<1) ^ uint32(x>>31)
		d := int64(x) - last
		if k%stepGroup == 0 || d < -127 || d > 127 {
			literals++
		}
		last = int64(x)
	}
	width := max(1, (bits.Len32(largest)+7)/8)
	dir := 4 * ((n + stepGroup - 1) / stepGroup)
	if n < stepGroup || dir+n+4*literals >= n*width {
		for k := range n {
			x := int32(little.Uint32(ints[k*4:]))
			little.PutUint32(raw[k*width:], uint32(x<<1)^uint32(x>>31))
		}
		raw[n*width] = id
		return raw[:n*width+1], true
	}
	at := dir + n
	var prev int32
	for k := range n {
		x := int32(little.Uint32(ints[4*k:]))
		d := int64(x) - int64(prev)
		prev = x
		if k%stepGroup == 0 {
			little.PutUint32(raw[4*(k/stepGroup):], uint32(at))
		} else if d >= -127 && d <= 127 {
			raw[dir+k] = byte(d)
			continue
		}
		raw[dir+k] = stepLiteral
		little.PutUint32(raw[at:], uint32(x))
		at += 4
	}
	raw[at] = stepScale | id
	return raw[:at+1], true
}

func (c *columnDescriptor) parseFixed() error {
	n := c.count
	size := len(c.data) - 1
	if n <= 0 || size < 1 || size > 4*n {
		return errColumnPage
	}
	tag := c.data[size]
	id := int(tag &^ (stepScale | runScale))
	if id >= len(decimalScales) {
		return errColumnPage
	}
	c.scale = decimalScales[id]
	if tag&runScale != 0 {
		if tag&stepScale != 0 {
			return errColumnPage
		}
		return c.parseRuns()
	}
	if size < n {
		return errColumnPage
	}
	if tag&stepScale == 0 {
		c.width = size / n
		if size != c.width*n {
			return errColumnPage
		}
		return nil
	}
	dir := 4 * ((n + stepGroup - 1) / stepGroup)
	at := dir + n
	if at >= size {
		return errColumnPage
	}
	for start := 0; start < n; start += stepGroup {
		if int(little.Uint32(c.data[4*(start/stepGroup):])) != at || c.data[dir+start] != stepLiteral {
			return errColumnPage
		}
		// A wrapped sum would otherwise replay as another valid coordinate.
		var value int64
		for _, step := range c.data[dir+start : dir+min(start+stepGroup, n)] {
			if step == stepLiteral {
				if size-at < 4 {
					return errColumnPage
				}
				value = int64(int32(little.Uint32(c.data[at:])))
				at += 4
			} else {
				value += int64(int8(step))
				if value < math.MinInt32 || value > math.MaxInt32 {
					return errColumnPage
				}
			}
		}
	}
	if at != size {
		return errColumnPage
	}
	c.width = stepWidth
	return nil
}

type stepCursor struct {
	start, next, literal int
	value                int32
	step                 int64
	recent               runSteps
}

// parseFixed has checked every directory offset and literal count.
func (s *stepCursor) valueAt(c *columnDescriptor, k int) uint64 {
	if c.width == runWidth {
		return s.runValue(c, k)
	}
	dir := 4 * ((c.count + stepGroup - 1) / stepGroup)
	if k != s.next || k%stepGroup == 0 {
		s.next = k - k%stepGroup
		s.literal = int(little.Uint32(c.data[4*(k/stepGroup):]))
	}
	for ; s.next <= k; s.next++ {
		step := c.data[dir+s.next]
		if step == stepLiteral {
			s.value = int32(little.Uint32(c.data[s.literal:]))
			s.literal += 4
		} else {
			s.value += int32(int8(step))
		}
	}
	return math.Float64bits(float64(s.value) / c.scale)
}

// A group has one absolute int32 and a stream of runs of equal signed
// differences. The low six bits encode the number of differences (1..63).
// The upper bits select zero, one of the last two explicit differences, or
// a signed varint. A jump between the two int32 extremes needs 33 bits.
const (
	runScale    = 0x40
	runWidth    = -2
	maxRunBytes = 6
)

type runSteps [2]int64

func (r *runSteps) put(dst []byte, count byte, delta int64) int {
	switch delta {
	case 0:
		dst[0] = count
	case r[0]:
		dst[0] = count | 0x40
	case r[1]:
		dst[0] = count | 0x80
	default:
		r[1], r[0] = r[0], delta
		dst[0] = count | 0xc0
		return 1 + binary.PutVarint(dst[1:], delta)
	}
	return 1
}

// A zero length signals a noncanonical, truncated or invalid run.
func (r *runSteps) read(data []byte) (count int, delta int64, used int) {
	if len(data) == 0 {
		return 0, 0, 0
	}
	count = int(data[0] & 63)
	code := data[0] >> 6
	switch code {
	case 0:
		return count, 0, 1
	case 1, 2:
		if r[code-1] == 0 {
			return 0, 0, 0
		}
		return count, r[code-1], 1
	default:
		d, n := binary.Varint(data[1:])
		if n <= 0 || n >= maxRunBytes || (n > 1 && data[n] == 0) || d < -math.MaxUint32 || d > math.MaxUint32 || d == 0 || d == r[0] || d == r[1] {
			return 0, 0, 0
		}
		r[1], r[0] = r[0], d
		return count, d, n + 1
	}
}

// dst never overlaps the integers in the upper half of the WAL block.
// Require savings even against a one-byte column. A noisy group at the
// start aborts the trial early and leaves the usual integer path intact.
func packIntegerRuns(dst, ints []byte, id byte) ([]byte, bool) {
	n := len(ints) / 4
	dir := 4 * ((n + stepGroup - 1) / stepGroup)
	at := dir
	for base := 0; base < n; base += stepGroup {
		if at+4 >= n {
			return nil, false
		}
		little.PutUint32(dst[4*(base/stepGroup):], uint32(at))
		x := int32(little.Uint32(ints[4*base:]))
		little.PutUint32(dst[at:], uint32(x))
		at += 4
		limit := min(base+stepGroup, n)
		var steps runSteps
		for first := base + 1; first < limit; {
			if at+maxRunBytes >= n {
				return nil, false
			}
			y := int32(little.Uint32(ints[4*first:]))
			d := int64(y) - int64(x)
			end := first + 1
			// Test four consecutive steps together on long runs. Widen
			// before taking differences, so a wrap from MaxInt32 to
			// MinInt32 can never look like a step of one. A mismatch
			// resumes the scalar loop at the first unproved value.
			for ; end+4 <= limit; end += 4 {
				word := ints[4*end : 4*end+16]
				a := int64(int32(little.Uint32(word)))
				b := int64(int32(little.Uint32(word[4:])))
				c := int64(int32(little.Uint32(word[8:])))
				e := int64(int32(little.Uint32(word[12:])))
				if (a-int64(y)-d)|(b-a-d)|(c-b-d)|(e-c-d) != 0 {
					break
				}
				y = int32(e)
			}
			for ; end < limit; end++ {
				next := int32(little.Uint32(ints[4*end:]))
				if int64(next)-int64(y) != d {
					break
				}
				y = next
			}
			at += steps.put(dst[at:], byte(end-first), d)
			first, x = end, y
		}
		if at-dir >= limit {
			return nil, false
		}
	}
	dst[at] = id | runScale
	return dst[:at+1], true
}

func (c *columnDescriptor) parseRuns() error {
	n := c.count
	dir := 4 * ((n + stepGroup - 1) / stepGroup)
	data := c.data[:len(c.data)-1]
	if n < stepGroup || len(data) >= n || len(data) < dir+4 {
		return errColumnPage
	}
	at := dir
	for base := 0; base < n; base += stepGroup {
		if len(data)-at < 4 || int(little.Uint32(data[4*(base/stepGroup):])) != at {
			return errColumnPage
		}
		v := int64(int32(little.Uint32(data[at:])))
		at += 4
		var steps runSteps
		for left := min(stepGroup, n-base) - 1; left > 0; {
			count, d, used := steps.read(data[at:])
			if count == 0 || count > left {
				return errColumnPage
			}
			v += d * int64(count)
			if v < math.MinInt32 || v > math.MaxInt32 {
				return errColumnPage
			}
			left -= count
			at += used
		}
	}
	if at != len(data) {
		return errColumnPage
	}
	c.width = runWidth
	return nil
}

// Each descriptor is validated once. A seek restarts only the containing
// group. Monotone reads resume inside the current run without a rescan.
func (s *stepCursor) runValue(c *columnDescriptor, k int) uint64 {
	if s.next == 0 || k < s.start || s.start/stepGroup != k/stepGroup {
		s.start = k - k%stepGroup
		s.next = s.start + 1
		at := int(little.Uint32(c.data[4*(k/stepGroup):]))
		s.value = int32(little.Uint32(c.data[at:]))
		s.literal = at + 4
		s.step, s.recent = 0, runSteps{}
	}
	for k >= s.next {
		last := int64(s.value) + int64(s.next-s.start-1)*s.step
		count, d, used := s.recent.read(c.data[s.literal:])
		s.literal += used
		s.start, s.next = s.next, s.next+count
		s.value, s.step = int32(last+d), d
	}
	v := int64(s.value) + s.step*int64(k-s.start)
	return math.Float64bits(float64(v) / c.scale)
}
