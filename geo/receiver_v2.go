// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"errors"
	"fmt"
	"math"
	"math/bits"
	"slices"
	"sort"
	"strings"
	"unicode/utf8"
	"unsafe"

	"github.com/cespare/xxhash/v2"
	"github.com/prometheus/common/model"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	v2 "github.com/prometheus/prometheus/geo/writepb/v2"
)

// Preflight before protobuf allocates repeated fields. Count actual references
// independently of the declared dimensions. Charge the largest temporary batch
// once, since only one is live at a time. Retained columns are charged separately.
func preflightV2(data []byte, opts *ReceiverOptions, reserve nativeReservation) (int, error) {
	var total, peak uint64
	for len(data) > 0 {
		batch, err := nextField(&data)
		if err != nil {
			return 0, err
		}
		if batch.num != 7 || batch.typ != protowire.BytesType {
			return 0, errors.New("expected only v2 Geo batches")
		}
		var n, refs uint64
		// Include the protobuf message, decoded repeated slices and transient
		// growth of split packed fields. A column also owns a message header.
		scratch := 512 + 3*uint64(len(batch.data))
		for raw := batch.data; len(raw) > 0; {
			f, err := nextField(&raw)
			if err != nil {
				return 0, err
			}
			switch f.num {
			case 1:
				if f.typ != protowire.BytesType {
					return 0, errors.New("invalid Geo metric")
				}
			case 2, 3, 4:
				if f.typ != protowire.VarintType || f.value > math.MaxUint32 {
					return 0, errors.New("invalid Geo batch dimension or geometry")
				}
				if f.num == 3 {
					n = f.value
				}
			case 5, 12, 13:
				if f.typ != protowire.BytesType {
					return 0, errors.New("expected Geo column")
				}
				scratch += 384
				// Protobuf casts varints to uint32. A wrapped count or enum
				// could otherwise make invalid positions look like a valid column.
				for col := f.data; len(col) > 0; {
					field, err := nextField(&col)
					if err != nil {
						return 0, err
					}
					switch field.num {
					case 1, 6, 9:
						if field.typ != protowire.BytesType {
							return 0, errors.New("invalid Geo column bytes")
						}
					case 2, 3, 4:
						if field.typ != protowire.VarintType || field.value > math.MaxUint32 {
							return 0, errors.New("invalid Geo column type or count")
						}
					case 5, 8:
						if field.typ != protowire.Fixed32Type && field.typ != protowire.BytesType {
							return 0, errors.New("invalid Geo column indices")
						}
					case 7:
						if field.typ != protowire.Fixed64Type && field.typ != protowire.BytesType {
							return 0, errors.New("invalid Geo numeric values")
						}
					}
				}
			case 6:
				switch f.typ {
				case protowire.Fixed32Type:
					refs++
				case protowire.BytesType:
					if len(f.data)%4 != 0 {
						return 0, errors.New("truncated Geo series index")
					}
					refs += uint64(len(f.data) / 4)
				default:
					return 0, errors.New("invalid Geo series reference")
				}
			case 7:
				if f.typ != protowire.VarintType {
					return 0, errors.New("invalid Geo common time")
				}
			case 8:
				if f.typ != protowire.VarintType && f.typ != protowire.BytesType {
					return 0, errors.New("invalid Geo times")
				}
				// One-byte timestamp varints can expand to int64.
				scratch += 16 * (uint64(len(f.data)) + 1)
			case 9:
				if f.typ != protowire.Fixed32Type && f.typ != protowire.BytesType {
					return 0, errors.New("invalid Geo member offsets")
				}
			case 10, 11:
				if f.typ != protowire.Fixed64Type && f.typ != protowire.BytesType {
					return 0, errors.New("invalid Geo coordinate values")
				}
			}
		}
		if n != refs || n == 0 {
			return 0, errors.New("expected one Geo series reference per observation")
		}
		total += n
		if total > uint64(opts.MaxObservations) {
			return 0, ErrTooLarge
		}
		peak = max(peak, scratch)
	}
	if total == 0 {
		return 0, errors.New("empty Geo write request")
	}
	// One Record and nativeObservation per row, plus the duplicate index,
	// series references and temporary per-row label lengths.
	needed := peak + 512*total
	if needed > math.MaxInt {
		return 0, ErrTooLarge
	}
	return int(total), reserve.take(int(needed))
}

// Borrow packed coordinates and numeric attributes only until the
// receiver has filled the scan's private, immutable member columns.
type packedScan struct {
	x, y    []byte
	numbers map[*v2.Column][]byte
}

// Extract only adjacent, nonempty X and Y fields with unambiguous dimensions.
// Protobuf also permits split packed fields, unpacked doubles and arbitrary
// field order. Leave those entirely to the generated decoder.
func unmarshalV2Batch(raw []byte, b *v2.Batch) (packedScan, error) {
	options := proto.UnmarshalOptions{DiscardUnknown: true}
	var xy packedScan
	var prefix, suffix []byte
	var multi bool
	for rest := raw; len(rest) > 0; {
		before := rest
		f, err := nextField(&rest)
		if err != nil {
			return packedScan{}, err
		}
		switch f.num {
		case 2:
			multi = f.value == uint64(v2.Geometry_MULTIPOINT)
			if !multi {
				return packedScan{}, options.Unmarshal(raw, b)
			}
		case 10:
			if xy.x != nil || f.typ != protowire.BytesType || len(f.data) == 0 || len(f.data)%8 != 0 {
				return packedScan{}, options.Unmarshal(raw, b)
			}
			xy.x = f.data
			prefix = raw[:len(raw)-len(before)]
			suffix = rest
		case 11:
			if xy.x == nil || xy.y != nil || len(before) != len(suffix) || f.typ != protowire.BytesType || len(f.data) != len(xy.x) {
				return packedScan{}, options.Unmarshal(raw, b)
			}
			xy.y = f.data
			suffix = rest
		}
	}
	if !multi || xy.y == nil {
		return packedScan{}, options.Unmarshal(raw, b)
	}
	if err := options.Unmarshal(prefix, b); err != nil {
		return packedScan{}, err
	}
	if len(suffix) > 0 {
		if err := xy.attributes(suffix, b); err != nil {
			return packedScan{}, err
		}
	}
	return xy, nil
}

// Let protobuf decode all metadata. A large member column with a single
// packed numeric field can be split directly into its final scan arrays.
// Keep the column pointer as its identity since validation sorts by name.
func (p *packedScan) attributes(raw []byte, b *v2.Batch) error {
	merge := proto.UnmarshalOptions{Merge: true, DiscardUnknown: true}
	for rest := raw; len(rest) > 0; {
		before := rest
		f, err := nextField(&rest)
		if err != nil {
			return err
		}
		if f.num != 13 || f.typ != protowire.BytesType || len(f.data) < 512 {
			continue
		}
		col, values, err := packedMemberColumn(f.data)
		if err != nil {
			return err
		}
		if col == nil {
			continue
		}
		if size := len(raw) - len(before); size > 0 {
			if err := merge.Unmarshal(raw[:size], b); err != nil {
				return err
			}
		}
		if p.numbers == nil {
			p.numbers = make(map[*v2.Column][]byte)
		}
		b.PointAttrs = append(b.PointAttrs, col)
		p.numbers[col] = values
		raw = rest
	}
	if len(raw) > 0 {
		return merge.Unmarshal(raw, b)
	}
	return nil
}

func packedMemberColumn(raw []byte) (*v2.Column, []byte, error) {
	var values, head, tail []byte
	for rest := raw; len(rest) > 0; {
		before := rest
		f, err := nextField(&rest)
		if err != nil {
			return nil, nil, err
		}
		if f.num != 7 {
			continue
		}
		if values != nil || f.typ != protowire.BytesType || len(f.data) < 512 || len(f.data)%8 != 0 {
			return nil, nil, nil
		}
		values, head, tail = f.data, raw[:len(raw)-len(before)], rest
	}
	if values == nil {
		return nil, nil, nil
	}
	col := new(v2.Column)
	merge := proto.UnmarshalOptions{Merge: true, DiscardUnknown: true}
	if err := merge.Unmarshal(head, col); err != nil {
		return nil, nil, err
	}
	if len(tail) != 0 {
		if err := merge.Unmarshal(tail, col); err != nil {
			return nil, nil, err
		}
	}
	if col.Kind != v2.Kind_NUMBER {
		return nil, nil, errors.New("invalid Geo numeric column")
	}
	return col, values, nil
}

// One backing array per observation. Neither half can grow into the other
// and a small retained scan never keeps its neighbors or wire data alive.
func (p packedScan) members(b *v2.Batch, start, end int) (*memberColumns, error) {
	n := end - start
	coords := make([]float64, 2*n)
	m := &memberColumns{x: coords[:n:n], y: coords[n:]}
	if p.x == nil {
		copy(m.x, b.X[start:end])
		copy(m.y, b.Y[start:end])
		return m, nil
	}
	x, y := p.x[start*8:end*8], p.y[start*8:end*8]
	for i := range n {
		a := math.Float64frombits(little.Uint64(x[i*8:]))
		b := math.Float64frombits(little.Uint64(y[i*8:]))
		if !validXY(a, b) {
			return nil, errors.New("point requires finite x and y")
		}
		// Normalize both signs of zero before comparing observations.
		if a != 0 {
			m.x[i] = a
		}
		if b != 0 {
			m.y[i] = b
		}
	}
	return m, nil
}

func decodeV2Records(data []byte, opts *ReceiverOptions, lease *decodeLease, reserve nativeReservation) ([]Record, error) {
	count, err := preflightV2(data, opts, reserve)
	if err != nil {
		return nil, err
	}
	type key struct {
		series string
		time   int64
	}
	out := lease.records(count)
	// The frequent single-batch case needs only a stack table of row
	// numbers. Every candidate is checked against the full key, including
	// aliases with different series references. Larger requests use a map.
	var small [256]uint8
	var seen map[key]int
	if count > len(small)/2 {
		seen = make(map[key]int, count)
	}
	start := 0
	for len(data) > 0 {
		f, _ := nextField(&data) // Preflight checked this exact buffer.
		var b v2.Batch
		xy, err := unmarshalV2Batch(f.data, &b)
		if err != nil {
			return nil, err
		}
		n := int(b.Count)
		if err := decodeV2Batch(&b, out[start:start+n], opts, lease, reserve, xy); err != nil {
			return nil, err
		}
		for i := start; i < start+n; i++ {
			r := out[i]
			prior := -1
			if seen == nil {
				slot := uint8(xxhash.Sum64String(r.Series) ^ uint64(r.Time))
				for small[slot] != 0 {
					j := int(small[slot]) - 1
					if out[j].Time == r.Time && out[j].Series == r.Series {
						prior = j
						break
					}
					slot++
				}
				small[slot] = uint8(i + 1)
			} else {
				k := key{r.Series, r.Time}
				if j, ok := seen[k]; ok {
					prior = j
				}
				seen[k] = i
			}
			if prior >= 0 && !recordsEqual(out[prior], r) {
				return nil, fmt.Errorf("%w: series %s, time %d", ErrConflict, r.Series, r.Time)
			}
		}
		start += n
	}
	return out, nil
}

// Validate all three domains separately. An explicitly present column with no
// values must still have a declared name and the correct type for its scope.
func decodeV2Batch(b *v2.Batch, rows []Record, opts *ReceiverOptions, lease *decodeLease, reserve nativeReservation, xy packedScan) error {
	schema, ok := opts.Metrics[b.Metric]
	if !ok {
		return fmt.Errorf("undeclared Geo metric %q", b.Metric)
	}
	n, m := len(rows), len(b.X)
	if xy.x != nil {
		m = len(xy.x) / 8
	}
	if b.SeriesCount == 0 || b.SeriesCount > b.Count || len(b.Series) != n {
		return errors.New("invalid Geo series count")
	}
	if b.TimestampMs == nil && len(b.TimestampsMs) != n || b.TimestampMs != nil && len(b.TimestampsMs) != 0 {
		return errors.New("expected common time or one timestamp per observation")
	}
	if xy.x == nil && len(b.Y) != m || uint64(m) > math.MaxUint32 {
		return errors.New("invalid Geo coordinate lengths")
	}
	scan := schema.Geometry == "multipoint"
	if scan {
		if b.Geometry != v2.Geometry_MULTIPOINT || len(b.Offsets) != n+1 || b.Offsets[0] != 0 || b.Offsets[n] != uint32(m) {
			return errors.New("invalid Geo MultiPoint boundaries")
		}
		for i, end := range b.Offsets[1:] {
			if end < b.Offsets[i] || end > uint32(m) {
				return errors.New("invalid Geo member offset")
			}
			if uint64(end-b.Offsets[i]) > uint64(opts.MaxMembers) {
				return ErrTooLarge
			}
		}
	} else if b.Geometry != v2.Geometry_POINT || len(b.Offsets) != 0 || m != n {
		return errors.New("expected one Geo Point per observation")
	}
	for i := range b.X {
		if !validXY(b.X[i], b.Y[i]) {
			return errors.New("point requires finite x and y")
		}
		if b.X[i] == 0 {
			b.X[i] = 0
		}
		if b.Y[i] == 0 {
			b.Y[i] = 0
		}
	}
	layout := opts.layouts[b.Metric]
	if layout == nil {
		layout = &nativeLayout{observation: internFields(schema.ObservationAttributes), point: internFields(schema.PointAttributes)}
		layout.observation["crs"] = "crs"
	}
	if err := validateV2Columns(b.Labels, int(b.SeriesCount), nil, false, nil, reserve); err != nil {
		return err
	}
	if err := validateV2Columns(b.ObsAttrs, n, &schema, true, nil, reserve); err != nil {
		return err
	}
	if err := validateV2Columns(b.PointAttrs, m, &schema, false, xy.numbers, reserve); err != nil {
		return err
	}
	keys, err := v2SeriesKeys(b, opts, reserve)
	if err != nil {
		return err
	}
	if scan {
		// Isolate the data of each scan. A small retained scan must never
		// keep the entire decoded request or another scan alive.
		if uint64(m)*16 > math.MaxInt {
			return ErrTooLarge
		}
		if err := reserve.take(m * 16); err != nil {
			return err
		}
	}
	for i, ref := range b.Series {
		ts := b.GetTimestampMs()
		if b.TimestampMs == nil {
			ts = b.TimestampsMs[i]
		}
		rows[i] = Record{Series: keys[ref].name, Time: ts, CRS: schema.DefaultCRS}
		if !scan && n > 1 {
			continue
		}
		o := &nativeObservation{scan: scan, known: keys[ref].known}
		rows[i].native = o
		if scan {
			start, end := b.Offsets[i], b.Offsets[i+1]
			o.columns, err = xy.members(b, int(start), int(end))
			if err != nil {
				return err
			}
		} else {
			o.point.x, o.point.y = b.X[i], b.Y[i]
		}
	}
	if !scan && n > 1 {
		return decodePointPages(b, rows, keys, layout, opts.MaxObservationBytes, lease, reserve)
	}
	for _, c := range b.ObsAttrs {
		if err := addV2Attrs(rows, c, layout.observation[c.Name], true, reserve); err != nil {
			return err
		}
	}
	for _, c := range b.PointAttrs {
		if scan {
			err = addV2ScanColumn(rows, b.Offsets, c, layout.point[c.Name], xy.numbers[c], reserve)
		} else {
			err = addV2Attrs(rows, c, layout.point[c.Name], false, reserve)
		}
		if err != nil {
			return err
		}
	}
	for i := range rows {
		o := rows[i].native
		if scan {
			o.columns.finish()
		}
		o.finishSizes()
		if rows[i].wireBodySize() > opts.MaxObservationBytes {
			return ErrTooLarge
		}
	}
	return nil
}

// Validate and normalize location encodings to dense or ordered indices in the
// short-lived decoder. Actual column pages choose their own encoding again.
func validateV2Columns(cols []*v2.Column, length int, schema *MetricSchema, obs bool, packed map[*v2.Column][]byte, reserve nativeReservation) error {
	slices.SortFunc(cols, func(a, b *v2.Column) int { return strings.Compare(a.Name, b.Name) })
	for i, c := range cols {
		if i > 0 && c.Name == cols[i-1].Name {
			return fmt.Errorf("duplicate Geo column %q", c.Name)
		}
		want := "string"
		switch {
		case schema == nil:
			if c.Name == model.MetricNameLabel || !model.UTF8Validation.IsValidLabelName(c.Name) {
				return errors.New("invalid Geo label name")
			}
		case obs:
			if c.Name != "crs" {
				want = schema.ObservationAttributes[c.Name]
			}
		default:
			want = schema.PointAttributes[c.Name]
		}
		correctType := want == "float64" && c.Kind == v2.Kind_NUMBER || want == "string" && c.Kind == v2.Kind_STRING
		if !correctType {
			return fmt.Errorf("undeclared or incorrectly typed Geo column %q", c.Name)
		}
		if uint64(c.Count) > uint64(length) {
			return errors.New("too many values for Geo column")
		}
		k := int(c.Count)
		if c.Kind == v2.Kind_NUMBER {
			if len(c.Numbers)+len(packed[c])/8 != k || len(c.ByteOffsets) != 0 || len(c.Text) != 0 {
				return errors.New("invalid Geo numeric column")
			}
			for j, v := range c.Numbers {
				if v == 0 {
					c.Numbers[j] = 0
				}
			}
		} else {
			if len(c.Numbers) != 0 || !validV2Strings(c, k) {
				return errors.New("invalid Geo string column")
			}
			if err := reserve.take(len(c.Text)); err != nil {
				return err
			}
		}
		if err := v2Positions(c, length, k, reserve); err != nil {
			return err
		}
	}
	return nil
}

func validV2Strings(c *v2.Column, k int) bool {
	if k == 0 && len(c.ByteOffsets) == 0 {
		return len(c.Text) == 0
	}
	if len(c.ByteOffsets) != k+1 || c.ByteOffsets[0] != 0 || uint64(c.ByteOffsets[k]) != uint64(len(c.Text)) {
		return false
	}
	for i, end := range c.ByteOffsets[1:] {
		start := c.ByteOffsets[i]
		if end < start || uint64(end) > uint64(len(c.Text)) || !utf8.Valid(c.Text[start:end]) {
			return false
		}
	}
	return true
}

func v2Positions(c *v2.Column, length, k int, reserve nativeReservation) error {
	switch c.Encoding {
	case v2.Encoding_DENSE:
		if len(c.Positions) != 0 || len(c.Bitmap) != 0 || k != 0 && k != length {
			return errors.New("invalid Geo dense column")
		}
	case v2.Encoding_POSITIONS:
		if len(c.Bitmap) != 0 || len(c.Positions) != k {
			return errors.New("invalid Geo position count")
		}
		for i, p := range c.Positions {
			if p >= uint32(length) || i > 0 && p <= c.Positions[i-1] {
				return errors.New("invalid Geo column position")
			}
		}
	case v2.Encoding_BITMAP:
		if len(c.Positions) != 0 || len(c.Bitmap) != (length+7)/8 {
			return errors.New("invalid Geo bitmap length")
		}
		n := 0
		for _, v := range c.Bitmap {
			n += bits.OnesCount8(v)
		}
		if n != k || length%8 != 0 && c.Bitmap[length/8]>>(length%8) != 0 {
			return errors.New("invalid Geo bitmap count or padding")
		}
		if k != length && k != 0 {
			if err := reserve.take(4 * k); err != nil {
				return err
			}
			c.Positions = make([]uint32, 0, k)
			for i, v := range c.Bitmap {
				for v != 0 {
					c.Positions = append(c.Positions, uint32(i*8+bits.TrailingZeros8(v)))
					v &= v - 1
				}
			}
		}
		c.Bitmap = nil
	default:
		return errors.New("unsupported Geo position encoding")
	}
	if k == length {
		c.Positions = nil
	}
	return nil
}

// A position is only requested for a present value of a validated column.
func v2Position(c *v2.Column, rank int) int {
	if c.Positions == nil {
		return rank
	}
	return int(c.Positions[rank])
}

// Columns were sorted by name during validation. Appending each present
// value preserves canonical order without building per-row maps.
func addV2Attrs(rows []Record, c *v2.Column, name string, obs bool, reserve nativeReservation) error {
	for j := range int(c.Count) {
		r := &rows[v2Position(c, j)]
		a := nativeAttr{name: name, isText: c.Kind == v2.Kind_STRING}
		if a.isText {
			a.text = string(c.Text[c.ByteOffsets[j]:c.ByteOffsets[j+1]])
		} else {
			a.bits = math.Float64bits(c.Numbers[j])
		}
		dest := &r.native.point.attrs
		if obs {
			dest = &r.native.attrs
			if name == "crs" {
				r.CRS = a.text
			}
		}
		if err := pushNative(dest, a, reserve); err != nil {
			return err
		}
	}
	return nil
}

// Split a column by the member intervals it actually intersects. Equal offsets
// describe empty scans. Searching for a strictly greater end skips all of them.
func addV2ScanColumn(rows []Record, offsets []uint32, c *v2.Column, name string, packed []byte, reserve nativeReservation) error {
	for from := 0; from < int(c.Count); {
		pos := uint32(v2Position(c, from))
		i := sort.Search(len(rows), func(i int) bool { return offsets[i+1] > pos })
		start, end := offsets[i], offsets[i+1]
		to := int(end)
		if c.Positions != nil {
			to, _ = slices.BinarySearch(c.Positions, end)
		}
		col, err := v2ColumnSlice(c, name, start, end, from, to, packed, reserve)
		if err != nil {
			return err
		}
		if err := pushNative(&rows[i].native.columns.attrs, col, reserve); err != nil {
			return err
		}
		from = to
	}
	return nil
}

// Rebase one packed column to a scan or Point page. Returned values retain
// neither another page's data nor the temporary protobuf message.
func v2ColumnSlice(c *v2.Column, name string, start, end uint32, from, to int, packed []byte, reserve nativeReservation) (memoryAttributeColumn, error) {
	k := to - from
	col := memoryAttributeColumn{name: name, isText: c.Kind == v2.Kind_STRING}
	if k < int(end-start) {
		// Reserve the replacement bitmap and rank index while positions
		// are still live, including the partial final word.
		charge := 4 * k
		if length := int(end - start); charge >= (length+7)/8 {
			words := (length + 63) / 64
			charge += 8 * words
			if words > 8 {
				charge += 4 * ((words + 7) / 8)
			}
		}
		if err := reserve.take(charge); err != nil {
			return memoryAttributeColumn{}, err
		}
		col.positions = make([]uint32, k)
		for j, p := range c.Positions[from:to] {
			col.positions[j] = p - start
		}
	}
	if col.isText {
		if err := reserve.take(16 * k); err != nil {
			return memoryAttributeColumn{}, err
		}
		col.texts = make([]string, k)
		for j := from; j < to; j++ {
			col.texts[j-from] = string(c.Text[c.ByteOffsets[j]:c.ByteOffsets[j+1]])
		}
	} else {
		if err := reserve.take(8 * k); err != nil {
			return memoryAttributeColumn{}, err
		}
		col.numbers = make([]uint64, k)
		if packed == nil {
			for j, v := range c.Numbers[from:to] {
				col.numbers[j] = math.Float64bits(v)
			}
		} else {
			values := packed[from*8 : to*8]
			for j := range k {
				bits := little.Uint64(values[8*j:])
				// Normalize negative zero as in validateV2Columns.
				if bits<<1 != 0 {
					col.numbers[j] = bits
				}
			}
		}
	}

	return col, nil
}

// Keep Point attributes in columns from the protobuf boundary to Head. Only
// the small per-row identity and canonical length enter the admission queue.
func decodePointPages(b *v2.Batch, rows []Record, keys []seriesKey, layout *nativeLayout, limit int, lease *decodeLease, reserve nativeReservation) error {
	for start := 0; start < len(rows); start += memoryPointPageRows {
		end := min(start+memoryPointPageRows, len(rows))
		n := end - start
		if err := reserve.take(16*n + int(unsafe.Sizeof(memoryPage{}))); err != nil {
			return err
		}
		p := &memoryPage{}
		if n == len(rows) && cap(b.X) == n && cap(b.Y) == n {
			p.x, p.y = b.X, b.Y
		} else {
			p.x, p.y = slices.Clone(b.X[start:end]), slices.Clone(b.Y[start:end])
		}
		var geometry, observation [memoryPointPageRows]int
		for _, scope := range []struct {
			fields []*v2.Column
			names  map[string]string
			dst    *[]memoryAttributeColumn
			sizes  []int
			obs    bool
		}{{b.ObsAttrs, layout.observation, &p.observation, observation[:n], true}, {b.PointAttrs, layout.point, &p.point, geometry[:n], false}} {
			for _, c := range scope.fields {
				if c.Count == 0 {
					continue
				}
				lo, hi := start, end
				if c.Positions != nil {
					lo, _ = slices.BinarySearch(c.Positions, uint32(start))
					hi, _ = slices.BinarySearch(c.Positions, uint32(end))
				}
				if lo == hi {
					continue
				}
				col, err := v2ColumnSlice(c, scope.names[c.Name], uint32(start), uint32(end), lo, hi, nil, reserve)
				if err != nil {
					return err
				}
				col.compact(n)
				if err = pushNative(scope.dst, col, reserve); err != nil {
					return err
				}
				a := [1]nativeAttr{{name: col.name, isText: col.isText}}
				width := wireAttrsSize(a[:])
				col.visitRange(0, n, func(pos, k int) bool {
					if col.isText {
						a[0].text = col.texts[k]
						width = wireAttrsSize(a[:])
						if scope.obs && col.name == "crs" {
							rows[start+pos].CRS = a[0].text
						}
					}
					scope.sizes[pos] += width
					return true
				})
			}
		}
		p.bytes = int(unsafe.Sizeof(*p)) + 8*(cap(p.x)+cap(p.y)) + memoryAttributeBytes(p.observation) + memoryAttributeBytes(p.point)
		var inputs []nativeObservation
		if lease != nil {
			p.inputs = lease.b.wires.points.get(lease.b, n)
			inputs = p.inputs.rows
		} else {
			inputs = make([]nativeObservation, n)
		}
		for j := range inputs {
			r := &rows[start+j]
			o := &inputs[j]
			r.native = o
			o.known = keys[b.Series[start+j]].known
			o.pointPage = p
			o.pointSlot = uint32(j)
			o.retainedBytes = int(unsafe.Sizeof(*o))
			o.wireFieldsBytes = 2 + observation[j] + protowire.SizeBytes(18+geometry[j])
			if r.wireBodySize() > limit {
				return ErrTooLarge
			}
		}
	}
	return nil
}
