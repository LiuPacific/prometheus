// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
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
		var geometry uint64
		var present uint32
		// Include the protobuf message, decoded repeated slices and transient
		// growth of split packed fields. A column also owns a message header.
		scratch := 512 + 3*uint64(len(batch.data))
		for raw := batch.data; len(raw) > 0; {
			f, err := nextField(&raw)
			if err != nil {
				return 0, err
			}
			if f.num <= 17 {
				present |= 1 << f.num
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
				if f.num == 2 {
					geometry = f.value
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
			case 9, 14, 15, 16, 17:
				if f.typ != protowire.Fixed32Type && (f.typ != protowire.BytesType || len(f.data)%4 != 0) {
					return 0, errors.New("invalid Geo member offsets")
				}
			case 10, 11:
				if f.typ != protowire.Fixed64Type && (f.typ != protowire.BytesType || len(f.data)%8 != 0) {
					return 0, errors.New("invalid Geo coordinate values")
				}
			}
		}
		// Empty packed fields still count as present. Validate after the
		// last geometry field to respect protobuf's singular field semantics.
		var prohibited uint32
		switch v2.Geometry(geometry) {
		case v2.Geometry_POINT, v2.Geometry_MULTIPOINT:
			prohibited = 1<<14 | 1<<15 | 1<<16 | 1<<17
		case v2.Geometry_POLYGON, v2.Geometry_MULTIPOLYGON:
			prohibited = 1<<9 | 1<<13 | 1<<17
		case v2.Geometry_LINESTRING, v2.Geometry_MULTILINESTRING:
			prohibited = 1<<9 | 1<<13 | 1<<14 | 1<<15
			if geometry == uint64(lineBody) {
				prohibited |= 1 << 17
			}
		default:
			return 0, fmt.Errorf("unknown Geo geometry %d", geometry)
		}
		if present&prohibited != 0 {
			return 0, fmt.Errorf("geometry field %d is invalid for %s", bits.TrailingZeros32(present&prohibited), geometryNames[geometry])
		}
		if n != refs || n == 0 {
			return 0, errors.New("expected one Geo series reference per observation")
		}
		total += n
		if total > uint64(opts.MaxObservations) {
			return 0, fmt.Errorf("max_observations %d: %w", opts.MaxObservations, ErrTooLarge)
		}
		// Large packed shape axes are borrowed directly from the charged
		// Snappy block. Use the decoder's exact predicate so split fields
		// still pay for protobuf allocation and slice growth.
		if geometry > uint64(scanBody) && len(batch.data) >= 1024 {
			xy, _, _, err := splitPackedAxes(batch.data, v2.Geometry(geometry))
			if err != nil {
				return 0, err
			}
			scratch -= 3 * uint64(len(xy.x)+len(xy.y))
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
	header  *batchHeader
	prefix  []byte
	shard   *labelShard
}

// Preflight has checked the wire types, dimensions and total cardinality.
// Require one contiguous prefix containing only batch fields 1 through 6.
// In particular, reject a late reference vector or a second metric field
// after the timestamp. Those need the full protobuf merge semantics.
func decodeBatchHeader(raw []byte, b *v2.Batch, cache *labelCache) (packedScan, error) {
	if cache == nil || len(raw) < 256 {
		return unmarshalV2Batch(raw, b)
	}
	end := 0
	for rest := raw; len(rest) > 0; {
		before := len(rest)
		f, err := nextField(&rest)
		if err != nil {
			return packedScan{}, err
		}
		if f.num <= 6 {
			if end != 0 {
				return unmarshalV2Batch(raw, b)
			}
			continue
		}
		if end == 0 {
			end = len(raw) - before
			if end < 256 || end > cache.limit/len(cache.shards) {
				return unmarshalV2Batch(raw, b)
			}
		}
	}
	if end == 0 {
		return unmarshalV2Batch(raw, b)
	}
	shard, h := cache.header(raw[:end])
	if h == nil {
		xy, err := unmarshalV2Batch(raw, b)
		xy.prefix, xy.shard = raw[:end], shard
		return xy, err
	}
	xy, err := unmarshalColumns(raw[end:], b, h.geometry)
	if err != nil {
		return packedScan{}, err
	}
	b.Metric, b.Geometry = h.metric, h.geometry
	b.Count, b.SeriesCount, b.Series = uint32(len(h.refs)), uint32(len(h.keys)), h.refs
	xy.header = h
	return xy, nil
}

// Extract only adjacent, nonempty X and Y fields with unambiguous dimensions.
// Protobuf also permits split packed fields, unpacked doubles and arbitrary
// field order. Leave those entirely to the generated decoder.
func unmarshalV2Batch(raw []byte, b *v2.Batch) (packedScan, error) {
	return unmarshalColumns(raw, b, v2.Geometry_GEOMETRY_UNSPECIFIED)
}

func splitPackedAxes(raw []byte, geometry v2.Geometry) (packedScan, []byte, []byte, error) {
	var xy packedScan
	var prefix, suffix []byte
	for rest := raw; len(rest) > 0; {
		before := rest
		f, err := nextField(&rest)
		if err != nil {
			return packedScan{}, nil, nil, err
		}
		switch f.num {
		case 2:
			geometry = v2.Geometry(f.value)
		case 10:
			if xy.x != nil || f.typ != protowire.BytesType || len(f.data) == 0 || len(f.data)%8 != 0 {
				return packedScan{}, nil, nil, nil
			}
			xy.x = f.data
			prefix = raw[:len(raw)-len(before)]
			suffix = rest
		case 11:
			if xy.x == nil || xy.y != nil || len(before) != len(suffix) || f.typ != protowire.BytesType || len(f.data) != len(xy.x) {
				return packedScan{}, nil, nil, nil
			}
			xy.y = f.data
			suffix = rest
		}
	}
	if xy.y == nil || geometry == v2.Geometry_GEOMETRY_UNSPECIFIED || geometry == v2.Geometry_POINT && len(xy.x) == 8 {
		return packedScan{}, nil, nil, nil
	}
	return xy, prefix, suffix, nil
}

func unmarshalColumns(raw []byte, b *v2.Batch, geometry v2.Geometry) (packedScan, error) {
	options := proto.UnmarshalOptions{DiscardUnknown: true}
	xy, prefix, suffix, err := splitPackedAxes(raw, geometry)
	if err != nil {
		return packedScan{}, err
	}
	if xy.x == nil {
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
		if f.num != 13 || f.typ != protowire.BytesType || len(f.data) < 256 {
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
		if values != nil || f.typ != protowire.BytesType || len(f.data) < 256 || len(f.data)%8 != 0 {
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
	return m, p.fillXY(b, m, start, end)
}

func (p packedScan) fillXY(b *v2.Batch, m *memberColumns, start, end int) error {
	if p.x == nil {
		copy(m.x, b.X[start:end])
		copy(m.y, b.Y[start:end])
		return nil
	}
	x, y := p.x[start*8:end*8], p.y[start*8:end*8]
	for i := range end - start {
		a, c := little.Uint64(x[i*8:]), little.Uint64(y[i*8:])
		const exponent = uint64(0x7ff0000000000000)
		if a&exponent == exponent || c&exponent == exponent {
			return errors.New("point requires finite x and y")
		}
		// Overwrite every slot, including either sign of zero.
		m.x[i], m.y[i] = math.Float64frombits(normalizeZero(a)), math.Float64frombits(normalizeZero(c))
	}
	return nil
}

func normalizeZero(bits uint64) uint64 {
	if bits == 1<<63 {
		return 0
	}
	return bits
}

// All dimensions, locations and types have been validated. Use one block
// per observation only for equal, dense numeric shapes. Empty or variable
// scans and sparse or text fields continue through the general decoder.
func scanClass(b *v2.Batch) int {
	n := int(b.Offsets[1])
	if n < 8 || n > 1024 || n&(n-1) != 0 || len(b.PointAttrs) > scanFields {
		return 0
	}
	for i, end := range b.Offsets[1:] {
		if int(end)-int(b.Offsets[i]) != n {
			return 0
		}
	}
	if !denseNumeric(b, b.Offsets[len(b.Offsets)-1]) {
		return 0
	}
	return bits.Len(uint(n)) - 3
}

func denseNumeric(b *v2.Batch, n uint32) bool {
	for _, c := range b.PointAttrs {
		if c.Kind != v2.Kind_NUMBER || c.Positions != nil || c.Count != n {
			return false
		}
	}
	return true
}

func denseColumns(n, fields int) memberColumns {
	coords := make([]float64, 2*n)
	m := memberColumns{x: coords[:n:n], y: coords[n:]}
	if fields != 0 {
		m.attrs = make([]memoryAttributeColumn, fields)
		numbers := make([]uint64, n*fields)
		for j := range fields {
			m.attrs[j].numbers = numbers[j*n : (j+1)*n : (j+1)*n]
		}
	}
	return m
}

func (p packedScan) fillDense(b *v2.Batch, layout *nativeLayout, m *memberColumns, start, end int) error {
	n := end - start
	if err := p.fillXY(b, m, start, end); err != nil {
		return err
	}
	for j, c := range b.PointAttrs {
		a := &m.attrs[j]
		a.name = layout.point[c.Name]
		if packed := p.numbers[c]; packed != nil {
			raw := packed[start*8 : end*8]
			for k := range n {
				a.numbers[k] = normalizeZero(little.Uint64(raw[k*8:]))
			}
		} else {
			for k, value := range c.Numbers[start:end] {
				a.numbers[k] = math.Float64bits(value)
			}
		}
	}
	return nil
}

func decodeV2Records(ctx context.Context, data []byte, opts *ReceiverOptions, lease *decodeLease, reserve nativeReservation) ([]Record, error) {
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
	work := shapeWork{ctx: ctx, left: opts.MaxAreaChecks}
	start := 0
	for batch := 0; len(data) > 0; batch++ {
		f, _ := nextField(&data) // Preflight checked this exact buffer.
		var b v2.Batch
		xy, err := decodeBatchHeader(f.data, &b, opts.labelCache)
		if err != nil {
			return nil, err
		}
		n := int(b.Count)
		if err := decodeV2Batch(&b, out[start:start+n], opts, lease, reserve, xy, &work); err != nil {
			return nil, fmt.Errorf("batch %d (%s): %w", batch, b.Metric, err)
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

func (p packedScan) seriesKeys(b *v2.Batch, opts *ReceiverOptions, reserve nativeReservation) ([]seriesKey, error) {
	if p.header != nil {
		return p.header.keys, nil
	}
	if p.shard == nil {
		return v2SeriesKeys(b, opts, reserve)
	}
	// A batch uses only one directory, sharing the same metadata credit.
	miss := *opts
	miss.labelCache = nil
	keys, err := v2SeriesKeys(b, &miss, reserve)
	if err == nil {
		opts.labelCache.remember(p.shard, p.prefix, b, keys)
	}
	return keys, err
}

// Validate all three domains separately. An explicitly present column with no
// values must still have a declared name and the correct type for its scope.
func decodeV2Batch(b *v2.Batch, rows []Record, opts *ReceiverOptions, lease *decodeLease, reserve nativeReservation, xy packedScan, work *shapeWork) error {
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
	kind := schemaKind(schema.Geometry)
	if kind == 0 || v2.Geometry(kind) != b.Geometry {
		return fmt.Errorf("expected Geo %s for metric %q", schema.Geometry, b.Metric)
	}
	scan, shape := kind == scanBody, kind > scanBody
	if !shape && len(b.PolygonOffsets)+len(b.RingOffsets)+len(b.VertexOffsets)+len(b.LineOffsets) != 0 {
		return errors.New("unexpected line or area offsets")
	}
	switch {
	case shape:
		if err := validateShapeOffsets(b, n, m); err != nil {
			return err
		}
	case scan:
		if b.Geometry != v2.Geometry_MULTIPOINT || len(b.Offsets) != n+1 || b.Offsets[0] != 0 || b.Offsets[n] != uint32(m) {
			return errors.New("invalid Geo MultiPoint boundaries")
		}
		for i, end := range b.Offsets[1:] {
			if end < b.Offsets[i] || end > uint32(m) {
				return errors.New("invalid Geo member offset")
			}
			if uint64(end-b.Offsets[i]) > uint64(opts.MaxMembers) {
				return fmt.Errorf("observation %d exceeds max_members %d: %w", i, opts.MaxMembers, ErrTooLarge)
			}
		}
	case b.Geometry != v2.Geometry_POINT || len(b.Offsets) != 0 || m != n:
		return errors.New("expected one Geo Point per observation")
	}
	for i := range b.X {
		if shape && i&255 == 0 {
			if err := work.ctx.Err(); err != nil {
				return err
			}
		}
		if !validXY(b.X[i], b.Y[i]) {
			return fmt.Errorf("position %d requires finite x and y", i)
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
	keys, err := xy.seriesKeys(b, opts, reserve)
	if err != nil {
		return err
	}
	var class int
	var idle *memoryPage
	if scan {
		// Isolate the data of each scan. A small retained scan must never
		// keep the entire decoded request or another scan alive.
		if uint64(m)*16 > math.MaxInt {
			return ErrTooLarge
		}
		if err := reserve.take(m * 16); err != nil {
			return err
		}
		if lease != nil && lease.b != nil {
			class = scanClass(b)
		}
		if class != 0 {
			fields := len(b.PointAttrs)
			need := (8*uint64(m)+uint64(n)*uint64(unsafe.Sizeof(memoryAttributeColumn{})))*uint64(fields) + uint64(n)*uint64(unsafe.Sizeof(memoryPage{}))
			if need > math.MaxInt {
				return ErrTooLarge
			}
			if err := reserve.take(int(need)); err != nil {
				return err
			}
			idle = lease.b.takeScans(class, fields, n)
		}
	}
	for i, ref := range b.Series {
		ts := b.GetTimestampMs()
		if b.TimestampMs == nil {
			ts = b.TimestampsMs[i]
		}
		rows[i] = Record{Series: keys[ref].name, Time: ts, CRS: schema.DefaultCRS}
		if kind == pointBody && n > 1 {
			continue
		}
		var o *nativeObservation
		if idle != nil {
			rows[i].page = idle
			o = idle.scan
			idle, idle.idleNext = idle.idleNext, nil
			o.known = keys[ref].known
		} else {
			o = &nativeObservation{scan: scan, known: keys[ref].known}
		}
		rows[i].native = o
		switch {
		case shape:
			o.columns, err = xy.decodeShape(b, i, opts, reserve, work)
			if err != nil {
				return fmt.Errorf("observation %d: %w", i, err)
			}
		case scan:
			start, end := b.Offsets[i], b.Offsets[i+1]
			if class != 0 {
				if o.columns == nil {
					m := denseColumns(int(end-start), len(b.PointAttrs))
					m.sizeClass = uint8(class)
					o.columns = &m
				}
				err = xy.fillDense(b, layout, o.columns, int(start), int(end))
			} else {
				o.columns, err = xy.members(b, int(start), int(end))
			}
			if err != nil {
				return err
			}
		default:
			o.point.x, o.point.y = b.X[i], b.Y[i]
		}
	}
	if kind == pointBody && n > 1 {
		return decodePointPages(b, rows, keys, layout, opts.MaxObservationBytes, lease, reserve, xy)
	}
	for _, c := range b.ObsAttrs {
		if err := addV2Attrs(rows, c, layout.observation[c.Name], true, reserve); err != nil {
			return err
		}
	}
	for _, c := range b.PointAttrs {
		if class != 0 {
			break
		}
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
		if o.columns != nil {
			o.columns.finish()
		}
		o.finishSizes()
		size := rows[i].wireBodySize()
		if shape {
			size += len(rows[i].CRS)
		}
		if size > opts.MaxObservationBytes {
			return fmt.Errorf("observation %d exceeds max_observation_bytes %d: %w", i, opts.MaxObservationBytes, ErrTooLarge)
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
func decodePointPages(b *v2.Batch, rows []Record, keys []seriesKey, layout *nativeLayout, limit int, lease *decodeLease, reserve nativeReservation, xy packedScan) error {
	dense := lease != nil && lease.b != nil && len(b.ObsAttrs) == 0 && len(b.PointAttrs) <= pointFields && denseNumeric(b, b.Count)
	for start := 0; start < len(rows); start += memoryPointPageRows {
		end := min(start+memoryPointPageRows, len(rows))
		n := end - start
		if err := reserve.take(16*n + int(unsafe.Sizeof(memoryPage{}))); err != nil {
			return err
		}
		var geometry, observation []int
		var uniform int
		var p *memoryPage
		if dense {
			fields := len(b.PointAttrs)
			if err := reserve.take(fields * (int(unsafe.Sizeof(memoryAttributeColumn{})) + 8*n)); err != nil {
				return err
			}
			p = lease.b.takePointPage(n, fields)
			if p == nil {
				m := denseColumns(n, fields)
				p = &memoryPage{x: m.x, y: m.y, point: m.attrs, reusablePoint: true}
			}
			if err := xy.fillDense(b, layout, &memberColumns{x: p.x, y: p.y, attrs: p.point}, start, end); err != nil {
				return err
			}
			width := 0
			for _, c := range p.point {
				width += wireAttrsSize([]nativeAttr{{name: c.name}})
			}
			// Dense numeric members have identical wire lengths. Keep
			// the per-row size page exclusive to genuinely variable input.
			uniform = 2 + protowire.SizeBytes(18+width)
		} else {
			var sizes [2][memoryPointPageRows]int
			geometry, observation = sizes[0][:n], sizes[1][:n]
			p = &memoryPage{}
			switch {
			case xy.x != nil:
				m, err := xy.members(b, start, end)
				if err != nil {
					return err
				}
				p.x, p.y = m.x, m.y
			case n == len(rows) && cap(b.X) == n && cap(b.Y) == n:
				p.x, p.y = b.X, b.Y
			default:
				p.x, p.y = slices.Clone(b.X[start:end]), slices.Clone(b.Y[start:end])
			}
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
					col, err := v2ColumnSlice(c, scope.names[c.Name], uint32(start), uint32(end), lo, hi, xy.numbers[c], reserve)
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
			o.wireFieldsBytes = uniform
			if !dense {
				o.wireFieldsBytes = 2 + observation[j] + protowire.SizeBytes(18+geometry[j])
			}
			if r.wireBodySize() > limit {
				return ErrTooLarge
			}
		}
	}
	return nil
}
