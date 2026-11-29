// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo/writepb"
)

// Each fixed-width index row addresses metadata, coordinates, and per-field
// member columns. Zero-member scans still have an index row and metadata.
// The row checksum guards sizes and positions before using them for allocation.
const rowSize = 61

type blockFiles struct {
	index, meta, x, y, attrs *os.File
}

func (b *blockFiles) files() []**os.File { return []**os.File{&b.index, &b.meta, &b.x, &b.y, &b.attrs} }

func blockFilesIn(dir string, create bool) (*blockFiles, error) {
	b := new(blockFiles)
	flags := os.O_RDONLY
	if create {
		flags = os.O_CREATE | os.O_EXCL | os.O_WRONLY
	}
	names := []string{"index.v1", "observations", "x", "y", "member-fields"}
	for i, dst := range b.files() {
		f, err := os.OpenFile(filepath.Join(dir, names[i]), flags, 0o640)
		if err != nil {
			return nil, errors.Join(err, b.close())
		}
		*dst = f
	}
	return b, nil
}

func (b *blockFiles) close() error {
	var err error
	for _, f := range b.files() {
		if *f != nil {
			err = errors.Join(err, (*f).Close())
		}
	}
	return err
}

func openGeoBlock(dir string, count uint64) (*blockFiles, error) {
	b, err := blockFilesIn(dir, false)
	if err != nil {
		return nil, err
	}
	info, err := b.index.Stat()
	if err == nil && (info.Size()%rowSize != 0 || uint64(info.Size()/rowSize) != count) {
		err = fmt.Errorf("invalid block index length in %s", dir)
	}
	if err != nil {
		return nil, errors.Join(err, b.close())
	}
	return b, nil
}

// Verify every reconstructed observation, including its original checksum,
// before publishing a new block or admitting a recovered one.
func walkGeoBlock(dir string, first, last uint64, visit func(uint64, Record) error) (retErr error) {
	block, err := openGeoBlock(dir, last-first+1)
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, block.close()) }()
	if err := verifyBlockKeys(dir, block, first, last); err != nil {
		return fmt.Errorf("verify key index %s: %w", dir, err)
	}
	for lsn := first; lsn <= last; lsn++ {
		r, err := block.read(lsn - first)
		if err != nil {
			return fmt.Errorf("block %s LSN %d: %w", dir, lsn, err)
		}
		if visit != nil {
			if err := visit(lsn, r); err != nil {
				return err
			}
		}
	}
	return nil
}

func writeGeoBlock(dir string, first, last uint64, read func(uint64) (Record, error)) (retErr error) {
	b, err := blockFilesIn(dir, true)
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, b.close()) }()
	keys := make([]blockKey, 0, last-first+1)
	var pos blockPositions
	for lsn := first; lsn <= last; lsn++ {
		r, err := read(lsn)
		if err != nil {
			return err
		}
		keys = append(keys, blockKey{series: r.Series, time: r.Time, lsn: lsn})
		if err = b.write(r, &pos); err != nil {
			return fmt.Errorf("build Geo block LSN %d: %w", lsn, err)
		}
	}
	if err := writeBlockKeys(dir, keys); err != nil {
		return err
	}
	for _, f := range b.files() {
		if err := (*f).Sync(); err != nil {
			return err
		}
	}
	return syncDirectory(dir)
}

type blockPositions struct{ meta, coordinates, attrs uint64 }

func (b *blockFiles) write(r Record, pos *blockPositions) error {
	var obs writepb.Observation
	if err := proto.Unmarshal(r.Body, &obs); err != nil {
		return err
	}
	var members []*writepb.Point
	var kind byte
	switch g := obs.Geometry.(type) {
	case *writepb.Observation_Point:
		members = []*writepb.Point{g.Point}
		kind = 1
	case *writepb.Observation_Multipoint:
		members = g.Multipoint.GetPoints()
		kind = 2
	default:
		return errors.New("missing observation geometry")
	}

	var xs, ys []byte
	for _, point := range members {
		if point == nil || point.X == nil || point.Y == nil {
			return errors.New("missing point coordinate")
		}
		xs = little.AppendUint64(xs, math.Float64bits(*point.X))
		ys = little.AppendUint64(ys, math.Float64bits(*point.Y))
	}
	fields, err := encodeMemberFields(members)
	if err != nil {
		return err
	}
	sum := crc32.Checksum(packRecord(r), checksums)
	obs.Geometry = nil
	r.Body, err = proto.MarshalOptions{Deterministic: true}.Marshal(&obs)
	if err != nil {
		return err
	}
	meta := packRecord(r)
	var row []byte
	for _, v := range []uint64{pos.meta, uint64(len(meta)), pos.coordinates, uint64(len(members)), pos.attrs, uint64(len(fields))} {
		row = little.AppendUint64(row, v)
	}
	row = append(row, kind)
	row = little.AppendUint32(row, sum)
	row = little.AppendUint32(row, crc32.Checksum(meta, checksums))
	row = little.AppendUint32(row, crc32.Checksum(row, checksums))
	for _, part := range []struct {
		file *os.File
		data []byte
	}{{b.index, row}, {b.meta, meta}, {b.x, xs}, {b.y, ys}, {b.attrs, fields}} {
		if _, err := part.file.Write(part.data); err != nil {
			return err
		}
	}
	pos.meta += uint64(len(meta))
	pos.coordinates += uint64(len(xs))
	pos.attrs += uint64(len(fields))
	return nil
}

type fieldColumn struct {
	positions []int
	values    []byte
}

// Store the values of each member field together. Dense fields use presence
// bitmaps and sparse fields list positions. Both distinguish absence from zero.
func encodeMemberFields(points []*writepb.Point) ([]byte, error) {
	columns := map[string]*fieldColumn{}
	for i, p := range points {
		for name, a := range p.Attrs {
			col := columns[name]
			if col == nil {
				col = new(fieldColumn)
				columns[name] = col
			}
			col.positions = append(col.positions, i)
			raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(a)
			if err != nil {
				return nil, err
			}
			col.values = binary.AppendUvarint(col.values, uint64(len(raw)))
			col.values = append(col.values, raw...)
		}
	}
	names := make([]string, 0, len(columns))
	for name := range columns {
		names = append(names, name)
	}
	slices.Sort(names)
	var data []byte
	for _, name := range names {
		col := columns[name]
		data = binary.AppendUvarint(data, uint64(len(name)))
		data = append(data, name...)
		bitmapBytes := (len(points) + 7) / 8
		if bitmapBytes <= len(col.positions) {
			data = append(data, 1)
			bitmap := make([]byte, bitmapBytes)
			for _, i := range col.positions {
				bitmap[i/8] |= 1 << uint(i%8)
			}
			data = append(data, bitmap...)
		} else {
			data = append(data, 0)
			data = binary.AppendUvarint(data, uint64(len(col.positions)))
			for _, i := range col.positions {
				data = binary.AppendUvarint(data, uint64(i))
			}
		}
		data = append(data, col.values...)
	}
	return data, nil
}

func readSlice(f *os.File, start, n uint64) ([]byte, error) {
	if n == 0 {
		return nil, nil
	}
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	size := uint64(info.Size())
	if start > size || n > size-start || n > math.MaxInt {
		return nil, fmt.Errorf("invalid column extent in %s", f.Name())
	}
	buf := make([]byte, int(n))
	_, err = f.ReadAt(buf, int64(start))
	return buf, err
}

func (b *blockFiles) indexRow(idx uint64) ([rowSize]byte, error) {
	var row [rowSize]byte
	if _, err := b.index.ReadAt(row[:], int64(idx*rowSize)); err != nil {
		return row, err
	}
	if little.Uint32(row[57:]) != crc32.Checksum(row[:57], checksums) {
		return row, errors.New("block index checksum mismatch")
	}
	return row, nil
}

func (b *blockFiles) observationHeader(idx uint64) ([rowSize]byte, Record, error) {
	row, err := b.indexRow(idx)
	if err != nil {
		return row, Record{}, err
	}
	meta, err := readSlice(b.meta, little.Uint64(row[:]), little.Uint64(row[8:]))
	if err != nil {
		return row, Record{}, err
	}
	if little.Uint32(row[53:57]) != crc32.Checksum(meta, checksums) {
		return row, Record{}, errors.New("block observation metadata checksum mismatch")
	}
	r, err := unpackRecord(meta)
	return row, r, err
}

// queryRead accounts for a block observation before allocating member data.
func (b *blockFiles) queryRead(ctx context.Context, idx uint64, q *Query) (Record, int, error) {
	if err := ctx.Err(); err != nil {
		return Record{}, 0, err
	}
	row, err := b.indexRow(idx)
	if err != nil {
		return Record{}, 0, err
	}
	members := little.Uint64(row[24:])
	if members > math.MaxInt/16 {
		return Record{}, 0, errors.New("invalid block member count")
	}
	if err = spend(&q.left.MaxBytes, rowSize, "bytes"); err != nil {
		return Record{}, 0, err
	}
	if err = spend(&q.left.MaxMembers, members, "members"); err != nil {
		return Record{}, 0, err
	}
	for _, size := range []uint64{little.Uint64(row[8:]), members * 16, little.Uint64(row[40:])} {
		if err = spend(&q.left.MaxBytes, size, "bytes"); err != nil {
			return Record{}, 0, err
		}
	}
	// Column buffers, primitive values and the reconstructed record coexist until decode completes.
	for _, size := range []uint64{little.Uint64(row[8:]), members * 16, little.Uint64(row[40:])} {
		if size > math.MaxInt/4 {
			return Record{}, 0, ErrQueryLimit
		}
		if err = q.reserveRead(4 * size); err != nil {
			return Record{}, 0, err
		}
	}
	if members > math.MaxInt/96 {
		return Record{}, 0, ErrQueryLimit
	}
	if err = q.reserveRead(96 * members); err != nil {
		return Record{}, 0, err
	}
	r, err := b.readContext(ctx, idx)
	return r, int(members), err
}

func (b *blockFiles) read(idx uint64) (Record, error) {
	return b.readContext(context.Background(), idx)
}

func (b *blockFiles) readContext(ctx context.Context, idx uint64) (Record, error) {
	row, r, err := b.observationHeader(idx)
	if err != nil {
		return Record{}, err
	}
	var obs writepb.Observation
	if err = proto.Unmarshal(r.Body, &obs); err != nil {
		return Record{}, err
	}
	start, n := little.Uint64(row[16:]), little.Uint64(row[24:])
	if n > math.MaxInt/8 {
		return Record{}, errors.New("invalid block member count")
	}
	xs, err := readSlice(b.x, start, 8*n)
	if err != nil {
		return Record{}, err
	}
	ys, err := readSlice(b.y, start, 8*n)
	if err != nil {
		return Record{}, err
	}
	fields, err := readSlice(b.attrs, little.Uint64(row[32:]), little.Uint64(row[40:]))
	if err != nil {
		return Record{}, err
	}
	members := make([]*writepb.Point, int(n))
	for i := range members {
		if err := ctx.Err(); err != nil {
			return Record{}, err
		}
		x, y := math.Float64frombits(little.Uint64(xs[i*8:])), math.Float64frombits(little.Uint64(ys[i*8:]))
		members[i] = &writepb.Point{X: &x, Y: &y}
	}
	if err = decodeMemberFields(ctx, fields, members); err != nil {
		return Record{}, err
	}
	switch row[48] {
	case 1:
		if len(members) != 1 {
			return Record{}, errors.New("invalid Point member count")
		}
		obs.Geometry = &writepb.Observation_Point{Point: members[0]}
	case 2:
		obs.Geometry = &writepb.Observation_Multipoint{Multipoint: &writepb.MultiPoint{Points: members}}
	default:
		return Record{}, errors.New("invalid block geometry type")
	}
	r.Body, err = proto.MarshalOptions{Deterministic: true}.Marshal(&obs)
	if err != nil {
		return Record{}, err
	}
	if little.Uint32(row[49:53]) != crc32.Checksum(packRecord(r), checksums) {
		return Record{}, errors.New("block observation checksum mismatch")
	}
	return r, nil
}

func decodeMemberFields(ctx context.Context, data []byte, members []*writepb.Point) error {
	for len(data) > 0 {
		name, rest, err := consumeBytes(data)
		if err != nil || len(rest) == 0 {
			return errors.New("invalid block field name or presence mode")
		}
		mode := rest[0]
		data = rest[1:]
		var indexes []int
		switch mode {
		case 1:
			n := (len(members) + 7) / 8
			if n > len(data) {
				return errors.New("short field presence bitmap")
			}
			for i := range members {
				if err := ctx.Err(); err != nil {
					return err
				}
				if data[i/8]&(1<<uint(i%8)) != 0 {
					indexes = append(indexes, i)
				}
			}
			data = data[n:]
		case 0:
			n, k := binary.Uvarint(data)
			if k <= 0 || n > uint64(len(members)) {
				return errors.New("invalid sparse field count")
			}
			data = data[k:]
			for range n {
				if err := ctx.Err(); err != nil {
					return err
				}
				i, k := binary.Uvarint(data)
				if k <= 0 || i >= uint64(len(members)) {
					return errors.New("invalid sparse field position")
				}
				indexes = append(indexes, int(i))
				data = data[k:]
			}
		default:
			return errors.New("unknown block field presence mode")
		}
		for _, i := range indexes {
			if err := ctx.Err(); err != nil {
				return err
			}
			value, rest, err := consumeBytes(data)
			if err != nil {
				return err
			}
			data = rest
			var a writepb.Attribute
			if err := proto.Unmarshal(value, &a); err != nil {
				return err
			}
			p := members[i]
			if p.Attrs == nil {
				p.Attrs = map[string]*writepb.Attribute{}
			}
			p.Attrs[string(name)] = &a
		}
	}
	return nil
}
