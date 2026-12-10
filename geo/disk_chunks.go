// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/prometheus/tsdb/fileutil"
)

const geoWindowWidth int64 = 2 * 60 * 60 * 1000

func geoWindow(t int64) int64 {
	n := t / geoWindowWidth
	if t%geoWindowWidth < 0 {
		n--
	}
	return n
}
func chunkWorkBytes(headBytes int) int { return max(1, min(4<<20, headBytes/16)) }

type diskChunk struct {
	Window int64
	LSNs   []uint64
}
type chunkPart struct {
	MinID  uint64 `json:"minID"`
	MaxID  uint64 `json:"maxID"`
	Name   string `json:"name"`
	Kind   string `json:"kind"`
	Window int64  `json:"window"`
	Min    uint64 `json:"min"`
	Max    uint64 `json:"max"`
	Count  uint64 `json:"count"`
}
type chunkDisk struct {
	*disk
	workBytes         int
	nativeFormat      bool
	durability        string // Empty for the older standalone chunk fixture.
	compactWAL        bool   // Only a durable GMF4 root permits GWL3 WAL frames.
	startupCheckpoint time.Duration
	catalogMu         sync.Mutex
	catalog           chunkCatalog
	lookupSeriesID    func(string) uint64
	pins              map[uint64]int
	reaped            uint64
	reapMu            sync.Mutex
	compactMu         sync.Mutex // One compactor owns a fixed, pinned input set.
	// sealMu serializes catalog publications. A failed publication must be recovered.
	publishError error
	// Startup-only scratch for certifying actual LSN ownership across files.
	recovered       *os.File
	maxPersisted    uint64
	recoveryScratch *historyScratch // Used only while registering metadata for Store.Open.
	replaySource    *mappedChunk
	replayID        uint64
	staleWAL        []string
	covered         map[uint64]uint64 // Published rows per uncheckpointed WAL segment.
}

// openChunkDisk calls recoverRecord synchronously with a frame borrowed for
// the duration of the callback. Only retained observation bodies need copying.
func openChunkDisk(dir string, headBytes int, recoverRecord func(uint64, Record) error) (*chunkDisk, error) {
	return openStoreDisk(dir, headBytes, "", recoverRecord)
}

func openStoreDisk(dir string, headBytes int, durability string, recoverRecord func(uint64, Record) error) (*chunkDisk, error) {
	return openGeoDisk(dir, headBytes, durability, false, recoverRecord)
}

func openGeoDisk(dir string, headBytes int, durability string, metadataOnly bool, recoverRecord func(uint64, Record) error) (*chunkDisk, error) {
	c := &chunkDisk{durability: durability, workBytes: chunkWorkBytes(headBytes), covered: make(map[uint64]uint64)}
	if metadataOnly {
		c.recoveryScratch = &historyScratch{limit: min(64<<10, c.workBytes), root: filepath.Join(dir, "blocks")}
		defer func() {
			c.recoveryScratch.close()
			c.recoveryScratch = nil
		}()
	}
	opened, err := openDiskFormat(dir, recoverRecord, c)
	if err == nil {
		err = c.cleanRecoveryScratch()
	}
	if c.replaySource != nil {
		c.replaySource.close()
		c.replaySource = nil
	}
	if c.recovered != nil {
		p := c.recovered.Name()
		err = errors.Join(err, c.recovered.Close(), os.Remove(p))
		c.recovered = nil
	}
	if err != nil {
		if opened != nil {
			err = errors.Join(err, opened.close())
		}
		return nil, err
	}
	return c, nil
}

func (d *disk) initLocations(s *walSegment) error {
	if d.v3 == nil {
		return nil
	}
	// These offsets are derived from WAL frame headers on every startup.
	sub := filepath.Join(d.dir, "wal-index")
	if err := os.MkdirAll(sub, 0o750); err != nil {
		return err
	}
	f, err := os.Create(filepath.Join(sub, walName(s.first)))
	s.locations = f
	return err
}

func (s *walSegment) offset(n uint64) (int64, error) {
	if n < s.first || n-s.first >= s.count {
		return 0, fmt.Errorf("unknown WAL LSN %d", n)
	}
	if s.locations == nil {
		return s.offsets[n-s.first], nil
	}
	var raw [8]byte
	_, err := s.locations.ReadAt(raw[:], int64(n-s.first)*8)
	return int64(little.Uint64(raw[:])), err
}

func (c *chunkDisk) partDir(p chunkPart) string { return filepath.Join(c.dir, "blocks", p.Name) }

type mappedChunk struct {
	points                pointColumnView
	p                     chunkPart
	dir                   string
	segmentID             uint64
	segment               *fileutil.MmapFile
	data, lsn, keys, dict *fileutil.MmapFile
}

func mapChunk(dir string, p chunkPart) (*mappedChunk, error) {
	v := &mappedChunk{p: p, dir: dir}
	for _, e := range []struct {
		name string
		dst  **fileutil.MmapFile
	}{{"lsn", &v.lsn}, {"data", &v.data}, {"keys.v1", &v.keys}, {"series", &v.dict}} {
		m, err := fileutil.OpenMmapFile(filepath.Join(dir, e.name))
		if err != nil {
			v.close()
			return nil, err
		}
		*e.dst = m
	}
	if p.Count > math.MaxInt/keyRowSize || len(v.lsn.Bytes()) != int(p.Count)*16 || len(v.keys.Bytes()) != int(p.Count)*keyRowSize {
		v.close()
		return nil, errors.New("invalid chunk index size")
	}
	return v, nil
}

func (v *mappedChunk) close() {
	for _, m := range []*fileutil.MmapFile{v.data, v.lsn, v.keys, v.dict, v.segment, v.points.file} {
		if m != nil {
			m.Close()
		}
	}
}
func (v *mappedChunk) n(i int) uint64 { return little.Uint64(v.lsn.Bytes()[i*16:]) }
func (v *mappedChunk) find(n uint64) int {
	i := sort.Search(int(v.p.Count), func(i int) bool { return v.n(i) >= n })
	if i == int(v.p.Count) || v.n(i) != n {
		return -1
	}
	return i
}

func (v *mappedChunk) rawRow(i int) ([]byte, error) {
	idx := v.lsn.Bytes()
	off := little.Uint64(idx[i*16+8:])
	end := uint64(len(v.data.Bytes()))
	if i+1 < int(v.p.Count) {
		end = little.Uint64(idx[(i+1)*16+8:])
	}
	if off > end || end > uint64(len(v.data.Bytes())) || end-off < 4 {
		return nil, errors.New("invalid chunk extent")
	}
	frame := v.data.Bytes()[off:end]
	return frame, nil
}

type chunkKey struct {
	series []byte // Borrowed from an immutable file mapping for the duration of the operation.
	time   int64
	lsn    uint64
}

func (k chunkKey) compare(v chunkKey) int {
	if c := bytes.Compare(k.series, v.series); c != 0 {
		return c
	}
	return cmp.Compare(k.time, v.time)
}

func frameKey(f []byte, n uint64, verify bool) (chunkKey, error) {
	if len(f) < frameHeader+16 || string(f[:4]) != "GWL2" || little.Uint64(f[4:]) != n || little.Uint64(f[12:]) != uint64(len(f)-frameHeader) {
		return chunkKey{}, errors.New("invalid persisted Geo frame")
	}
	if verify && (little.Uint32(f[24:]) != crc32.Checksum(f[:24], checksums) || little.Uint32(f[20:]) != crc32.Checksum(f[frameHeader:], checksums)) {
		return chunkKey{}, errors.New("invalid persisted Geo checksum")
	}
	p := f[frameHeader:]
	id := little.Uint64(p)
	if id == 0 || id > n {
		return chunkKey{}, errors.New("invalid series ID")
	}
	label, rest, err := consumeBytes(p[16:])
	if err != nil {
		return chunkKey{}, err
	}
	if _, _, err = consumeBytes(rest); err != nil {
		return chunkKey{}, err
	}
	return chunkKey{label, int64(little.Uint64(p[8:])), n}, nil
}

func decodeChunkFrame(f []byte, n uint64) (Record, error) {
	if _, err := frameKey(f, n, true); err != nil {
		return Record{}, err
	}
	return unpackRecord(f[frameHeader:])
}

func (v *mappedChunk) key(i int) (chunkKey, error) {
	b := v.keys.Bytes()[i*keyRowSize : (i+1)*keyRowSize]
	off, l := little.Uint64(b), little.Uint64(b[8:])
	dict := v.dict.Bytes()
	if off > uint64(len(dict)) || l > uint64(len(dict))-off {
		return chunkKey{}, errors.New("invalid chunk dictionary extent")
	}
	label := dict[off : off+l]
	if crc32.Update(crc32.Checksum(b[:32], checksums), checksums, label) != little.Uint32(b[32:]) {
		return chunkKey{}, errors.New("invalid chunk key checksum")
	}
	return chunkKey{label, int64(little.Uint64(b[16:])), little.Uint64(b[24:])}, nil
}

func (v *mappedChunk) check(visit func(n uint64, r Record, offset uint64) error, scratch *historyScratch) error {
	if bytes.HasPrefix(v.data.Bytes(), []byte(nativeRowMagic)) {
		return v.checkNative(visit, scratch)
	}
	var prev chunkKey
	var minID, maxID uint64
	for i := 0; i < int(v.p.Count); i++ {
		n := v.n(i)
		if i == 0 && n != v.p.Min || i > 0 && n <= v.n(i-1) || i+1 == int(v.p.Count) && n != v.p.Max {
			return errors.New("invalid chunk LSN order")
		}
		f, err := v.frame(i)
		if err != nil {
			return err
		}
		dataKey, err := frameKey(f, n, true)
		if err != nil {
			return err
		}
		id := little.Uint64(f[frameHeader:])
		if minID == 0 || id < minID {
			minID = id
		}
		maxID = max(maxID, id)
		if geoWindow(dataKey.time) != v.p.Window {
			return errors.New("wrong chunk window")
		}
		if visit != nil {
			r, err := unpackRecord(f[frameHeader:])
			if err != nil {
				return err
			}
			if err = visit(n, r, little.Uint64(v.lsn.Bytes()[i*16+8:])); err != nil {
				return err
			}
		}
		key, err := v.key(i)
		if err != nil {
			return err
		}
		if i > 0 && prev.compare(key) >= 0 {
			return errors.New("unsorted or duplicate persisted key")
		}
		prev = key
		row := v.find(key.lsn)
		if row < 0 {
			return errors.New("chunk key outside block")
		}
		kf, err := v.frame(row)
		if err != nil {
			return err
		}
		kr, err := frameKey(kf, key.lsn, false)
		if err != nil || kr.compare(key) != 0 {
			return errors.New("chunk key does not identify record")
		}
	}
	if minID != v.p.MinID || maxID != v.p.MaxID {
		return errors.New("incorrect chunk series-ID bounds")
	}
	return nil
}

func (c *chunkDisk) stamp(n uint64) (uint64, error) {
	if n == 0 || n > math.MaxInt64/16 {
		return 0, errors.New("LSN out of bounds")
	}
	var b [8]byte
	i, err := c.recovered.ReadAt(b[:], int64(n-1)*16)
	if errors.Is(err, io.EOF) && i == 0 {
		return 0, nil
	}
	return little.Uint64(b[:]), err
}

func (c *chunkDisk) validateParts(cb func(uint64, Record) error) error {
	c.catalog.Width = geoWindowWidth
	c.catalog.Prefix = max(c.catalog.Prefix, legacyEnd(c.catalog))
	var err error
	c.recovered, err = os.CreateTemp(c.dir, ".replay-")
	if err != nil {
		return err
	}
	var covered uint64
	for p, err := range c.catalog.parts(byWindow, nil) {
		if err != nil {
			return err
		}
		v, err := mapChunk(c.partDir(p), p)
		if err != nil {
			return err
		}
		id, err := strconv.ParseUint(strings.TrimPrefix(p.Name, "chunk-"), 10, 32)
		if err != nil || p.Name != "chunk-"+strconv.FormatUint(id, 10) {
			v.close()
			return errors.New("invalid Geo chunk file name")
		}
		err = v.check(func(n uint64, r Record, offset uint64) error {
			if n <= legacyEnd(c.catalog) {
				return errors.New("overlapping legacy LSN")
			}
			s, err := c.stamp(n)
			if err != nil {
				return err
			}
			if s != 0 {
				return errors.New("duplicate persisted LSN")
			}
			var b [16]byte
			little.PutUint64(b[:], id+1)
			little.PutUint64(b[8:], offset)
			if _, err = c.recovered.WriteAt(b[:], int64(n-1)*16); err != nil {
				return err
			}
			c.maxPersisted = max(c.maxPersisted, n)
			if n <= c.catalog.Prefix && (!c.nativeFormat || n > c.catalog.WALBase) {
				covered++
			}
			return cb(n, r)
		}, c.recoveryScratch)
		v.close()
		if err != nil {
			return err
		}
	}
	floor := legacyEnd(c.catalog)
	if c.nativeFormat {
		floor = max(floor, c.catalog.WALBase)
	}
	if floor > c.catalog.Prefix || covered != c.catalog.Prefix-floor {
		return errors.New("hole in published WAL prefix")
	}
	return nil
}

func (c *chunkDisk) recoverWAL(n uint64, r Record, cb func(uint64, Record) error) error {
	s, err := c.stamp(n)
	if err != nil {
		return err
	}
	if s != 0 {
		if c.replaySource == nil || c.replayID != s {
			if c.replaySource != nil {
				c.replaySource.close()
				c.replaySource = nil
			}
			name := "chunk-" + strconv.FormatUint(s-1, 10)
			part, found, err := c.catalog.named(name)
			if err != nil {
				return err
			}
			if !found {
				return errors.New("missing WAL overlap part")
			}
			c.replaySource, err = mapChunk(c.partDir(part), part)
			if err != nil {
				return err
			}
			c.replayID = s
		}
		i := c.replaySource.find(n)
		if i < 0 {
			return errors.New("missing WAL overlap row")
		}
		source := c.replaySource
		raw, err := source.rawRow(i)
		if err != nil {
			return err
		}
		if c.recoveryScratch != nil && bytes.HasPrefix(raw, []byte(nativeRowMagic)) {
			row, err := source.nativeRow(i, true)
			if err != nil {
				return err
			}
			if row.id != r.SeriesID || row.time != r.Time || string(row.series) != r.Series || string(row.crs) != r.CRS {
				return errors.New("WAL and chunk disagree")
			}
			ok, err := source.matchesNativeBody(row, r, c.recoveryScratch)
			if err != nil {
				return err
			}
			if !ok {
				return errors.New("WAL and chunk disagree")
			}
			return nil
		}
		frame, err := source.frame(i)
		if err != nil {
			return err
		}
		other, err := decodeChunkFrame(frame, n)
		if err != nil {
			return err
		}
		if r.SeriesID != other.SeriesID || r.Series != other.Series || r.Time != other.Time || r.CRS != other.CRS || !bytes.Equal(r.Body, other.Body) {
			return errors.New("WAL and chunk disagree")
		}
		return nil
	}
	return cb(n, r)
}

func (c *chunkDisk) finishOpen() error {
	if c.maxPersisted > c.last {
		return errors.New("missing WAL beyond published prefix")
	}
	if err := c.writeCatalog(c.catalog); err != nil {
		return err
	}
	c.compactWAL = true
	for _, p := range c.staleWAL {
		if err := os.Remove(p); err != nil {
			return err
		}
	}
	c.staleWAL = nil
	if err := c.cleanCatalogOrphans(); err != nil {
		return err
	}
	if c.last <= c.catalog.Prefix {
		return nil
	}
	started := time.Now()
	defer func() { c.startupCheckpoint = time.Since(started) }()
	if err := c.rotate(c.last); err != nil {
		return err
	}
	source := walReader{c: c}
	defer source.cache.close()
	segments := slices.Clone(c.segments)
	limit := max(1, c.workBytes/256)
	var batch []diskChunk
	drain := func() error {
		if len(batch) == 0 {
			return nil
		}
		err := c.flushChunks(batch, math.MinInt64)
		batch = batch[:0]
		return err
	}
	for _, s := range segments {
		for i := uint64(0); i < s.count; i++ {
			n := s.first + i
			stamp, err := c.stamp(n)
			if err != nil {
				return err
			}
			if stamp != 0 {
				c.covered[s.first]++
				continue
			}
			frame, err := source.frame(n)
			if err != nil {
				return err
			}
			t := int64(little.Uint64(frame[frameHeader+8:]))
			batch = append(batch, diskChunk{geoWindow(t), []uint64{n}})
			if len(batch) >= limit {
				if err := drain(); err != nil {
					return err
				}
			}
		}
	}
	if err := drain(); err != nil {
		return err
	}
	return c.publish(nil, nil, nil)
}

// walFrame distinguishes a valid torn tail from a complete but corrupt frame.
func walFrame(data []byte, n uint64, compact bool) ([]byte, error) {
	if !validWALPrefix(data, n, compact) {
		return nil, errors.New("invalid frame magic, version or LSN")
	}
	if len(data) < frameHeader {
		return nil, io.ErrUnexpectedEOF
	}
	if little.Uint32(data[24:]) != crc32.Checksum(data[:24], checksums) {
		return nil, errors.New("frame header checksum mismatch")
	}
	size := little.Uint64(data[12:])
	if size > uint64(len(data)-frameHeader) {
		return nil, io.ErrUnexpectedEOF
	}
	frame := data[:frameHeader+size]
	if len(frame) < frameHeader+16 || crc32.Checksum(frame[frameHeader:], checksums) != little.Uint32(frame[20:]) {
		return nil, errors.New("invalid Geo frame payload")
	}
	return frame, nil
}
