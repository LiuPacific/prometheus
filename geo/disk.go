// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bytes"
	"context"
	"encoding/binary"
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

var (
	little    = binary.LittleEndian
	checksums = crc32.MakeTable(crc32.Castagnoli)
)

const frameHeader = 28

// A segment begins at a group boundary. Only uncheckpointed frames occupy
// space in the in-memory offset table.
type walSegment struct {
	first   uint64
	bytes   int64
	offsets []int64
	path    string
}

type disk struct {
	dir      string
	lock     fileutil.Releaser
	sealMu   sync.Mutex
	writerMu sync.Mutex // Serializes append, rotation, and close.
	// The catalog lock is never held across WAL writes or file synchronization.
	mu       sync.RWMutex
	active   *os.File
	segments []*walSegment
	cuts     []uint64
	last     uint64
	failed   error
	metrics  *storeMetrics

	// Tests run the seal operation in a subprocess and exit at this boundary.
	afterSealStep func(string)
}

func openDisk(dir string, recoverRecord func(uint64, Record) error) (_ *disk, err error) {
	if dir == "" {
		return nil, errors.New("empty GeoStore directory")
	}
	dir = filepath.Clean(dir)
	if err := createDirectory(dir); err != nil {
		return nil, err
	}
	lock, _, err := fileutil.Flock(filepath.Join(dir, "lock"))
	if err != nil {
		return nil, fmt.Errorf("lock GeoStore %s: %w", dir, err)
	}
	d := &disk{dir: dir, lock: lock}
	defer func() {
		if err != nil {
			err = errors.Join(err, d.close())
		}
	}()
	for _, name := range []string{"wal", "blocks"} {
		if err = os.MkdirAll(filepath.Join(dir, name), 0o750); err != nil {
			return nil, err
		}
	}
	if err = syncDirectory(dir); err != nil {
		return nil, err
	}
	manifest, err := os.ReadFile(filepath.Join(dir, "manifest"))
	if errors.Is(err, os.ErrNotExist) {
		for _, name := range []string{"blocks", "wal"} {
			entries, err := os.ReadDir(filepath.Join(dir, name))
			if err != nil {
				return nil, err
			}
			if len(entries) > 0 {
				return nil, errors.New("missing GeoStore manifest with existing storage files")
			}
		}
		if err = d.writeManifest(nil); err != nil {
			return nil, err
		}
	} else {
		if err != nil {
			return nil, err
		}
		d.cuts, err = parseManifest(manifest)
		if err != nil {
			return nil, err
		}
	}
	for _, last := range d.cuts {
		first := d.last + 1
		if err := walkGeoBlock(d.blockPath(first, last), first, last, recoverRecord); err != nil {
			return nil, err
		}
		d.last = last
	}
	entries, err := os.ReadDir(filepath.Join(dir, "wal"))
	if err != nil {
		return nil, err
	}
	sealed := d.last
	for i, e := range entries {
		first, err := strconv.ParseUint(e.Name(), 10, 64)
		if err != nil || e.IsDir() || first == 0 || walName(first) != e.Name() {
			return nil, fmt.Errorf("invalid WAL segment %q", e.Name())
		}
		path := filepath.Join(dir, "wal", e.Name())
		if first <= sealed {
			if err := os.Remove(path); err != nil {
				return nil, err
			}
			continue
		}
		if first != d.last+1 {
			return nil, fmt.Errorf("WAL gap before %s, want LSN %d", path, d.last+1)
		}
		active := i == len(entries)-1
		if err := d.recoverSegment(path, first, active, recoverRecord); err != nil {
			return nil, err
		}
	}
	if d.active == nil {
		if err := d.newSegment(d.last + 1); err != nil {
			return nil, err
		}
	}
	if err := d.cleanOrphans(); err != nil {
		return nil, err
	}
	return d, nil
}

// Clean up only files named by the block builder and manifest publisher.
// Recovery has already validated all authoritative data before this is called.
func (d *disk) cleanOrphans() error {
	known := make(map[string]bool, len(d.cuts))
	first := uint64(1)
	for _, last := range d.cuts {
		known[filepath.Base(d.blockPath(first, last))] = true
		first = last + 1
	}
	blockDir := filepath.Join(d.dir, "blocks")
	entries, err := os.ReadDir(blockDir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if !e.IsDir() || known[e.Name()] {
			continue
		}
		a, b, found := strings.Cut(e.Name(), "-")
		l, lerr := strconv.ParseUint(a, 10, 64)
		r, rerr := strconv.ParseUint(b, 10, 64)
		orphan := found && lerr == nil && rerr == nil && walName(l) == a && walName(r) == b
		if orphan || strings.HasPrefix(e.Name(), ".build-") {
			if err := os.RemoveAll(filepath.Join(blockDir, e.Name())); err != nil {
				return err
			}
		}
	}
	entries, err = os.ReadDir(d.dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if !e.IsDir() && strings.HasPrefix(e.Name(), ".manifest-") {
			if err := os.Remove(filepath.Join(d.dir, e.Name())); err != nil {
				return err
			}
		}
	}
	return nil
}

func walName(first uint64) string { return fmt.Sprintf("%020d", first) }
func (d *disk) blockPath(first, last uint64) string {
	return filepath.Join(d.dir, "blocks", walName(first)+"-"+walName(last))
}

func (d *disk) newSegment(first uint64) error {
	path := filepath.Join(d.dir, "wal", walName(first))
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o640)
	if err != nil {
		return err
	}
	if err := syncDirectory(filepath.Dir(path)); err != nil {
		f.Close()
		return err
	}
	if d.active != nil {
		if err := d.active.Close(); err != nil {
			f.Close()
			return err
		}
	}
	d.active = f
	d.mu.Lock()
	d.segments = append(d.segments, &walSegment{first: first, path: path})
	d.mu.Unlock()
	return nil
}

func (d *disk) recoverSegment(path string, first uint64, active bool, recoverRecord func(uint64, Record) error) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	keep := false
	defer func() {
		if !keep {
			f.Close()
		}
	}()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	segment := &walSegment{first: first, path: path}
	var off int64
	for off < info.Size() {
		lsn := d.last + 1
		r, size, err := readFrame(f, off, info.Size(), lsn, nil)
		if err != nil {
			if active && errors.Is(err, io.ErrUnexpectedEOF) {
				if err := f.Truncate(off); err != nil {
					return err
				}
				if err := f.Sync(); err != nil {
					return err
				}
				break
			}
			return fmt.Errorf("geo WAL %s offset %d LSN %d: %w", path, off, lsn, err)
		}
		if err := recoverRecord(lsn, r); err != nil {
			return fmt.Errorf("geo WAL %s offset %d: %w", path, off, err)
		}
		segment.offsets = append(segment.offsets, off)
		off += size
		d.last = lsn
	}
	if !active && len(segment.offsets) == 0 {
		return fmt.Errorf("empty closed WAL segment %s", path)
	}
	if active {
		if _, err := f.Seek(off, io.SeekStart); err != nil {
			return err
		}
		keep = true
		d.active = f
	}
	segment.bytes = off
	d.segments = append(d.segments, segment)
	return nil
}

func packRecord(r Record) []byte {
	p := little.AppendUint64(nil, r.SeriesID)
	p = little.AppendUint64(p, uint64(r.Time))
	p = binary.AppendUvarint(p, uint64(len(r.Series)))
	p = append(p, r.Series...)
	p = binary.AppendUvarint(p, uint64(len(r.CRS)))
	p = append(p, r.CRS...)
	return append(p, r.Body...)
}

func consumeBytes(p []byte) ([]byte, []byte, error) {
	n, k := binary.Uvarint(p)
	if k <= 0 || n > uint64(len(p)-k) {
		return nil, nil, errors.New("invalid encoded byte length")
	}
	return p[k : k+int(n)], p[k+int(n):], nil
}

func unpackRecord(p []byte) (Record, error) {
	if len(p) < 16 {
		return Record{}, errors.New("missing record identity or time")
	}
	id := little.Uint64(p)
	if id == 0 {
		return Record{}, errors.New("invalid zero series identity")
	}
	t := int64(little.Uint64(p[8:]))
	series, rest, err := consumeBytes(p[16:])
	if err != nil {
		return Record{}, err
	}
	crs, body, err := consumeBytes(rest)
	if err != nil {
		return Record{}, err
	}
	return Record{SeriesID: id, Series: string(series), Time: t, CRS: string(crs), Body: body}, nil
}

func framePrefix(lsn uint64) []byte { return little.AppendUint64([]byte("GWL2"), lsn) }

func readFrame(f *os.File, off, limit int64, lsn uint64, q *Query) (Record, int64, error) {
	var h [frameHeader]byte
	n, err := f.ReadAt(h[:], off)
	if err != nil && !errors.Is(err, io.EOF) {
		return Record{}, 0, err
	}
	prefix := framePrefix(lsn)
	if !bytes.Equal(h[:min(len(prefix), n)], prefix[:min(len(prefix), n)]) {
		return Record{}, 0, errors.New("invalid frame magic, version or LSN")
	}
	if n < len(h) {
		return Record{}, 0, io.ErrUnexpectedEOF
	}
	if little.Uint32(h[24:]) != crc32.Checksum(h[:24], checksums) {
		return Record{}, 0, errors.New("frame header checksum mismatch")
	}
	size := little.Uint64(h[12:20])
	if size > uint64(limit-off-frameHeader) {
		return Record{}, 0, io.ErrUnexpectedEOF
	}
	if size > math.MaxInt {
		return Record{}, 0, errors.New("WAL frame exceeds address space")
	}
	if q != nil {
		if err := spend(&q.left.MaxBytes, size, "bytes"); err != nil {
			return Record{}, 0, err
		}
		if err := q.reserveRead(size); err != nil {
			return Record{}, 0, err
		}
	}
	p := make([]byte, int(size))
	if _, err := f.ReadAt(p, off+frameHeader); err != nil {
		return Record{}, 0, err
	}
	if little.Uint32(h[20:24]) != crc32.Checksum(p, checksums) {
		return Record{}, 0, errors.New("frame payload checksum mismatch")
	}
	r, err := unpackRecord(p)
	if err == nil && r.SeriesID > lsn {
		return Record{}, 0, errors.New("series identity exceeds observation LSN")
	}
	return r, int64(size) + frameHeader, err
}

// appendGroup synchronizes all frames before publishing their offsets.
// An uncertain write outcome poisons this writer until recovery.
func (d *disk) appendGroup(first uint64, records []Record) error {
	d.writerMu.Lock()
	defer d.writerMu.Unlock()
	if d.failed != nil {
		return d.failed
	}
	if d.active == nil {
		return os.ErrClosed
	}
	if first != d.last+1 || len(records) == 0 {
		return errors.New("non-contiguous or empty WAL group")
	}
	for i, r := range records {
		if r.SeriesID == 0 || r.SeriesID > first+uint64(i) {
			return errors.New("invalid series identity for Geo WAL observation")
		}
	}
	if err := d.appendFrames(first, records); err != nil {
		d.failed = fmt.Errorf("geo WAL group from LSN %d: %w", first, err)
		return d.failed
	}
	return nil
}

func (d *disk) appendFrames(first uint64, records []Record) error {
	off, err := d.active.Seek(0, io.SeekCurrent)
	if err != nil {
		return err
	}
	begin := off
	offsets := make([]int64, 0, len(records))
	for i, r := range records {
		p := packRecord(r)
		h := framePrefix(first + uint64(i))
		h = little.AppendUint64(h, uint64(len(p)))
		h = little.AppendUint32(h, crc32.Checksum(p, checksums))
		h = little.AppendUint32(h, crc32.Checksum(h, checksums))
		if _, err := d.active.Write(h); err != nil {
			return err
		}
		if _, err := d.active.Write(p); err != nil {
			return err
		}
		offsets = append(offsets, off)
		off += int64(len(h) + len(p))
	}
	start := time.Now()
	err = d.active.Sync()
	if d.metrics != nil {
		d.metrics.walSync.Observe(time.Since(start).Seconds())
	}
	if err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	active := d.segments[len(d.segments)-1]
	active.offsets = append(active.offsets, offsets...)
	active.bytes += off - begin
	if m := d.metrics; m != nil {
		m.groupObservations.Observe(float64(len(records)))
		m.groupBytes.Observe(float64(off - begin))
		m.walBytes.Add(float64(off - begin))
	}
	d.last += uint64(len(records))
	return nil
}

func (d *disk) readRecord(lsn uint64) (Record, error) {
	r, _, err := d.readQueryRecord(context.Background(), lsn, nil)
	return r, err
}

func (d *disk) readQueryRecord(ctx context.Context, lsn uint64, q *Query) (Record, int, error) {
	d.mu.RLock()
	if lsn == 0 || lsn > d.last {
		d.mu.RUnlock()
		return Record{}, 0, fmt.Errorf("unknown Geo LSN %d", lsn)
	}
	b := sort.Search(len(d.cuts), func(i int) bool { return d.cuts[i] >= lsn })
	if b < len(d.cuts) {
		first := uint64(1)
		if b > 0 {
			first = d.cuts[b-1] + 1
		}
		last := d.cuts[b]
		d.mu.RUnlock()
		block, err := openGeoBlock(d.blockPath(first, last), last-first+1)
		if err != nil {
			return Record{}, 0, err
		}
		var r Record
		var count int
		if q != nil {
			r, count, err = block.queryRead(ctx, lsn-first, q)
		} else {
			r, err = block.read(lsn - first)
		}
		err = errors.Join(err, block.close())
		if err != nil {
			return Record{}, 0, fmt.Errorf("geo block %d-%d LSN %d: %w", first, last, lsn, err)
		}
		return r, count, nil
	}
	i := sort.Search(len(d.segments), func(i int) bool { return d.segments[i].first > lsn }) - 1
	s := d.segments[i]
	off := s.offsets[lsn-s.first]
	f, err := os.Open(s.path)
	d.mu.RUnlock()
	if err != nil {
		return Record{}, 0, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return Record{}, 0, err
	}
	r, _, err := readFrame(f, off, info.Size(), lsn, q)
	if err != nil {
		return Record{}, 0, fmt.Errorf("geo WAL %s offset %d LSN %d: %w", s.path, off, lsn, err)
	}
	if q == nil {
		return r, 0, nil
	}
	n, err := q.wireMemberCount(ctx, r.Body)
	return r, n, err
}

func (d *disk) sealedLSN() uint64 {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if len(d.cuts) == 0 {
		return 0
	}
	return d.cuts[len(d.cuts)-1]
}

// rotate freezes a contiguous group prefix, allowing writers to continue on a
// new segment while seal constructs its block.
func (d *disk) rotate(last uint64) error {
	d.writerMu.Lock()
	defer d.writerMu.Unlock()
	if d.active == nil {
		return os.ErrClosed
	}
	if d.failed != nil {
		return d.failed
	}
	d.mu.RLock()
	hasBoundary := slices.ContainsFunc(d.segments, func(s *walSegment) bool { return s.first == last+1 })
	d.mu.RUnlock()
	if hasBoundary {
		return nil
	}
	if d.last != last {
		return fmt.Errorf("no WAL boundary after LSN %d", last)
	}
	if err := d.newSegment(last + 1); err != nil {
		d.failed = err
		return err
	}
	return nil
}

func (d *disk) seal(last uint64) error {
	d.sealMu.Lock()
	defer d.sealMu.Unlock()
	first := d.sealedLSN() + 1
	if last < first {
		return nil
	}
	if d.metrics != nil {
		start := time.Now()
		defer func() { d.metrics.checkpoint.Observe(time.Since(start).Seconds()) }()
	}
	if err := d.rotate(last); err != nil {
		return err
	}
	final := d.blockPath(first, last)
	tmp, err := os.MkdirTemp(filepath.Dir(final), ".build-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	err = writeGeoBlock(tmp, first, last, d.readRecord)
	if err != nil {
		return err
	}
	if err := walkGeoBlock(tmp, first, last, nil); err != nil {
		return err
	}
	if d.afterSealStep != nil {
		d.afterSealStep("block-synced")
	}
	if err := os.Rename(tmp, final); err != nil {
		return err
	}
	if err := syncDirectory(filepath.Dir(final)); err != nil {
		return err
	}
	if d.afterSealStep != nil {
		d.afterSealStep("block-renamed")
	}
	cuts := append(slices.Clone(d.cuts), last)
	if err := d.writeManifest(cuts); err != nil {
		return err
	}
	if d.afterSealStep != nil {
		d.afterSealStep("manifest-synced")
	}
	d.mu.Lock()
	d.cuts = cuts
	i := sort.Search(len(d.segments), func(i int) bool { return d.segments[i].first > last })
	covered := slices.Clone(d.segments[:i])
	if d.metrics != nil {
		for _, seg := range covered {
			d.metrics.walBytes.Sub(float64(seg.bytes))
		}
	}
	d.segments = slices.Clone(d.segments[i:])
	d.mu.Unlock()
	for _, s := range covered {
		if err := os.Remove(s.path); err != nil {
			return err
		}
	}
	if d.afterSealStep != nil {
		d.afterSealStep("wal-removed")
	}
	return syncDirectory(filepath.Join(d.dir, "wal"))
}

func parseManifest(p []byte) ([]uint64, error) {
	if len(p) >= 4 && string(p[:4]) != "GMF2" {
		return nil, fmt.Errorf("unsupported GeoStore manifest signature %q", p[:4])
	}
	if len(p) < 8 || (len(p)-8)%8 != 0 || little.Uint32(p[len(p)-4:]) != crc32.Checksum(p[:len(p)-4], checksums) {
		return nil, errors.New("invalid GeoStore manifest")
	}
	var cuts []uint64
	var prev uint64
	for i := 4; i < len(p)-4; i += 8 {
		end := little.Uint64(p[i:])
		if end <= prev || end == ^uint64(0) {
			return nil, errors.New("invalid GeoStore manifest LSN order")
		}
		cuts = append(cuts, end)
		prev = end
	}
	return cuts, nil
}

func (d *disk) writeManifest(cuts []uint64) error {
	p := []byte("GMF2")
	for _, v := range cuts {
		p = little.AppendUint64(p, v)
	}
	p = little.AppendUint32(p, crc32.Checksum(p, checksums))
	tmp, err := os.CreateTemp(d.dir, ".manifest-")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err = tmp.Write(p); err == nil {
		err = tmp.Sync()
	}
	if err = errors.Join(err, tmp.Close()); err != nil {
		return err
	}
	if err = os.Rename(tmp.Name(), filepath.Join(d.dir, "manifest")); err != nil {
		return err
	}
	return syncDirectory(d.dir)
}

// Persist each new parent entry even when the configured path is several
// levels below the nearest existing directory.
func createDirectory(path string) error {
	if _, err := os.Stat(path); err == nil {
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	parent := filepath.Dir(path)
	if err := createDirectory(parent); err != nil {
		return err
	}
	if err := os.Mkdir(path, 0o750); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	return syncDirectory(parent)
}

func syncDirectory(path string) error {
	f, err := fileutil.OpenDir(path)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}

func (d *disk) close() error {
	d.sealMu.Lock()
	defer d.sealMu.Unlock()
	d.writerMu.Lock()
	defer d.writerMu.Unlock()
	var err error
	if d.active != nil {
		err = d.active.Close()
		d.active = nil
	}
	if d.lock != nil {
		err = errors.Join(err, d.lock.Release())
		d.lock = nil
	}
	return err
}
