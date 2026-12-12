// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bufio"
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
	streamed  bool // A logical segment with four physical WAL streams.
	first     uint64
	bytes     int64
	torn      bool // Incomplete source tail, retained until the new root is durable.
	offsets   []int64
	locations *os.File // Disposable on-disk offset index for GMF3.
	count     uint64
	path      string
}

type disk struct {
	dir      string
	lock     fileutil.Releaser
	sealMu   sync.Mutex
	writerMu sync.Mutex // Serializes append, rotation, and close.
	// The catalog lock is never held across WAL writes or file synchronization.
	mu            sync.RWMutex
	active        *os.File
	segments      []*walSegment
	cuts          []uint64
	last          uint64
	lastDefinedID uint64
	seriesNames   map[uint64]string // Immutable bindings. Published with WAL offsets under mu.
	failed        error
	metrics       *storeMetrics
	v3            *chunkDisk

	// Tests run the seal operation in a subprocess and exit at this boundary.
	afterSealStep func(string)
}

func openDisk(dir string, recoverRecord func(uint64, Record) error) (_ *disk, err error) {
	if dir == "" {
		return nil, errors.New("empty GeoStore directory")
	}
	return openDiskFormat(dir, recoverRecord, nil)
}

func openDiskFormat(dir string, recoverRecord func(uint64, Record) error, chunks *chunkDisk) (_ *disk, err error) {
	dir = filepath.Clean(dir)
	if err := createDirectory(dir); err != nil {
		return nil, err
	}
	lock, _, err := fileutil.Flock(filepath.Join(dir, "lock"))
	if err != nil {
		return nil, fmt.Errorf("lock GeoStore %s: %w", dir, err)
	}
	d := &disk{dir: dir, lock: lock, v3: chunks}
	var definitions int
	if chunks != nil {
		chunks.disk = d
		d.seriesNames = make(map[uint64]string)
		// Blocks are visited by window, not by LSN. A first observation may
		// appear later in the traversal than another row of the same series.
		forward := make(map[string]uint64)
		visit := recoverRecord
		recoverRecord = func(n uint64, r Record) error {
			if r.Series == "" || r.SeriesID == 0 || r.SeriesID > n {
				return fmt.Errorf("invalid series ID at LSN %d", n)
			}
			if name, ok := d.seriesNames[r.SeriesID]; ok {
				if name != r.Series {
					return fmt.Errorf("inconsistent labels for series ID %d", r.SeriesID)
				}
				r.Series = name
			} else {
				if id := forward[r.Series]; id != 0 && id != r.SeriesID {
					return fmt.Errorf("inconsistent series ID at LSN %d", n)
				}
				forward[r.Series], d.seriesNames[r.SeriesID] = r.SeriesID, r.Series
			}
			if r.SeriesID == n {
				definitions++
				d.lastDefinedID = max(d.lastDefinedID, n)
			}
			return visit(n, r)
		}
	}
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
	root := filepath.Join(dir, "manifest")
	_, err = os.Stat(root)
	if errors.Is(err, os.ErrNotExist) {
		for _, name := range []string{"wal", "blocks"} {
			if err = eachEntry(filepath.Join(dir, name), func(os.DirEntry) error { return errors.New("missing GeoStore manifest with existing storage files") }); err != nil {
				return nil, err
			}
		}
		if err = d.writeManifest(nil); err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	}
	loadLegacy := func(last uint64) error {
		first := d.last + 1
		var readErr error
		if chunks != nil {
			readErr = chunks.walkLegacy(first, last, recoverRecord)
		} else {
			readErr = walkGeoBlock(d.blockPath(first, last), first, last, recoverRecord)
		}
		if readErr != nil {
			return readErr
		}
		d.last = last
		return nil
	}
	if chunks != nil {
		if err = chunks.loadCatalog(root); err != nil {
			return nil, fmt.Errorf("invalid GeoStore manifest: %w", err)
		}
		for last, e := range chunks.catalog.legacy() {
			if e != nil {
				return nil, e
			}
			if e = loadLegacy(last); e != nil {
				return nil, e
			}
		}
	} else {
		manifest, e := os.ReadFile(root)
		if e != nil {
			return nil, e
		}
		d.cuts, e = parseManifest(manifest)
		if e != nil {
			return nil, e
		}
		for _, last := range d.cuts {
			if e = loadLegacy(last); e != nil {
				return nil, e
			}
		}
	}
	sealed := d.last
	if chunks != nil {
		if err = chunks.validateParts(recoverRecord); err != nil {
			return nil, err
		}
		if chunks.catalog.Prefix > sealed {
			sealed = chunks.catalog.Prefix
		}
		d.last = sealed
		if chunks.nativeFormat && !chunks.catalog.WALActive {
			d.last = max(d.last, chunks.maxPersisted)
		}
		if err = cleanupWALStreams(filepath.Join(dir, "wal")); err != nil {
			return nil, err
		}
		if err = recoverWALStreams(dir, sealed, chunks.maxPersisted); err != nil {
			return nil, err
		}
	}
	entries, err := os.ReadDir(filepath.Join(dir, "wal"))
	if err != nil {
		return nil, err
	}
	for i, e := range entries {
		first, err := strconv.ParseUint(e.Name(), 10, 64)
		if err != nil || e.IsDir() || first == 0 || walName(first) != e.Name() {
			return nil, fmt.Errorf("invalid WAL segment %q", e.Name())
		}
		path := filepath.Join(dir, "wal", e.Name())
		if chunks != nil && chunks.nativeFormat && !chunks.catalog.WALActive && first > sealed {
			// A switch can leave its next empty segment, or the retired
			// writer's final, incomplete frame. No complete record is legal.
			if first != d.last+1 || i+1 != len(entries) {
				return nil, errors.New("unexpected WAL in memory-mode GeoStore")
			}
			if err = d.recoverSegment(path, first, true, true, func(uint64, Record) error {
				return errors.New("unexpected WAL in memory-mode GeoStore")
			}); err != nil {
				return nil, err
			}
			continue
		}
		if first <= sealed {
			if chunks != nil {
				if i+1 == len(entries) && !chunks.nativeFormat {
					return nil, errors.New("missing active WAL after recovered prefix")
				}
				if err := chunks.verifyCoveredSegment(path, first, sealed); err != nil {
					return nil, err
				}
				chunks.staleWAL = append(chunks.staleWAL, path)
				continue
			}
			if err := os.Remove(path); err != nil {
				return nil, err
			}
			continue
		}
		if first != d.last+1 {
			return nil, fmt.Errorf("WAL gap before %s, want LSN %d", path, d.last+1)
		}
		active := i == len(entries)-1
		allowTorn := active
		if !active && chunks != nil && chunks.durability != "" && i+2 == len(entries) {
			// An interrupted migration may already have created the next
			// empty segment. Its name must still match the boundary below.
			st, err := entries[i+1].Info()
			if err != nil {
				return nil, err
			}
			allowTorn = st.Size() == 0
		}
		recoverOne := recoverRecord
		if chunks != nil {
			recoverOne = func(n uint64, r Record) error { return chunks.recoverWAL(n, r, recoverRecord) }
		}
		if err := d.recoverSegment(path, first, active, allowTorn, recoverOne); err != nil {
			return nil, err
		}
	}
	if chunks != nil && (chunks.durability != "" || chunks.nativeFormat) {
		// A fresh memory-mode store has neither a recovery log nor an empty
		// active segment. Older roots still require their first definitions.
		if !chunks.nativeFormat && definitions != len(d.seriesNames) {
			return nil, errors.New("missing first observation for recovered Geo series ID")
		}
		if chunks.nativeFormat && chunks.catalog.WALActive && d.active == nil {
			return nil, errors.New("missing active Geo WAL segment")
		}
		if err := chunks.finishNativeOpen(); err != nil {
			return nil, err
		}
		return d, nil
	}
	if d.active == nil {
		if err := d.newSegment(d.last + 1); err != nil {
			return nil, err
		}
	}
	if chunks != nil {
		if definitions != len(d.seriesNames) {
			return nil, errors.New("missing first observation for recovered Geo series ID")
		}
		if err = chunks.finishOpen(); err != nil {
			return nil, err
		}
	}
	if chunks == nil {
		if err := d.cleanOrphans(); err != nil {
			return nil, err
		}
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
	seg := &walSegment{first: first, path: path}
	if err := d.initLocations(seg); err != nil {
		f.Close()
		return err
	}
	d.active = f
	d.mu.Lock()
	d.segments = append(d.segments, seg)
	d.mu.Unlock()
	return nil
}

func (d *disk) recoverSegment(path string, first uint64, active, allowTorn bool, recoverRecord func(uint64, Record) error) error {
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
	if err := d.initLocations(segment); err != nil {
		return err
	}
	var offsets *bufio.Writer
	segmentPublished := false
	defer func() {
		if !segmentPublished && segment.locations != nil {
			segment.locations.Close()
		}
	}()
	if segment.locations != nil {
		offsets = bufio.NewWriter(segment.locations)
	}
	var view *fileutil.MmapFile
	if d.v3 != nil && info.Size() > 0 {
		view, err = fileutil.OpenMmapFile(path)
		if err != nil {
			return err
		}
		defer func() {
			if view != nil {
				view.Close()
			}
		}()
	}
	var off int64
	for off < info.Size() {
		lsn := d.last + 1
		var r Record
		var size int64
		if view == nil {
			r, size, err = d.readFrame(f, off, info.Size(), lsn, nil)
		} else {
			var frame []byte
			frame, err = walFrame(view.Bytes()[off:], lsn, d.v3.compactWAL)
			if err == nil {
				r, err = d.decodeWALRecord(string(frame[:4]), lsn, frame[frameHeader:])
				size = int64(len(frame))
			}
		}
		if err != nil {
			if allowTorn && errors.Is(err, io.ErrUnexpectedEOF) {
				if d.v3 != nil && (d.v3.nativeFormat || d.v3.durability != "") {
					segment.torn = true
					break
				}
				if view != nil {
					if err := view.Close(); err != nil {
						return err
					}
					view = nil
				}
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
		if offsets != nil {
			var b [8]byte
			little.PutUint64(b[:], uint64(off))
			if _, err := offsets.Write(b[:]); err != nil {
				return err
			}
		} else {
			segment.offsets = append(segment.offsets, off)
		}
		segment.count++
		off += size
		d.last = lsn
	}
	if offsets != nil {
		if err := offsets.Flush(); err != nil {
			return err
		}
	}
	if !active && segment.count == 0 {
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
	segmentPublished = true
	return nil
}

func packRecord(r Record) []byte { return appendPackedRecord(nil, r) }
func appendPackedRecord(p []byte, r Record) []byte {
	p = little.AppendUint64(p, r.SeriesID)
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

// decodeWALRecord returns a body borrowing the supplied payload. Reference
// frames use the immutable, previously registered full label key.
func (d *disk) decodeWALRecord(version string, n uint64, payload []byte) (Record, error) {
	r, err := unpackRecord(payload)
	if err != nil {
		return Record{}, err
	}
	if r.SeriesID > n {
		return Record{}, errors.New("series identity exceeds observation LSN")
	}
	if version == "GWL3" {
		if d.v3 == nil || !d.v3.compactWAL {
			return Record{}, errors.New("GWL3 record without a GMF4 manifest")
		}
		if r.SeriesID == n {
			if r.Series == "" {
				return Record{}, errors.New("missing first-frame Geo series definition")
			}
		} else {
			if r.Series != "" {
				return Record{}, errors.New("repeated definition in Geo reference frame")
			}
			d.mu.RLock()
			r.Series = d.seriesNames[r.SeriesID]
			d.mu.RUnlock()
			if r.Series == "" {
				return Record{}, fmt.Errorf("unknown Geo series ID %d", r.SeriesID)
			}
		}
	}
	return r, nil
}

func validWALPrefix(data []byte, n uint64, compact bool) bool {
	var prefix [12]byte
	copy(prefix[:], "GWL2")
	little.PutUint64(prefix[4:], n)
	length := min(len(data), len(prefix))
	if bytes.Equal(data[:length], prefix[:length]) {
		return true
	}
	prefix[3] = '3'
	return compact && bytes.Equal(data[:length], prefix[:length])
}

func framePrefix(lsn uint64) []byte { return little.AppendUint64([]byte("GWL2"), lsn) }

func (d *disk) readFrame(f *os.File, off, limit int64, lsn uint64, q *Query) (Record, int64, error) {
	var h [frameHeader]byte
	n, err := f.ReadAt(h[:], off)
	if err != nil && !errors.Is(err, io.EOF) {
		return Record{}, 0, err
	}
	if !validWALPrefix(h[:n], lsn, d.v3 != nil && d.v3.compactWAL) {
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
	r, err := d.decodeWALRecord(string(h[:4]), lsn, p)
	if err == nil && q != nil && string(h[:4]) == "GWL3" && r.SeriesID != lsn {
		// Preserve the quota on logical record size from the full-label WAL.
		extra := uint64(walRecordSize(r, true) - walRecordSize(r, false))
		if err = spend(&q.left.MaxBytes, extra, "bytes"); err == nil {
			err = q.reserveRead(extra)
		}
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
		if d.v3 != nil {
			if r.Series == "" {
				return errors.New("empty Geo series labels")
			}
			var name string
			if r.SeriesID < first {
				name = d.seriesNames[r.SeriesID]
			} else {
				def := records[r.SeriesID-first]
				if def.SeriesID == r.SeriesID {
					name = def.Series
				}
			}
			if name != r.Series {
				return fmt.Errorf("unknown or inconsistent Geo series ID %d", r.SeriesID)
			}
		}
	}
	d.mu.RLock()
	rotateNow := d.v3 != nil && d.segments[len(d.segments)-1].bytes >= 16<<20
	d.mu.RUnlock()
	if rotateNow {
		if err := d.newSegment(first); err != nil {
			d.failed = err
			return err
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
	d.mu.RLock()
	active := d.segments[len(d.segments)-1]
	d.mu.RUnlock()
	var frameOffsets []int64
	var locationBytes []byte
	if active.locations != nil {
		locationBytes = make([]byte, 0, 8*len(records))
	} else {
		frameOffsets = make([]int64, 0, len(records))
	}
	version := "GWL2"
	if d.v3 != nil {
		version = "GWL3"
	}
	// Encode several frames directly into one buffer.
	scratchLimit := 256 << 10
	if d.v3 != nil {
		scratchLimit = d.v3.workBytes / 16
	}
	out := bufio.NewWriterSize(d.active, min(32768, max(256, len(records)*128)))
	for i, r := range records {
		n, err := writeWALFrame(out, first+uint64(i), r, version, scratchLimit)
		if err != nil {
			return err
		}
		if active.locations != nil {
			locationBytes = little.AppendUint64(locationBytes, uint64(off))
		} else {
			frameOffsets = append(frameOffsets, off)
		}
		off += int64(n)
	}
	if err := out.Flush(); err != nil {
		return err
	}
	if active.locations != nil {
		if _, err := active.locations.Write(locationBytes); err != nil {
			return err
		}
	}
	start := time.Now()
	err = d.active.Sync()
	if d.metrics != nil {
		d.metrics.walSync.Observe(time.Since(start).Seconds())
	}
	if err != nil {
		return err
	}
	if d.metrics != nil {
		d.metrics.walWriterSyncs.WithLabelValues("0").Inc()
	}
	d.recordGroup(active, first, records, off-begin, frameOffsets)
	return nil
}

// Both serial and pipelined writers publish offsets only after durability.
func (d *disk) recordGroup(active *walSegment, first uint64, records []Record, size int64, frameOffsets []int64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.v3 != nil {
		for i, r := range records {
			if r.SeriesID == first+uint64(i) {
				d.seriesNames[r.SeriesID] = r.Series
				d.lastDefinedID = r.SeriesID
			}
		}
	}
	active.offsets = append(active.offsets, frameOffsets...)
	active.count += uint64(len(records))
	active.bytes += size
	if m := d.metrics; m != nil {
		m.groupObservations.Observe(float64(len(records)))
		m.groupBytes.Observe(float64(size))
		m.walBytes.Add(float64(size))
	}
	d.last += uint64(len(records))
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
	if i < 0 {
		d.mu.RUnlock()
		return Record{}, 0, errWALReclaimed
	}
	s := d.segments[i]
	f, off, err := s.openFrame(lsn)
	d.mu.RUnlock()
	if err != nil {
		return Record{}, 0, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return Record{}, 0, err
	}
	r, _, err := d.readFrame(f, off, info.Size(), lsn, q)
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
	for _, seg := range d.segments {
		if seg.locations != nil {
			err = errors.Join(err, seg.locations.Close())
			seg.locations = nil
		}
	}
	if d.lock != nil {
		err = errors.Join(err, d.lock.Release())
		d.lock = nil
	}
	return err
}
