// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bufio"
	"errors"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/prometheus/prometheus/tsdb/fileutil"
)

// The GI28 index is a fixed little-endian header followed by the four original
// byte streams. All references inside a stream remain relative to its start.
// Each directory entry holds the absolute offset, byte length and CRC32C.
const (
	packedKeys = iota
	packedLSN
	packedSeries
	packedData
	packedCount
)

const (
	packedName        = "part.idx"
	packedMagic       = "GI28"
	packedVersion     = 28
	packedEntryBytes  = 20
	packedHeaderBytes = 24 + packedCount*packedEntryBytes + 4
)

var errPackedIndex = errors.New("invalid Geo part.idx")

type packedSections [packedCount][]byte

func parsePackedIndex(b []byte, count, storeID uint64) (packedSections, error) {
	var sections packedSections
	if len(b) < packedHeaderBytes || string(b[:4]) != packedMagic ||
		little.Uint32(b[4:]) != packedVersion || count == 0 || count > math.MaxInt/keyRowSize ||
		little.Uint64(b[8:]) != count || little.Uint64(b[16:]) != storeID ||
		little.Uint32(b[packedHeaderBytes-4:]) != crc32.Checksum(b[:packedHeaderBytes-4], checksums) {
		return sections, errPackedIndex
	}
	next := uint64(packedHeaderBytes)
	for i := range sections {
		row := b[24+i*packedEntryBytes:]
		off, n := little.Uint64(row), little.Uint64(row[8:])
		if off != next || n > uint64(len(b))-next || (i == packedKeys && n != count*keyRowSize) ||
			(i == packedLSN && n != count*16) || (i == packedData && n == 0) {
			return packedSections{}, errPackedIndex
		}
		next += n
		sections[i] = b[off:next:next]
	}
	if next != uint64(len(b)) {
		return packedSections{}, errPackedIndex
	}
	return sections, nil
}

func openPackedSections(dir string, p chunkPart, cache *queryMappings) (*fileutil.MmapFile, packedSections, error) {
	m, err := cache.open(filepath.Join(dir, packedName))
	if err != nil {
		return nil, packedSections{}, err
	}
	parts, err := parsePackedIndex(m.Bytes(), p.Count, p.StoreID)
	if err != nil {
		return nil, packedSections{}, errors.Join(err, cache.release(m))
	}
	return m, parts, nil
}

// Full checks are made when sealing and opening a store. A point lookup
// validates its own index and row without scanning every section.
func (v *mappedChunk) verifyPackedSections() error {
	header := v.files[0].Bytes()
	for i, b := range (packedSections{v.keys, v.lsn, v.dict, v.data}) {
		if crc32.Checksum(b, checksums) != little.Uint32(header[24+i*packedEntryBytes+16:]) {
			return errPackedIndex
		}
	}
	return nil
}

func openLSNIndex(dir string, p chunkPart) (*fileutil.MmapFile, []byte, error) {
	m, parts, err := openPackedSections(dir, p, nil)
	if err != nil {
		return nil, nil, err
	}
	return m, parts[packedLSN], nil
}

// Packed streams share one descriptor. The buffered writer batches WriteAt
// calls without materializing any complete stream in memory.
type packedStream struct {
	file        io.WriterAt
	start, size uint64
	checksum    uint32
}

func (s *packedStream) Write(b []byte) (int, error) {
	if s.start > math.MaxInt64 || s.size > math.MaxInt64-s.start || uint64(len(b)) > math.MaxInt64-s.start-s.size {
		return 0, errPackedIndex
	}
	n, err := s.file.WriteAt(b, int64(s.start+s.size))
	if err == nil && n != len(b) {
		err = io.ErrShortWrite
	}
	s.size += uint64(n)
	s.checksum = crc32.Update(s.checksum, checksums, b[:n])
	return n, err
}

type packedWriter [packedCount]packedStream

func (c *chunkDisk) newPackedWriter(n uint64) (*chunkWriter, error) {
	if n == 0 || n > (math.MaxInt64-packedHeaderBytes)/(keyRowSize+16) {
		return nil, errPackedIndex
	}
	dir, err := os.MkdirTemp(filepath.Join(c.dir, "blocks"), storePrefix(c.storeID)+"chunk-")
	if err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(dir, packedName), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o640)
	if err != nil {
		return nil, errors.Join(err, os.RemoveAll(dir))
	}
	w := &chunkWriter{dir: dir, operation: "flush", packed: &packedWriter{}}
	w.files[0] = f
	w.packed[packedKeys].start = packedHeaderBytes
	w.packed[packedLSN].start = packedHeaderBytes + n*keyRowSize
	w.packed[packedSeries].start = packedHeaderBytes + n*(keyRowSize+16)
	for i, section := range [...]int{packedData, packedLSN, packedKeys, packedSeries} {
		stream := &w.packed[section]
		stream.file = f
		w.out[i] = bufio.NewWriterSize(stream, max(1, min(16<<10, c.workBytes/16)))
	}
	return w, nil
}

func (p *packedWriter) finish(n, storeID uint64) error {
	var header [packedHeaderBytes]byte
	copy(header[:], packedMagic)
	little.PutUint32(header[4:], packedVersion)
	little.PutUint64(header[8:], n)
	little.PutUint64(header[16:], storeID)
	for i, stream := range p {
		row := header[24+i*packedEntryBytes:]
		little.PutUint64(row, stream.start)
		little.PutUint64(row[8:], stream.size)
		little.PutUint32(row[16:], stream.checksum)
	}
	little.PutUint32(header[packedHeaderBytes-4:], crc32.Checksum(header[:packedHeaderBytes-4], checksums))
	written, err := p[packedKeys].file.WriteAt(header[:], 0)
	if err == nil && written != len(header) {
		return io.ErrShortWrite
	}
	return err
}

// A staged chunk owns the original write handles until its first sync. The
// name is final from creation onward, but only the manifest confers durability.
// Readers open separate handles and may outlive a publish failure.
type stagedChunk struct {
	part   chunkPart
	files  [2]*os.File
	lsnCRC uint32
}

func (b *stagedChunk) close() {
	for i, f := range b.files {
		if f != nil {
			f.Close()
			b.files[i] = nil
		}
	}
}

func (c *chunkDisk) syncPartFile(f *os.File) error {
	started := time.Now()
	err := f.Sync()
	c.metrics.observeStorageStage("flush", "fsync", started)
	return errors.Join(err, f.Close())
}

// The two immutable files have no ordering dependency on each other.
// Join both syncs (including on failure) before syncing the directory.
// The single publisher borrows only the two already admitted handles.
func (b *stagedChunk) sync(c *chunkDisk) error {
	if b.files[0] == nil {
		return errors.New("closed staged Geo part")
	}
	index, columns := b.files[0], b.files[1]
	b.files = [2]*os.File{}
	var done chan error
	if columns != nil && c.parallelPartSync {
		done = make(chan error, 1)
		go func() { done <- c.syncPartFile(columns) }()
	}
	err := c.syncPartFile(index)
	if err == nil && c.afterSealStep != nil {
		c.afterSealStep("part-index-synced")
	}
	if columns != nil {
		switch {
		case done != nil:
			err = errors.Join(err, <-done)
		case err == nil:
			err = c.syncPartFile(columns)
		default:
			err = errors.Join(err, columns.Close())
		}
		if err == nil && c.afterSealStep != nil {
			c.afterSealStep("part-columns-synced")
		}
	}
	if err != nil {
		return err
	}
	if err := c.syncPartDirectory("flush", c.partDir(b.part)); err != nil {
		return err
	}
	if c.afterSealStep != nil {
		c.afterSealStep("block-synced")
	}
	return nil
}

// Verify the original membership certificate before contributing any counts
// to WAL coverage. Windows may contain gaps in their otherwise sorted LSNs.
func (b *stagedChunk) openLSNs(c *chunkDisk) (*fileutil.MmapFile, []byte, error) {
	m, rows, err := openLSNIndex(c.partDir(b.part), b.part)
	if err != nil {
		return nil, nil, err
	}
	if crc32.Checksum(rows, checksums) != b.lsnCRC || little.Uint64(rows) != b.part.Min ||
		little.Uint64(rows[len(rows)-16:]) != b.part.Max {
		return nil, nil, errors.Join(errPackedIndex, m.Close())
	}
	return m, rows, nil
}

func (b *stagedChunk) eachLSN(c *chunkDisk, visit func(uint64) error) (err error) {
	m, rows, err := b.openLSNs(c)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, m.Close()) }()
	var prev uint64
	for i := 0; i < len(rows); i += 16 {
		n := little.Uint64(rows[i:])
		if n <= prev {
			return errPackedIndex
		}
		if err := visit(n); err != nil {
			return err
		}
		prev = n
	}
	return nil
}

// Check each source count and merge the immutable indexes in LSN order.
// Duplicate LSNs in different windows must fail even for an open WAL segment
// whose complete coverage will only be certified at a later checkpoint.
func (c *chunkDisk) eachFlushLSN(group []*flushBatch, visit func(uint64) error) (err error) {
	if len(group) == 0 {
		return errPackedIndex
	}
	if len(group) == 1 && len(group[0].chunks) == 1 {
		b := group[0].chunks[0]
		if b.part.Count != uint64(group[0].rows) {
			return errPackedIndex
		}
		return b.eachLSN(c, visit)
	}
	n := 0
	for _, batch := range group {
		n += len(batch.chunks)
	}
	files := make([]*fileutil.MmapFile, n)
	indexes := make([][]byte, n)
	heap := make([]memoryMergeCursor, 0, n)
	opened := 0
	defer func() {
		for _, m := range files[:opened] {
			if closeErr := m.Close(); closeErr != nil {
				err = errors.Join(err, closeErr)
			}
		}
	}()
	for _, batch := range group {
		if len(batch.chunks) == 0 {
			return errPackedIndex
		}
		count := 0
		for _, chunk := range batch.chunks {
			m, rows, err := chunk.openLSNs(c)
			if err != nil {
				return err
			}
			files[opened], indexes[opened] = m, rows
			heap = append(heap, memoryMergeCursor{part: opened})
			opened++
			count += len(rows) / 16
		}
		if count != batch.rows {
			return errPackedIndex
		}
	}
	lsn := func(cur memoryMergeCursor) uint64 { return little.Uint64(indexes[cur.part][cur.at:]) }
	less := func(a, b memoryMergeCursor) bool { return lsn(a) < lsn(b) }
	for i := len(heap)/2 - 1; i >= 0; i-- {
		memoryHeapDown(heap, i, less)
	}
	var previous uint64
	for len(heap) > 0 {
		n := lsn(heap[0])
		if n <= previous {
			return errPackedIndex
		}
		if err := visit(n); err != nil {
			return err
		}
		previous = n
		heap[0].at += 16
		if heap[0].at == len(indexes[heap[0].part]) {
			heap[0] = heap[len(heap)-1]
			heap = heap[:len(heap)-1]
		}
		if len(heap) > 0 {
			memoryHeapDown(heap, 0, less)
		}
	}
	return nil
}

// Build all windows before handing off ownership. Unregistered outputs can
// be discarded on failure, whereas a staged chunk must remain readable.
func (c *chunkDisk) buildFlush(parts []*memoryPart, current int64) ([]*stagedChunk, error) {
	var chunks []*stagedChunk
	err := c.walkMemoryWindows(parts, func(inputs []memoryDiskWindow, window int64) error {
		chunk, err := c.buildPackedWindow(inputs, window, current)
		if err != nil {
			return err
		}
		chunks = append(chunks, chunk)
		return nil
	})
	if err != nil {
		for _, b := range chunks {
			b.close()
			err = errors.Join(err, os.RemoveAll(c.partDir(b.part)))
		}
		return nil, err
	}
	return chunks, nil
}

func (c *chunkDisk) buildPackedWindow(inputs []memoryDiskWindow, window, current int64) (out *stagedChunk, err error) {
	var n int
	for _, input := range inputs {
		n += len(input.order)
	}
	w, err := c.newPackedWriter(uint64(n))
	if err != nil {
		return nil, err
	}
	defer func() {
		if out == nil {
			w.abort()
		}
	}()
	expected := make([]uint64, n)
	if err := c.encodeMemoryWindow(w, inputs, expected); err != nil {
		return nil, err
	}
	started := time.Now()
	if err := w.flushColumnPage(); err != nil {
		return nil, err
	}
	if w.count != uint64(n) || w.keyCount != w.count {
		return nil, errPackedIndex
	}
	if w.native.segment != nil {
		if err := w.native.buffer.Flush(); err != nil {
			return nil, err
		}
	}
	for _, buf := range w.out {
		if err := buf.Flush(); err != nil {
			return nil, err
		}
	}
	if err := w.packed.finish(w.count, c.storeID); err != nil {
		return nil, err
	}
	c.metrics.observeStorageStage("flush", "encode", started)
	kind := "small"
	if window < current {
		kind = "delta"
	}
	p := chunkPart{
		StoreID: c.storeID, Name: strings.TrimPrefix(filepath.Base(w.dir), storePrefix(c.storeID)), Kind: kind,
		Window: window, Min: w.min, Max: w.max, Count: w.count, MinID: w.minID, MaxID: w.maxID, FirstMS: w.firstMS, LastMS: w.lastMS,
	}
	started = time.Now()
	v, err := mapChunk(w.dir, p)
	if err != nil {
		return nil, err
	}
	defer v.close()
	if err := v.check(nil); err != nil {
		return nil, err
	}
	for i, n := range expected {
		if v.n(i) != n {
			return nil, errors.New("packed Geo output differs from input LSN sequence")
		}
	}
	c.metrics.observeStorageStage("flush", "validate", started)
	return &stagedChunk{part: p, files: [2]*os.File{w.files[0], w.native.segment}, lsnCRC: w.packed[packedLSN].checksum}, nil
}
