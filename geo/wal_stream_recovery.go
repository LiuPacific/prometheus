// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/prometheus/prometheus/tsdb/fileutil"
)

// Called under the directory lock before ordinary WAL replay, including when
// changing durability modes. A published stream directory remains authoritative
// until its entire contiguous prefix is installed as a normal GWL3 segment.
func recoverWALStreams(dir string, sealed, persisted uint64) error {
	wal := filepath.Join(dir, "wal")
	entries, err := os.ReadDir(wal)
	if err != nil {
		return err
	}
	// Zero-padded names sort each stream directory immediately after its
	// primary. The next primary is a durable boundary for a closed segment.
	for i, entry := range entries {
		base, ok := strings.CutSuffix(entry.Name(), ".streams")
		if !ok {
			continue
		}
		first, err := strconv.ParseUint(base, 10, 64)
		if err != nil || first == 0 || base != walName(first) || !entry.IsDir() ||
			i == 0 || entries[i-1].Name() != base || !entries[i-1].Type().IsRegular() {
			return fmt.Errorf("invalid WAL stream directory %q", entry.Name())
		}
		var limit uint64
		if i+1 < len(entries) {
			next := entries[i+1].Name()
			limit, err = strconv.ParseUint(next, 10, 64)
			if err != nil || limit <= first || walName(limit) != next || !entries[i+1].Type().IsRegular() {
				return fmt.Errorf("invalid segment after WAL streams %q", base)
			}
		}
		if first <= sealed && (limit == 0 || limit-1 > sealed) {
			return fmt.Errorf("WAL streams %q straddle checkpoint", base)
		}
		if err := recoverStreamSegment(filepath.Join(wal, base), first, limit, persisted); err != nil {
			return fmt.Errorf("recover WAL streams %q: %w", base, err)
		}
	}
	return nil
}

func recoverStreamSegment(primary string, first, limit, persisted uint64) error {
	streamDir := walStreamDir(primary)
	entries, err := os.ReadDir(streamDir)
	if err != nil {
		return err
	}
	// Only the known files can be retired. A previous interrupted merge may
	// have left its temporary output, which is never a source of WAL frames.
	tmp := filepath.Join(streamDir, "merged")
	for i, e := range entries {
		if !e.Type().IsRegular() {
			return fmt.Errorf("invalid WAL stream file %q", e.Name())
		}
		switch {
		case i < walStreamCount && e.Name() == strconv.Itoa(i):
		case i == walStreamCount && e.Name() == "merged":
			if err := os.Remove(tmp); err != nil {
				return err
			}
		default:
			return fmt.Errorf("unexpected WAL stream file %q", e.Name())
		}
	}
	if len(entries) < walStreamCount {
		return errors.New("incomplete WAL stream directory")
	}
	out, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o640)
	if err != nil {
		return err
	}
	defer os.Remove(tmp)
	w := bufio.NewWriterSize(out, 256<<10)
	if err = mergeWALStreams(w, primary, first, limit, persisted); err == nil {
		err = w.Flush()
	}
	if err == nil {
		err = out.Sync()
	}
	if err = errors.Join(err, out.Close()); err != nil {
		return err
	}
	// A crash after rename and before retirement leaves the streams intact.
	// Repeating the merge must not replace a different, nonempty primary.
	if err := checkStreamPrimary(primary, tmp); err != nil {
		return err
	}
	if err := os.Rename(tmp, primary); err != nil {
		return err
	}
	if err := syncDirectory(filepath.Dir(primary)); err != nil {
		return err
	}
	return retireWALStreams(primary)
}

func checkStreamPrimary(primary, tmp string) error {
	info, err := os.Lstat(primary)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return errors.New("invalid WAL stream primary")
	}
	if info.Size() == 0 {
		return nil
	}
	if info.Size() == int64(len(walStreamMarker)) {
		marker, err := os.ReadFile(primary)
		if err != nil {
			return err
		}
		if string(marker) == walStreamMarker {
			return nil
		}
	}
	replacement, err := os.Stat(tmp)
	if err != nil {
		return err
	}
	if replacement.Size() != info.Size() {
		return errors.New("inconsistent WAL stream primary length")
	}
	prev, err := fileutil.OpenMmapFile(primary)
	if err != nil {
		return err
	}
	defer prev.Close()
	next, err := fileutil.OpenMmapFile(tmp)
	if err != nil {
		return err
	}
	defer next.Close()
	if !bytes.Equal(prev.Bytes(), next.Bytes()) {
		return errors.New("inconsistent WAL stream primary")
	}
	return nil
}

// Each run is a contiguous range in one writer's file. A crash can leave
// later writers ahead of an unsynced group, but no acknowledgment can cross
// that gap. Keep checking the frames after a gap for corruption.
type walStreamRun struct {
	writer      int
	first, last uint64
}

func mergeWALStreams(w io.Writer, primary string, first, limit, persisted uint64) (err error) {
	var streams, torn [walStreamCount][]byte
	for id := range streams {
		path := walStreamPath(primary, id)
		info, statErr := os.Lstat(path)
		if statErr != nil {
			return statErr
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("invalid WAL stream %q", path)
		}
		if info.Size() == 0 {
			continue
		}
		view, openErr := fileutil.OpenMmapFile(path)
		if openErr != nil {
			return openErr
		}
		defer func() { err = errors.Join(err, view.Close()) }()
		streams[id] = view.Bytes()
	}
	next, previous := first, -1
	var tail []walStreamRun
	var last uint64
	for {
		id := -1
		var n uint64
		for j, data := range streams {
			if len(data) == 0 {
				continue
			}
			if len(data) < 12 {
				size := min(4, len(data))
				if limit != 0 || string(data[:size]) != "GWL3"[:size] {
					return fmt.Errorf("invalid short WAL header in stream %d", j)
				}
				torn[j], streams[j] = data, nil
				continue
			}
			if lsn := little.Uint64(data[4:]); id == -1 || lsn < n {
				id, n = j, lsn
			}
		}
		if id == -1 {
			break
		}
		data := streams[id]
		if n < first || n <= last || string(data[:4]) != "GWL3" {
			return fmt.Errorf("invalid WAL stream %d frame at LSN %d after %d", id, n, last)
		}
		last = n
		frame, err := walFrame(data, n, true)
		if err != nil {
			if limit != 0 || !errors.Is(err, io.ErrUnexpectedEOF) {
				return fmt.Errorf("WAL stream %d LSN %d: %w", id, n, err)
			}
			torn[id], streams[id] = data, nil
			if n == next {
				if id != previous && id != (previous+1)%walStreamCount {
					return fmt.Errorf("unexpected torn WAL writer %d at LSN %d", id, n)
				}
				continue
			}
			// Keep the known LSN of a torn later group when validating
			// whether the observed tail fits the writer rotation.
		}
		if err == nil {
			streams[id] = data[len(frame):]
		}
		if n != next {
			if limit != 0 {
				return fmt.Errorf("closed WAL stream gap before %d, expected %d", n, next)
			}
			k := len(tail) - 1
			if k >= 0 && tail[k].writer == id && tail[k].last+1 == n {
				tail[k].last = n
			} else {
				if len(tail) >= walStreamCount*walBuffersPerStream-1 {
					return errors.New("WAL stream gap exceeds in-flight groups")
				}
				tail = append(tail, walStreamRun{id, n, n})
			}
			continue
		}
		if id != previous && id != (previous+1)%walStreamCount {
			return fmt.Errorf("unexpected WAL writer %d at LSN %d", id, n)
		}
		if _, err := w.Write(frame); err != nil {
			return err
		}
		next++
		previous = id
	}
	if limit != 0 {
		if next != limit {
			return fmt.Errorf("closed WAL streams end before LSN %d, expected %d", next, limit)
		}
		return nil
	}
	if next <= persisted {
		return fmt.Errorf("missing WAL stream LSN %d below persisted high water %d", next, persisted)
	}
	if !validStreamTail(next, previous, tail, torn) {
		return fmt.Errorf("invalid WAL stream gap at LSN %d", next)
	}
	return nil
}

// The first missing frame either continues the last group or starts the
// next writer's group. Its writer cannot have a complete frame after the
// hole. Other writers can be at most one ring of buffers ahead. Each skipped
// group needs at least one LSN, regardless of its byte size.
func validStreamTail(next uint64, previous int, tail []walStreamRun, torn [walStreamCount][]byte) bool {
	for _, missing := range []int{previous, (previous + 1) % walStreamCount} {
		if missing < 0 || !validWALPrefix(torn[missing], next, true) {
			continue
		}
		// A torn frame with a full sequence number pins the missing writer.
		pinned := false
		for j, data := range torn {
			if j != missing && len(data) >= 12 && little.Uint64(data[4:]) == next {
				pinned = true
			}
		}
		if pinned {
			continue
		}
		pos, id, last := 0, missing, next
		possible := true
		for _, run := range tail {
			step := (run.writer-id+walStreamCount-1)%walStreamCount + 1
			pos += step
			if run.writer == missing || pos >= walStreamCount*walBuffersPerStream || run.first-last < uint64(step) {
				possible = false
				break
			}
			id, last = run.writer, run.last
		}
		if possible {
			return true
		}
	}
	return false
}
