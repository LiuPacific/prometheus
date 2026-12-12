// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

const (
	walStreamCount      = 4
	walBuffersPerStream = 2
	// Offsets are disposable and rebuilt during recovery. Keep the two
	// stream bits below the sign bit so offsets are always non-negative.
	walStreamShift = 60
	// A normal GWL frame starts with G. A one-byte marker therefore
	// cannot be mistaken for a valid empty segment or a torn first frame.
	walStreamMarker = "S"
)

func walStreamDir(primary string) string { return primary + ".streams" }

func walStreamPath(primary string, id int) string {
	return filepath.Join(walStreamDir(primary), strconv.Itoa(id))
}

// A stream set is authoritative only after the rename. On interruption
// before that point the empty primary is still a valid, unused segment.
func createWALStreams(primary string) (files [walStreamCount]*os.File, err error) {
	dir := primary + ".creating"
	if err = os.Mkdir(dir, 0o750); err != nil {
		return files, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, closeWALStreams(&files))
		}
	}()
	for id := range files {
		files[id], err = os.OpenFile(filepath.Join(dir, strconv.Itoa(id)), os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o640)
		if err != nil {
			return files, err
		}
	}
	if err = syncDirectory(dir); err != nil {
		return files, err
	}
	if err = os.Rename(dir, walStreamDir(primary)); err != nil {
		return files, err
	}
	return files, syncDirectory(filepath.Dir(primary))
}

func closeWALStreams(files *[walStreamCount]*os.File) (err error) {
	for i, f := range files {
		if f != nil {
			err = errors.Join(err, f.Close())
			files[i] = nil
		}
	}
	return err
}

// Remove only our known temporary files. An unexpected directory entry
// should fail the open, never be traversed or removed recursively.
func removeWALStreamDir(path string) error {
	entries, err := os.ReadDir(path)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		id, err := strconv.Atoi(entry.Name())
		if !entry.Type().IsRegular() || (entry.Name() != "merged" && (err != nil || id < 0 || id >= walStreamCount || strconv.Itoa(id) != entry.Name())) {
			return fmt.Errorf("unrecognized file in Geo WAL temporary directory %s: %s", path, entry.Name())
		}
	}
	for _, entry := range entries {
		if err := os.Remove(filepath.Join(path, entry.Name())); err != nil {
			return err
		}
	}
	return os.Remove(path)
}

// Only retire a set once the replacement WAL or the covering catalog is durable.
func retireWALStreams(primary string) error {
	retired := primary + ".retired"
	if err := os.Rename(walStreamDir(primary), retired); err != nil {
		return err
	}
	if err := syncDirectory(filepath.Dir(primary)); err != nil {
		return err
	}
	return removeWALStreamDir(retired)
}

func cleanupWALStreams(walDir string) error {
	entries, err := os.ReadDir(walDir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		base, suffix, _ := strings.Cut(e.Name(), ".")
		if suffix != "retired" && suffix != "creating" {
			continue
		}
		first, err := strconv.ParseUint(base, 10, 64)
		if err != nil || first == 0 || walName(first) != base || !e.IsDir() {
			return fmt.Errorf("invalid Geo WAL scratch directory %s", e.Name())
		}
		if err := removeWALStreamDir(filepath.Join(walDir, e.Name())); err != nil {
			return err
		}
	}
	return nil
}

func (s *walSegment) removeFiles() error {
	if s.streamed {
		if err := retireWALStreams(s.path); err != nil {
			return err
		}
	}
	return os.Remove(s.path)
}

// Called under the catalog lock, before reclamation can remove the file.
func (s *walSegment) openFrame(n uint64) (*os.File, int64, error) {
	off, err := s.offset(n)
	if err != nil {
		return nil, 0, err
	}
	path := s.path
	if s.streamed {
		id := int(off >> walStreamShift)
		if id < 0 || id >= walStreamCount {
			return nil, 0, errors.New("invalid WAL stream index")
		}
		path = walStreamPath(path, id)
		off &= (1 << walStreamShift) - 1
	}
	f, err := os.Open(path)
	return f, off, err
}
