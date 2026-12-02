// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// Recovery scratch files and offset tables can survive an interruption even
// when the WAL segment itself was deleted. Only remove known derived files
// after validation, while the exclusive store-directory lock is held.
func (c *chunkDisk) cleanRecoveryScratch() error {
	if err := removeScratchFiles(c.dir, func(name string) bool {
		return name != filepath.Base(c.recovered.Name()) && strings.HasPrefix(name, ".replay-")
	}); err != nil {
		return err
	}
	return removeScratchFiles(filepath.Join(c.dir, "wal-index"), func(name string) bool {
		first, err := strconv.ParseUint(name, 10, 64)
		if err != nil || walName(first) != name {
			return false
		}
		_, err = os.Stat(filepath.Join(c.dir, "wal", name))
		return errors.Is(err, os.ErrNotExist)
	})
}

func removeScratchFiles(dir string, match func(string) bool) error {
	f, err := os.Open(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()
	for {
		entries, err := f.ReadDir(64)
		for _, e := range entries {
			if e.Type().IsRegular() && match(e.Name()) {
				if err := os.Remove(filepath.Join(dir, e.Name())); err != nil {
					return err
				}
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}
