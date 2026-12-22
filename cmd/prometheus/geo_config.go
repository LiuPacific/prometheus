// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"crypto/sha256"
	"fmt"
	"os"
	"sync"

	"github.com/prometheus/prometheus/config"
	"github.com/prometheus/prometheus/geo"
	"github.com/prometheus/prometheus/rules"
)

// Only Geo-enabled servers use this watch. Startup normally hands it to the
// single reload loop through reloadReady. Shutdown can release that gate early.
type configWatch struct {
	mu            sync.Mutex
	file, geoFile string
	auto          bool
	retry         bool
	appliedNative string
	appliedGeo    [sha256.Size]byte
	loadedRules   *ruleBatch // From publication until the final checksum, under mu.
}

func (s *geoService) ruleReloader(m *rules.Manager, url string, native reloader) reloader {
	if s == nil {
		return native
	}
	return reloader{
		name: native.name,
		prepare: func(cfg *config.Config) (func() error, error) {
			opts, digest, err := geo.LoadReceiverConfig(s.watch.geoFile)
			if err != nil {
				return nil, fmt.Errorf("loading Geo configuration: %w", err)
			}
			version, err := s.receiver.PrepareOptions(opts)
			if err != nil {
				return nil, err
			}
			batch, err := s.rules.prepare(cfg)
			if err != nil {
				return nil, err
			}
			query := s.ruleQuery(version)
			return func() error {
				s.commitMu.Lock()
				defer s.commitMu.Unlock()
				if err := s.ctx.Err(); err != nil {
					return err
				}
				return s.rules.update(s.ctx, m, cfg, url, batch, query, func() {
					version.Publish()
					s.watch.appliedGeo = digest
					if s.watch.auto {
						s.watch.loadedRules = batch
					}
				})
			}, nil
		},
	}
}

func (w *configWatch) changed() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.auto {
		return false
	}
	if w.retry {
		return true
	}
	current, err := config.GenerateChecksum(w.file)
	if err != nil || current != w.appliedNative {
		return true
	}
	if w.geoFile == "" {
		return false
	}
	data, err := os.ReadFile(w.geoFile)
	return err != nil || sha256.Sum256(data) != w.appliedGeo
}

func (s *geoService) wrapReload(reload func(func(bool)) error) func(func(bool)) error {
	if s == nil {
		return reload
	}
	w := &s.watch
	return func(callback func(bool)) error {
		w.mu.Lock()
		defer w.mu.Unlock()
		if !w.auto {
			return reload(callback)
		}
		// The main and external files are read independently. Never record
		// later bytes as applied if any of them changed during the reload.
		before, beforeErr := config.GenerateChecksum(w.file)
		if err := reload(callback); err != nil {
			w.retry = true
			return err
		}
		after, err := config.GenerateChecksum(w.file)
		// A file can change, be loaded and revert while commit is waiting.
		// Compare with the actual batch even if both outer checksums agree.
		w.retry = beforeErr != nil || err != nil || before != after || w.loadedRules == nil || w.loadedRules.changed()
		w.loadedRules = nil
		if !w.retry {
			w.appliedNative = after
		}
		return nil
	}
}
