// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"crypto/sha256"
	"log/slog"
	"os"

	"github.com/prometheus/prometheus/config"
	"github.com/prometheus/prometheus/geo"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/rules"
)

// configWatch is used by the initial load and then by the single reload loop.
type configWatch struct {
	file, geoFile string
	auto          bool
	retry         bool
	appliedNative string
	appliedGeo    [sha256.Size]byte
	staged        geo.ReceiverOptions
}

func (w *configWatch) geoReloader(receiver *geo.Receiver, p parser.Parser, logger *slog.Logger) reloader {
	var digest [sha256.Size]byte
	return reloader{
		name: "geo_receiver",
		prepare: func(cfg *config.Config) error {
			var err error
			w.staged, digest, err = geo.LoadReceiverConfig(w.geoFile)
			if err != nil {
				return err
			}
			return rules.ParseFiles(cfg.RuleFiles, cfg.GlobalConfig.MetricNameValidationScheme, p, logger)
		},
		afterSuccessfulReloaders: true,
		reloader: func(*config.Config) error {
			if err := receiver.ApplyOptions(w.staged); err != nil {
				return err
			}
			w.appliedGeo = digest
			return nil
		},
	}
}

func (w *configWatch) changed() bool {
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

func (w *configWatch) apply(reload func() error) error {
	// A failed native reloader skips Geo publication. Drop the candidate
	// snapshot on that path too, including when auto-reload is disabled.
	defer func() { w.staged = geo.ReceiverOptions{} }()
	if !w.auto {
		return reload()
	}
	// Native loaders read their own files. If they change during the reload,
	// another pass is needed. The Geo digest comes from the exact bytes decoded.
	before, beforeErr := config.GenerateChecksum(w.file)
	if err := reload(); err != nil {
		w.retry = true
		return err
	}
	w.retry = false
	after, err := config.GenerateChecksum(w.file)
	if beforeErr != nil || err != nil || before != after {
		w.appliedNative = ""
	} else {
		w.appliedNative = after
	}
	return nil
}
