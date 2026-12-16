// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"

	"go.yaml.in/yaml/v2"

	"github.com/prometheus/prometheus/geo/catalog"
)

// LoadReceiverConfig reads a single strict YAML document over receiver defaults.
// The digest identifies the exact bytes used for these options during auto-reload.
// An omitted path uses the defaults and declares no metrics.
func LoadReceiverConfig(path string) (ReceiverOptions, [sha256.Size]byte, error) {
	opts := DefaultReceiverOptions()
	if path == "" {
		return opts, [sha256.Size]byte{}, nil
	}
	f, err := os.Open(path)
	if err != nil {
		return ReceiverOptions{}, [sha256.Size]byte{}, err
	}
	defer f.Close()
	hash := sha256.New()
	decoder := yaml.NewDecoder(io.TeeReader(f, hash))
	decoder.SetStrict(true)
	doc := struct {
		ReceiverOptions `yaml:",inline"`
		Static          *catalog.Config `yaml:"static,omitempty"`
	}{ReceiverOptions: opts}
	if err := decoder.Decode(&doc); err != nil {
		return ReceiverOptions{}, [sha256.Size]byte{}, fmt.Errorf("reading Geo configuration %q: %w", path, err)
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return ReceiverOptions{}, [sha256.Size]byte{}, fmt.Errorf("expected one YAML document in Geo configuration %q", path)
	}
	opts = doc.ReceiverOptions
	if err := opts.Validate(); err != nil {
		return ReceiverOptions{}, [sha256.Size]byte{}, fmt.Errorf("invalid Geo configuration %q: %w", path, err)
	}
	if doc.Static != nil {
		for layer, source := range doc.Static.Layers {
			for name, attribute := range source.Coverage {
				metric, ok := opts.Metrics[name]
				if !ok || metric.Geometry != "multipoint" || (attribute != "*" && metric.ObservationAttributes[attribute] != "string") {
					return ReceiverOptions{}, [sha256.Size]byte{}, fmt.Errorf("static layer %q: coverage for %q requires a multipoint metric and a string observation attribute or *", layer, name)
				}
			}
		}
		opts.catalog, err = catalog.Load(path, *doc.Static)
		if err != nil {
			return ReceiverOptions{}, [sha256.Size]byte{}, fmt.Errorf("loading static data: %w", err)
		}
	}
	return opts, [sha256.Size]byte(hash.Sum(nil)), nil
}
