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
	if err := decoder.Decode(&opts); err != nil {
		return ReceiverOptions{}, [sha256.Size]byte{}, fmt.Errorf("reading Geo configuration %q: %w", path, err)
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return ReceiverOptions{}, [sha256.Size]byte{}, fmt.Errorf("expected one YAML document in Geo configuration %q", path)
	}
	if err := opts.Validate(); err != nil {
		return ReceiverOptions{}, [sha256.Size]byte{}, fmt.Errorf("invalid Geo configuration %q: %w", path, err)
	}
	return opts, [sha256.Size]byte(hash.Sum(nil)), nil
}
