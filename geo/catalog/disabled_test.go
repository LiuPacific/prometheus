// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

//go:build !geosqlite || !cgo

package catalog

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestStaticRequiresOptIn(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ref.sqlite")
	require.NoError(t, os.WriteFile(path, nil, 0o600))
	_, err := Load("", Config{File: path, Tables: map[string]Source{"items": {Key: "id", Fields: map[string]string{"id": "int64"}}}})
	require.ErrorContains(t, err, "CGO_ENABLED=1 and the geosqlite build tag")
}
