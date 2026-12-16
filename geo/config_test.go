// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"crypto/sha256"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestLoadReceiverConfig(t *testing.T) {
	opts, _, err := LoadReceiverConfig("")
	require.NoError(t, err)
	require.Equal(t, DefaultReceiverOptions(), opts)
	path := filepath.Join(t.TempDir(), "geo.yml")
	_, _, err = LoadReceiverConfig(path)
	require.ErrorIs(t, err, os.ErrNotExist)
	conf := []byte("max_observations: 321\nmetrics:\n  position:\n    geometry: point\n    max_age: 10m\n    point_attributes: {speed: float64}\n")
	require.NoError(t, os.WriteFile(path, conf, 0o600))
	opts, digest, err := LoadReceiverConfig(path)
	require.NoError(t, err)
	require.Equal(t, sha256.Sum256(conf), digest)
	require.Equal(t, 321, opts.MaxObservations)
	require.Equal(t, DefaultReceiverOptions().MaxDecodedBytes, opts.MaxDecodedBytes)
	require.Equal(t, 10*time.Minute, time.Duration(*opts.Metrics["position"].MaxAge))
	require.Equal(t, "float64", opts.Metrics["position"].PointAttributes["speed"])
	for _, invalid := range []string{
		"max_members: 0", "max_observations: -1", "max_members: bogus", "bogus: 1", "metrics: []",
		"max_area_checks: 0", "metrics: {position: {geometry: polygon, point_attributes: {x: float64}}}", "metrics: {position: {geometry: triangle}}", "metrics: {position: {geometry: point, max_age: -1m}}",
		"metrics: {position: {geometry: point, observation_attributes: {crs: float64}}}",
		"geo: {metrics: {}}", "metrics: {}\nmetrics: {}", "{}\n---\n{}",
	} {
		require.NoError(t, os.WriteFile(path, []byte(invalid), 0o600))
		_, _, err := LoadReceiverConfig(path)
		require.Error(t, err, invalid)
	}
}
