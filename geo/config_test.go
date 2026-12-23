// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"crypto/sha256"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestLoadReceiverConfig(t *testing.T) {
	opts, _, err := LoadReceiverConfig("")
	require.NoError(t, err)
	require.Equal(t, DefaultReceiverOptions(), opts)
	require.Equal(t, runtime.GOMAXPROCS(0), opts.DecodeConcurrency)
	path := filepath.Join(t.TempDir(), "geo.yml")
	_, _, err = LoadReceiverConfig(path)
	require.ErrorIs(t, err, os.ErrNotExist)
	conf := []byte("max_observations: 321\nmetrics:\n  position:\n    geometry: point\n    max_age: 10m\n    point_attributes: {speed: float64}\n")
	require.NoError(t, os.WriteFile(path, conf, 0o600))
	opts, digest, err := LoadReceiverConfig(path)
	require.NoError(t, err)
	require.Equal(t, sha256.Sum256(conf), digest)
	require.Equal(t, 321, opts.MaxObservations)
	require.Equal(t, runtime.GOMAXPROCS(0), opts.DecodeConcurrency)
	require.Equal(t, DefaultReceiverOptions().MaxDecodedBytes, opts.MaxDecodedBytes)
	require.Equal(t, 10*time.Minute, time.Duration(*opts.Metrics["position"].MaxAge))
	require.Equal(t, "float64", opts.Metrics["position"].PointAttributes["speed"])
	require.NoError(t, os.WriteFile(path, []byte("decode_concurrency: 7\n"), 0o600))
	opts, _, err = LoadReceiverConfig(path)
	require.NoError(t, err)
	require.Equal(t, 7, opts.DecodeConcurrency)
	for _, invalid := range []string{
		"decode_concurrency: 0", "decode_concurrency: -1",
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

func TestSpatialIndexDeclarations(t *testing.T) {
	path := filepath.Join(t.TempDir(), "geo.yml")
	load := func(spatial string) (ReceiverOptions, error) {
		t.Helper()
		doc := "metrics:\n  car_location:\n    geometry: point\n    indexes:\n      spatial: " + spatial + "\n"
		require.NoError(t, os.WriteFile(path, []byte(doc), 0o600))
		opts, _, err := LoadReceiverConfig(path)
		return opts, err
	}
	for _, tc := range []struct {
		yaml, scope string
		want        time.Duration
	}{
		{"{scope: latest}", "latest", 0},
		{"{scope: all}", "all", 0},
		{"\n        scope: window\n        window: 30m", "window", 30 * time.Minute},
		{"{scope: window, window: 1ms}", "window", time.Millisecond},
		{"{scope: window, window: 1h30m}", "window", 90 * time.Minute},
	} {
		opts, err := load(tc.yaml)
		require.NoError(t, err)
		c := opts.Metrics["car_location"].Indexes.Spatial
		require.Equal(t, tc.scope, c.Scope)
		d, err := c.duration()
		require.NoError(t, err)
		require.Equal(t, tc.want, d)
	}
	for _, bad := range []string{
		"", "{}", "null", "{scope: newest}", "{scope: LATEST}", "{window: 1h}",
		"{scope: window}", "{scope: window, window: 0}", "{scope: window, window: 0m}",
		"{scope: window, window: -1s}", "{scope: window, window: soon}",
		"{scope: all, window: 1h}", "{scope: latest, window: 1h}", "{scope: all, window: ''}", "{scope: latest, window: null}",
	} {
		_, err := load(bad)
		require.ErrorContains(t, err, "car_location", bad)
		require.ErrorContains(t, err, "indexes.spatial.", bad)
	}
	for _, bad := range []string{"{scope: all, scope: latest}", "{scope: all, windows: 10m}", "latest"} {
		_, err := load(bad)
		require.Error(t, err, bad)
	}
}
