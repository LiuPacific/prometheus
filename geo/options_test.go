// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestWALPageWaitOptions(t *testing.T) {
	h := hostLimits{memory: 8 << 30, files: 1024}
	for _, cfg := range []StoreOptions{
		{},
		DefaultStoreOptions(),
		{GroupWait: time.Millisecond, WALInflightGroups: 11, WALSyncBatches: 2, WALSyncBytes: 500},
		{WALWriters: 2},
		{Durability: "memory"},
		{GroupWait: 3 * time.Millisecond, WALPageWait: 3 * time.Millisecond},
		{GroupWait: time.Second, WALPageWait: 3 * time.Millisecond, WALMaxBuffers: 7, WALInflightGroups: 12},
		{GroupWait: 3 * time.Millisecond, WALPageWait: 3 * time.Millisecond, WALSyncBatches: 2, WALSyncBytes: 500},
		{WALPageWait: time.Millisecond, WALInflightGroups: math.MaxInt, WALSyncBatches: math.MaxInt, WALSyncBytes: math.MaxInt},
		{WALWriters: 1, WALPageWait: time.Second},
	} {
		got, err := cfg.resolve(h)
		require.NoError(t, err)
		require.Equal(t, cfg.WALPageWait, got.WALPageWait)
		if cfg.WALPageWait == 0 {
			require.Equal(t, cfg.GroupWait, got.GroupWait)
			if cfg.WALInflightGroups != 0 {
				require.Equal(t, cfg.WALInflightGroups, got.WALInflightGroups)
				require.Equal(t, cfg.WALSyncBatches, got.WALSyncBatches)
				require.Equal(t, cfg.WALSyncBytes, got.WALSyncBytes)
			}
			continue
		}
		require.Zero(t, got.GroupWait)
		require.Equal(t, got.WALMaxBuffers, got.WALInflightGroups)
		require.Equal(t, got.WALMaxBuffers, got.WALSyncBatches)
		require.Equal(t, got.WALMaxBuffers*got.WALBufferBytes, got.WALSyncBytes)
		// Only the page pool affects fixed control storage in page mode.
		other := got
		other.WALInflightGroups++
		require.Equal(t, got.controlBytes(), other.controlBytes())
		other.WALMaxBuffers++
		require.Equal(t, walBufferControlBytes+walPageControlBytes, other.controlBytes()-got.controlBytes())
	}
	for _, cfg := range []StoreOptions{
		{WALPageWait: time.Millisecond, WALInflightGroups: -1},
		{WALPageWait: time.Millisecond, WALSyncBytes: -1},
		{WALPageWait: time.Millisecond, WALSyncBatches: -1},
	} {
		_, err := cfg.resolve(h)
		require.ErrorContains(t, err, "negative Geo WAL")
	}
	for _, cfg := range []StoreOptions{
		{WALPageWait: -time.Nanosecond},
		{WALPageWait: time.Second + time.Nanosecond},
		{WALPageWait: time.Millisecond, Durability: "memory"},
		{WALPageWait: time.Millisecond, WALWriters: 2},
	} {
		_, err := cfg.resolve(h)
		require.ErrorContains(t, err, "wal-page-wait")
	}
}

func TestGeoMemoryPolicy(t *testing.T) {
	const gib = 1 << 30
	for _, tc := range []struct {
		host, cgroup uint64
		want         int
	}{
		{32 * gib, 8 * gib, 8 * gib}, {8 * gib, 32 * gib, 8 * gib}, {8 * gib, 0, 8 * gib}, {0, 8 * gib, 8 * gib}, {8 * gib, math.MaxUint64, 8 * gib}, {0, 0, 0},
	} {
		require.Equal(t, tc.want, effectiveMemory(tc.host, tc.cgroup))
	}
	h := hostLimits{memory: 8 * gib, files: 1024}
	for _, o := range []StoreOptions{{}, DefaultStoreOptions()} {
		cfg, err := o.resolve(h)
		require.NoError(t, err)
		require.Equal(t, 60, cfg.MemoryPercent)
		require.Equal(t, 5153960755, cfg.MemoryBytes)
		require.Equal(t, h.memory, cfg.MemoryBaseBytes())
	}
	fixed := StoreOptions{MemoryBytes: 260 << 20, MemoryPercent: 45}
	cfg, err := fixed.resolve(h)
	require.NoError(t, err)
	require.Equal(t, 260<<20, cfg.MemoryBytes)
	require.Zero(t, cfg.MemoryPercent)
	cfg, err = (StoreOptions{MemoryPercent: 45}).resolve(h)
	require.NoError(t, err)
	require.Equal(t, h.memory*45/100, cfg.MemoryBytes)
	for _, o := range []StoreOptions{{MemoryPercent: -1}, {MemoryPercent: 100}, {MemoryBytes: h.memory}, {MemoryBytes: 1024}} {
		_, err := o.resolve(h)
		require.Error(t, err)
	}
	h.memory = 0
	_, err = DefaultStoreOptions().resolve(h)
	require.ErrorContains(t, err, "memory-bytes")
	_, err = fixed.resolve(h)
	require.NoError(t, err)
}

func TestGeoMemoryAvailable(t *testing.T) {
	const gib = 1 << 30
	proc, root := t.TempDir(), t.TempDir()
	write := func(path, data string) {
		t.Helper()
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o700))
		require.NoError(t, os.WriteFile(path, []byte(data+"\n"), 0o600))
	}
	probe := func() hostLimits {
		h := hostLimits{memory: 32 * gib, files: 1024}
		h.detectAvailable(proc, root)
		return h
	}
	check := func(opt StoreOptions, bytes int, source string) {
		t.Helper()
		cfg, err := opt.resolve(probe())
		require.NoError(t, err)
		require.Equal(t, source, cfg.MemoryBaseSource())
		require.Equal(t, bytes, cfg.MemoryBaseBytes())
		require.Equal(t, bytes*60/100, cfg.MemoryBytes)
	}
	auto := DefaultStoreOptions()
	check(auto, 32*gib, "capacity")
	write(filepath.Join(proc, "meminfo"), "MemTotal: 33554432 kB\nMemAvailable: 8388608 kB")
	check(auto, 8*gib, "memavailable")
	write(filepath.Join(proc, "self", "cgroup"), "0::/tenant/server")
	write(filepath.Join(root, "tenant", "server", "memory.max"), "max")
	write(filepath.Join(root, "tenant", "memory.max"), "17179869184")
	write(filepath.Join(root, "tenant", "memory.current"), "11811160064")
	write(filepath.Join(root, "tenant", "memory.stat"), "file 2147483648\ninactive_file 1073741824")
	check(auto, 6*gib, "cgroup-v2")
	check(StoreOptions{MemoryBase: "capacity"}, 16*gib, "capacity")
	write(filepath.Join(proc, "meminfo"), "MemAvailable: 4194304 kB")
	check(auto, 4*gib, "memavailable")
	write(filepath.Join(root, "tenant", "memory.current"), "19327352832")
	_, err := auto.resolve(probe())
	require.ErrorContains(t, err, "memory-bytes")
	fixed, err := (StoreOptions{MemoryBytes: 256 << 20}).resolve(probe())
	require.NoError(t, err)
	require.Equal(t, 256<<20, fixed.MemoryBytes)
	_, err = (StoreOptions{MemoryBase: "unknown"}).resolve(probe())
	require.ErrorContains(t, err, "memory-base")

	write(filepath.Join(proc, "self", "cgroup"), "0::/../bad")
	write(filepath.Join(proc, "meminfo"), "MemAvailable: 0 kB")
	_, err = auto.resolve(probe())
	require.ErrorContains(t, err, "memory-bytes")
	write(filepath.Join(proc, "meminfo"), "MemAvailable: 18446744073709551615 kB")
	check(auto, 32*gib, "capacity")
}

func TestIndependentStageDefaults(t *testing.T) {
	h := hostLimits{memory: 8 << 30, files: 1024}
	opts := StoreOptions{MemoryBytes: 256 << 20}
	a, err := opts.resolve(h)
	require.NoError(t, err)
	require.Equal(t, 1<<20, a.MemoryPartTargetBytes)
	require.Equal(t, a.goals[partStage]/(2*a.MemoryPartsTargetCount), a.MemoryPartTargetBytes)
	require.Equal(t, 8<<20, a.MemoryPartMaxBytes)
	opts.MemoryPartsBytes = 64 << 20
	opts.ActiveHeadBytes = 120 << 20
	opts.FrozenHeadBytes = 130 << 20
	b, err := opts.resolve(h)
	require.NoError(t, err)
	require.Equal(t, a.MemoryPartTargetBytes, b.MemoryPartTargetBytes, "same target within different hard limits")
	require.Equal(t, 4<<20, b.MemoryPartMaxBytes)
	require.Equal(t, a.FlushBatchBytes, b.FlushBatchBytes)
	require.Equal(t, a.FlushWorkBytes, b.FlushWorkBytes)
	require.Equal(t, a.WALInflightBytes, b.WALInflightBytes)
	require.Equal(t, a.WALBufferBytes, b.WALBufferBytes)
	require.Equal(t, a.BackgroundBytes, b.BackgroundBytes)
	opts.MemoryPartTargetBytes = 10 << 20
	opts.MemoryPartMaxBytes = 15 << 20
	opts.FlushBatchBytes = 4096
	opts.FlushWorkBytes = 2 << 20
	opts.WALBuffers = 10
	opts.WALWriters = 2
	b, err = opts.resolve(h)
	require.NoError(t, err)
	require.Equal(t, 10<<20, b.MemoryPartTargetBytes)
	require.Equal(t, 15<<20, b.MemoryPartMaxBytes)
	require.Equal(t, 5, b.WALSyncBatches)
	require.Equal(t, 4096, b.FlushBatchBytes)
	require.Equal(t, 2<<20, b.FlushWorkBytes)
}
