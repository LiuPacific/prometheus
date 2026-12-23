// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"
	"runtime"
	"testing"
	"time"

	"github.com/alecthomas/kingpin/v2"
	"github.com/stretchr/testify/require"

	"github.com/prometheus/prometheus/geo"
)

func TestGeoQuotaFlags(t *testing.T) {
	before := serverOnlyFlags
	defer func() { serverOnlyFlags = before }()
	parse := func(args ...string) (geoFlags, geo.StoreOptions, error) {
		var opts geo.StoreOptions
		app := kingpin.New("geo", "")
		flags := registerGeoFlags(app, &opts)
		_, err := app.Parse(args)
		if err == nil {
			err = flags.check()
		}
		return flags, opts, err
	}
	flags, opts, err := parse("--storage.geo.memory-policy=fixed", "--storage.geo.memory-bytes=268435456", "--storage.geo.memory-percent=45",
		"--storage.geo.decode-min-percent=1.25", "--storage.geo.decode-percent=5.01",
		"--storage.geo.write-queue-min-percent=1", "--storage.geo.write-queue-min-bytes=524288",
		"--storage.geo.write-queue-percent=11", "--storage.geo.write-queue-bytes=2097152",
		"--storage.geo.wal-buffers-bytes=4194307", "--storage.geo.wal-buffers-min-percent=0.10",
		"--storage.geo.recovery-min-percent=0.25", "--storage.geo.recovery-percent=20",
		"--storage.geo.query-cache-min-percent=0.50", "--storage.geo.query-cache-percent=10")
	require.NoError(t, err)
	require.Zero(t, opts.DecodeWaiters, "defer until the CPU quota has been applied")
	s, err := geo.Open(t.TempDir(), opts)
	require.NoError(t, err)
	defer s.Close()
	settings := s.Settings()
	require.Equal(t, "fixed", settings.MemoryPolicy)
	effective := flags.effective(settings)
	require.Equal(t, fmt.Sprintf("%d (auto)", 128*runtime.GOMAXPROCS(0)), effective["decode-waiters"])
	require.Equal(t, "200ms (auto)", effective["decode-wait"])
	require.Equal(t, "3ms (auto)", effective["wal-page-wait"])
	require.Equal(t, "0s (overridden by wal-page-wait)", effective["group-wait"])
	require.Equal(t, "45 (overridden by memory-bytes)", effective["memory-percent"])
	require.Equal(t, 268435456*125/10000, effective["decode-min-bytes"])
	require.Equal(t, 268435456*501/10000, effective["decode-bytes"])
	require.Equal(t, 524288, effective["write-queue-min-bytes"])
	require.Equal(t, "1 (overridden by write-queue-min-bytes)", effective["write-queue-min-percent"])
	require.Equal(t, "11 (overridden by write-queue-bytes)", effective["write-queue-percent"])
	require.Equal(t, 4<<20, effective["wal-buffers-min-bytes"])
	require.Equal(t, 4<<20, effective["wal-buffers-bytes"])
	require.Equal(t, 4<<20, effective["wal-buffers-initial-bytes"])
	require.Equal(t, "4 (auto)", effective["wal-max-buffers"])
	require.Equal(t, 268435456/400, effective["recovery-min-bytes"])
	require.Equal(t, 268435456/5, effective["recovery-bytes"])
	require.Equal(t, 268435456/200, effective["query-cache-min-bytes"])
	require.Equal(t, 268435456/10, effective["query-cache-bytes"])
	for _, name := range []string{"online-minimum-bytes", "recovery-minimum-bytes", "progress-bytes", "memory-parts-initial-bytes"} {
		require.Positive(t, effective[name], name)
	}
	opts.StageQuotas["decode"] = geo.StageQuota{MinBytes: 1}
	delete(settings.StageQuotas, "decode")
	require.Equal(t, "1.25", s.Settings().StageQuotas["decode"].MinPercent)

	flags, opts, err = parse("--storage.geo.memory-bytes=268435456", "--storage.geo.wal-max-buffers=16", "--storage.geo.wal-buffers-bytes=16777216",
		"--storage.geo.group-wait=3ms", "--storage.geo.wal-page-wait=3ms", "--storage.geo.wal-inflight-groups=2", "--storage.geo.wal-sync-batches=3", "--storage.geo.wal-sync-bytes=512")
	require.NoError(t, err)
	adaptive, err := geo.Open(t.TempDir(), opts)
	require.NoError(t, err)
	defer adaptive.Close()
	require.True(t, adaptive.Settings().ParallelParts)
	require.True(t, adaptive.Settings().SeriesPages)
	require.Equal(t, (256<<20)/5, adaptive.Settings().QueryCacheBytes)
	effective = flags.effective(adaptive.Settings())
	require.Equal(t, 3*time.Millisecond, effective["wal-page-wait"])
	require.Zero(t, adaptive.Settings().GroupWait)
	require.Equal(t, "0s (overridden by wal-page-wait)", effective["group-wait"])
	require.Equal(t, 2, opts.WALInflightGroups)
	require.Equal(t, 3, opts.WALSyncBatches)
	require.Equal(t, 512, opts.WALSyncBytes)
	for _, name := range []string{"wal-inflight-groups", "wal-sync-batches", "wal-sync-bytes"} {
		require.Equal(t, "page mode ignores "+name, effective[name])
	}
	require.Equal(t, 16, effective["wal-max-buffers"])
	require.Equal(t, "1048576 (auto)", effective["wal-buffer-bytes"])
	require.Equal(t, 4<<20, effective["wal-buffers-initial-bytes"])
	require.Equal(t, 16<<20, effective["wal-buffers-bytes"])
	for _, tc := range []struct {
		flags []string
		cache int
	}{
		{[]string{"--storage.geo.memory-bytes=134217728"}, 0},
		{[]string{"--storage.geo.memory-bytes=268435456", "--no-storage.geo.series-pages"}, 0},
		{[]string{"--storage.geo.memory-bytes=268435456", "--no-storage.geo.series-pages", "--storage.geo.query-cache-bytes=1048576"}, 1 << 20},
	} {
		_, settings, err := parse(tc.flags...)
		require.NoError(t, err)
		db, err := geo.Open(t.TempDir(), settings)
		require.NoError(t, err)
		require.Equal(t, tc.cache, db.Settings().QueryCacheBytes)
		require.NoError(t, db.Close())
	}
	for _, args := range [][]string{nil, {"--storage.geo.wal-writers=1"}} {
		_, opts, err := parse(args...)
		require.NoError(t, err)
		require.Equal(t, 3*time.Millisecond, opts.WALPageWait)
	}
	for _, args := range [][]string{
		{"--storage.geo.wal-page-wait=0s"},
		{"--storage.geo.wal-writers=2"},
		{"--storage.geo.durability=memory"},
		{"--storage.geo.group-wait=500ms"},
		{"--storage.geo.group-wait=0s"},
	} {
		_, opts, err := parse(args...)
		require.NoError(t, err)
		require.Zero(t, opts.WALPageWait)
	}
	for _, invalid := range []string{
		"decode-waiters=0", "decode-waiters=-1", "decode-wait=0s", "decode-wait=-1ms",
		"memory-policy=none", "decode-min-bytes=0", "query-cache-min-bytes=-1", "write-queue-min-percent=",
		"wal-buffers-bytes=9223372036854775808", "wal-max-buffers=0", "wal-max-buffers=-1",
	} {
		_, _, err := parse("--storage.geo." + invalid)
		require.Error(t, err, invalid)
	}
	for _, valid := range []string{"0s", "3ms", "1s"} {
		_, opts, err := parse("--storage.geo.wal-page-wait=" + valid)
		require.NoError(t, err)
		require.Equal(t, valid, opts.WALPageWait.String())
	}
	for _, args := range [][]string{
		{"--storage.geo.wal-page-wait=-1ms"},
		{"--storage.geo.wal-page-wait=1001ms"},
		{"--storage.geo.wal-page-wait=3ms", "--storage.geo.wal-writers=2"},
		{"--storage.geo.wal-page-wait=3ms", "--storage.geo.durability=memory"},
	} {
		_, _, err := parse(args...)
		require.ErrorContains(t, err, "wal-page-wait")
	}
}
