// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"math"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	v2 "github.com/prometheus/prometheus/geo/writepb/v2"
)

func TestStageQuotaLayout(t *testing.T) {
	const mb = 1 << 20
	const total = 5153960755
	h := hostLimits{memory: 8 << 30, files: 1024, available: 4 << 30, source: "test"}
	cfg := StoreOptions{MemoryBase: "capacity", DecodeBytes: 256 * mb, WriteQueueBytes: 256 * mb, QueryCachePercent: 10}
	o, err := cfg.resolve(h)
	require.NoError(t, err)
	require.Equal(t, "adaptive", o.MemoryPolicy)
	require.Equal(t, total, o.MemoryBytes)
	u := total / 32
	want := map[string]StageBudget{
		"decode": {32 * mb, 192 * mb, 256 * mb}, "write-queue": {32 * mb, 128 * mb, 256 * mb},
		"wal-buffers": {4 * mb, 4 * mb, 16 * mb}, "wal-inflight": {16 * mb, 64 * mb, 4 * u},
		"active-head": {32 * mb, 256 * mb, 8 * u}, "frozen-head": {32 * mb, 256 * mb, 12 * u},
		"memory-parts": {64 * mb, 512 * mb, 16 * u}, "background": {17*mb + mb/8, 33*mb + mb/8, 33*mb + mb/8},
		"metadata": {32 * mb, 64 * mb, 8 * u}, "retired": {4 * mb, 16 * mb, 2 * u},
		"query-cache": {10*mb + mb/16, 128 * mb, total / 10}, "recovery": {16 * mb, 16 * mb, total},
	}
	require.Equal(t, want, o.StageBudgets())
	require.Equal(t, 1, o.WALWriters)
	require.Equal(t, 4, o.WALBuffers)
	require.Equal(t, 16, o.WALMaxBuffers)
	require.Equal(t, mb, o.WALBufferBytes)
	require.Equal(t, 16, o.WALInflightGroups)
	require.Equal(t, 4, o.WALSyncBatches)
	require.Equal(t, 4*mb, o.WALSyncBytes)
	require.Equal(t, 280*mb+3*(mb/16), o.OnlineMinimumBytes())
	require.Equal(t, 69*mb+mb/8, o.RecoveryMinimumBytes())
	require.Equal(t, 4860162867, o.MemoryBytes-o.MinimumBytes())
	require.Equal(t, 16*mb, o.ActiveBufferBytes)
	require.Equal(t, 16*mb, o.MemoryPartTargetBytes)
	require.Equal(t, 384*mb, o.MemoryPartsFlushBytes)
	cfg.MemoryBytes = total
	cfg.MemoryPolicy = "fixed"
	same, err := cfg.resolve(h)
	require.NoError(t, err)
	require.Equal(t, want, same.StageBudgets())
	require.Equal(t, o.controlBytes(), same.controlBytes())
	cfg.QueryCachePercent = 0
	cfg.Durability = "memory"
	memory, err := cfg.resolve(h)
	require.NoError(t, err)
	require.Zero(t, memory.WALMaxBuffers)
	require.Equal(t, 266*mb+mb/8-16*mb, memory.OnlineMinimumBytes())
	for _, name := range []string{"wal-buffers", "wal-inflight", "query-cache"} {
		require.Zero(t, memory.StageBudgets()[name])
	}
}

func TestWALBlockCountLimits(t *testing.T) {
	const mb = 1 << 20
	h := hostLimits{memory: 8 << 30, files: 1024}
	for _, tc := range []struct {
		name         string
		cfg          StoreOptions
		size, blocks int
	}{
		{"legacy_total", StoreOptions{WALBuffersBytes: 8*mb + 3}, 2 * mb, 4},
		{"total_and_count", StoreOptions{WALBuffersBytes: 16*mb + 15, WALMaxBuffers: 16}, mb, 16},
		{"single", StoreOptions{WALBuffersBytes: 9*mb + 27, WALBufferBytes: mb}, mb, 9},
		{"two_writers", StoreOptions{WALWriters: 2, WALBuffersBytes: 9*mb + 27, WALBufferBytes: mb}, mb, 8},
		{"percentage", StoreOptions{WALBufferBytes: mb, StageQuotas: map[string]StageQuota{"wal-buffers": {Percent: "2.5"}}}, mb, 6},
		{"fixed_count", StoreOptions{WALMaxBuffers: 4}, mb, 4},
		{"lower_maximum", StoreOptions{WALMaxBuffers: 8, WALBuffersBytes: 16 * mb, WALBufferBytes: mb}, mb, 8},
		{"higher_maximum", StoreOptions{WALMaxBuffers: 32}, mb, 32},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := tc.cfg
			cfg.MemoryBytes, cfg.WALInflightGroups = 256*mb, 3
			o, err := cfg.resolve(h)
			require.NoError(t, err)
			require.Equal(t, 3, o.WALInflightGroups)
			require.Equal(t, tc.blocks, o.WALMaxBuffers)
			require.Equal(t, tc.size, o.WALBufferBytes)
			require.Equal(t, tc.size*tc.blocks, o.WALBuffersBytes)
			require.Equal(t, StageBudget{4 * tc.size, 4 * tc.size, tc.blocks * tc.size}, o.StageBudgets()["wal-buffers"])
			require.Equal(t, 4/o.WALWriters, o.WALSyncBatches)
			require.Equal(t, o.WALSyncBatches*tc.size, o.WALSyncBytes)
			// Maximum control storage is included before any block can grow.
			cfg.WALMaxBuffers = o.WALBuffers
			cfg.WALBufferBytes = tc.size
			base, err := cfg.resolve(h)
			require.NoError(t, err)
			require.Equal(t, (tc.blocks-4)*walBufferControlBytes, o.controlBytes()-base.controlBytes())
			metadata := o.floors[metadataStage] - base.floors[metadataStage]
			require.Equal(t, metadata, o.RecoveryMinimumBytes()-base.RecoveryMinimumBytes())
			require.Equal(t, metadata, o.OnlineMinimumBytes()-base.OnlineMinimumBytes())
		})
	}
}

func TestQuotaPercentAndOverride(t *testing.T) {
	const total = 5153960755
	h := hostLimits{memory: 8 << 30, files: 1024}
	const fivePercent = 257698037
	const onePercent = 51539607
	for st := stage(1); st < stageCount; st++ {
		name := quotaNames[st]
		t.Run(name, func(t *testing.T) {
			q := StageQuota{MinPercent: "1.00", Percent: "5"}
			relative := StoreOptions{MemoryBytes: total, StageQuotas: map[string]StageQuota{name: q}}
			if st == cacheStage {
				relative.QueryCachePercent = 5
				q.Percent = ""
				relative.StageQuotas[name] = q
			}
			a, err := relative.resolve(h)
			require.NoError(t, err)
			abs := StoreOptions{MemoryBytes: total, StageQuotas: map[string]StageQuota{name: {MinBytes: onePercent}}}
			*abs.stageLimits()[st] = fivePercent
			b, err := abs.resolve(h)
			require.NoError(t, err)
			require.Equal(t, a.StageBudgets(), b.StageBudgets())
			q = StageQuota{MinBytes: onePercent, MinPercent: "0.01", Percent: "9.91"}
			if st == cacheStage {
				q.Percent = ""
				abs.QueryCachePercent = 99
			}
			abs.StageQuotas[name] = q
			both, err := abs.resolve(h)
			require.NoError(t, err)
			require.Equal(t, a.StageBudgets(), both.StageBudgets())
			if st == bufferStage {
				require.Equal(t, fivePercent/4, a.WALBufferBytes)
				require.Equal(t, a.WALBufferBytes*4, a.floors[st])
			} else {
				require.Equal(t, onePercent, a.floors[st])
				require.Equal(t, fivePercent, a.limits[st])
			}
		})
	}
	for _, invalid := range []string{"0", "0.00", "1.000", "1.2e2", "NaN", "-1", "101", "100.01", ".1", "1.", "1..2", " 1", "999999999999999999999"} {
		_, err := (StoreOptions{DecodeBytes: fivePercent, StageQuotas: map[string]StageQuota{"decode": {Percent: invalid}}}).resolve(h)
		require.ErrorContains(t, err, "decode-percent", invalid)
	}
	n, err := quotaPercent("99.99", math.MaxInt)
	require.NoError(t, err)
	require.Equal(t, math.MaxInt-math.MaxInt/10000-1, n)
	_, err = quotaPercent("0.01", 9999)
	require.ErrorContains(t, err, "rounds to zero")
	require.Equal(t, math.MaxInt-3, targetShare(math.MaxInt-3, math.MaxInt, math.MaxInt))
}

func TestQuotaBudgetBoundaries(t *testing.T) {
	const total = 64 << 20
	h := hostLimits{memory: 8 << 30, files: 32}
	base := StoreOptions{MemoryBytes: total}
	o, err := base.resolve(h)
	require.NoError(t, err)
	for _, st := range []stage{decodeStage, recoveryStage} {
		t.Run(quotaNames[st], func(t *testing.T) {
			cfg := base
			cfg.DecodeBytes = total - 1
			cfg.StageQuotas = map[string]StageQuota{}
			for name, v := range o.StageBudgets() {
				if v.Minimum != 0 {
					cfg.StageQuotas[name] = StageQuota{MinBytes: v.Minimum}
				}
			}
			lower := o.OnlineMinimumBytes()
			if st == recoveryStage {
				lower = o.RecoveryMinimumBytes()
			}
			cfg.StageQuotas[quotaNames[st]] = StageQuota{MinBytes: o.floors[st] + total - lower}
			exact, err := cfg.resolve(h)
			require.NoError(t, err)
			require.Equal(t, total, exact.MinimumBytes())
			if st == recoveryStage {
				// L is exclusive to replay. An exact fit there still leaves
				// elastic storage for an ordinary online input.
				b := newRecoveryLedger(exact)
				require.Zero(t, b.free())
				n := b.gap(recoveryStage)
				require.True(t, b.takeNew(recoveryStage, n))
				require.False(t, b.takeNew(recoveryStage, 1))
				checkQuotaLedger(t, b)
				require.True(t, b.take(recoveryStage, -n))
				b.online()
				require.True(t, exact.fitsInput(2<<20, 4096, 1))
				checkQuotaLedger(t, b)
			}
			initial := exact.InstallReserveBytes + progressBytes
			for j := stage(1); j < recoveryStage; j++ {
				require.LessOrEqual(t, exact.floors[j], exact.goals[j])
				require.LessOrEqual(t, exact.goals[j], exact.limits[j])
				initial += exact.goals[j]
			}
			require.LessOrEqual(t, initial, total)
			cfg.MemoryBytes--
			_, err = cfg.resolve(h)
			require.ErrorContains(t, err, "short by 1 bytes")
		})
	}
	for _, tc := range []struct {
		cfg   StoreOptions
		cause string
	}{
		{StoreOptions{MemoryPolicy: "none"}, "memory-policy"},
		{StoreOptions{StageQuotas: map[string]StageQuota{"typo": {MinBytes: 1024}}}, "typo"},
		{StoreOptions{StageQuotas: map[string]StageQuota{"query-cache": {MinBytes: 1 << 20}}}, "disabled"},
		{StoreOptions{QueryCacheBytes: (256 << 10) - 1}, "query-cache-bytes"},
		{StoreOptions{Durability: "memory", StageQuotas: map[string]StageQuota{"wal-inflight": {MinPercent: "1"}}}, "disabled"},
		{StoreOptions{WALBuffersBytes: 4 << 20, WALBufferBytes: 2 << 20}, "physical buffers"},
		{StoreOptions{WALBuffers: 5, WALWriters: 2}, "divide evenly"},
		{StoreOptions{WALMaxBuffers: 3}, "wal-max-buffers"},
		{StoreOptions{WALMaxBuffers: -1}, "wal-max-buffers"},
		{StoreOptions{WALMaxBuffers: 9, WALWriters: 2}, "wal-max-buffers"},
		{StoreOptions{WALMaxBuffers: math.MaxInt}, "wal-max-buffers"},
		{StoreOptions{WALMaxBuffers: 8, WALBuffersBytes: (8 << 20) - 1, WALBufferBytes: 1 << 20}, "wal-max-buffers"},
		{StoreOptions{WALMaxBuffers: 257, MemoryBytes: 256 << 20}, "wal-max-buffers"},
		{StoreOptions{WALMaxBuffers: 16, Durability: "memory"}, "explicit Geo WAL"},
		{StoreOptions{WALBuffersBytes: 8 << 20, WALBufferBytes: 1 << 20, StageQuotas: map[string]StageQuota{"wal-buffers": {MinBytes: 5 << 20}}}, "wal-buffers"},
		{StoreOptions{DecodeBytes: 128 << 10, StageQuotas: map[string]StageQuota{"decode": {MinBytes: 256 << 10}}}, "decode"},
		{StoreOptions{QueryCacheBytes: 1 << 20, StageQuotas: map[string]StageQuota{"query-cache": {MinBytes: 1}}}, "query-cache"},
		{StoreOptions{StageQuotas: map[string]StageQuota{"decode": {MinBytes: 1}}}, "decode"},
		{StoreOptions{BuildWorkBytes: 4096}, "build-work-bytes"},
	} {
		_, err := tc.cfg.resolve(h)
		require.ErrorContains(t, err, tc.cause)
	}
}

// The structural floors must be executable by the real v2 API, including
// definition admission, WAL ordering, publication and durable recovery.
func TestQuotaSmallestPoint(t *testing.T) {
	// Keep the control array at its structural minimum as well.
	cfg := StoreOptions{MemoryBytes: 128 << 20, MemoryPolicy: "fixed", WALMaxBuffers: 4, QueryCacheBytes: 256 << 10}
	initial, err := cfg.resolve(detectLimits())
	require.NoError(t, err)
	initial.mappingSlots = 0
	req := initial.quotaMinimums()
	cfg.StageQuotas = map[string]StageQuota{}
	for s := stage(1); s < stageCount; s++ {
		if s != cacheStage && s != metadataStage {
			*cfg.stageLimits()[s] = req[s]
		}
		cfg.StageQuotas[quotaNames[s]] = StageQuota{MinBytes: req[s]}
	}
	for s := stage(1); s < stageCount; s++ {
		if s == bufferStage {
			continue
		}
		name := quotaNames[s]
		cfg.StageQuotas[name] = StageQuota{MinBytes: req[s] - 1}
		_, err := cfg.resolve(detectLimits())
		require.ErrorContains(t, err, name, name)
		cfg.StageQuotas[name] = StageQuota{MinBytes: req[s]}
	}
	dir := t.TempDir()
	s, err := Open(dir, cfg)
	require.NoError(t, err)
	defer s.Close()
	opts := DefaultReceiverOptions()
	opts.Metrics = map[string]MetricSchema{"p": {Geometry: "point"}}
	h, err := NewReceiver(s, opts)
	require.NoError(t, err)
	batch := &v2.Batch{Metric: "p", Geometry: v2.Geometry_POINT, Count: 1, SeriesCount: 1, Series: []uint32{0}, TimestampMs: proto.Int64(1), X: []float64{1}, Y: []float64{2}}
	postV2(t, h, &v2.Request{Batches: []*v2.Batch{batch}}, http.StatusNoContent)
	require.EqualValues(t, 1, s.Snapshot().lsn)
	require.NoError(t, s.Drain(t.Context()))
	require.NoError(t, s.Close())
	next, err := Open(dir, cfg)
	require.NoError(t, err)
	defer next.Close()
	require.EqualValues(t, 1, next.Snapshot().lsn)
}
