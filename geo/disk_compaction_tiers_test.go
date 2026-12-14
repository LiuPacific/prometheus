// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"fmt"
	"math"
	"math/bits"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
)

func diskPartForLSN(t *testing.T, d *chunkDisk, n uint64) (chunkPart, int) {
	t.Helper()
	for p, err := range d.catalog.parts(byLSN, nil) {
		require.NoError(t, err)
		if n < p.Min || n > p.Max {
			continue
		}
		v, err := mapChunk(d.partDir(p), p)
		require.NoError(t, err)
		i := v.find(n)
		v.close()
		if i >= 0 {
			return p, i
		}
	}
	t.Fatalf("no disk part contains LSN %d", n)
	return chunkPart{}, -1
}

func TestDiskCompactionTierBoundaries(t *testing.T) {
	for _, count := range []uint64{0, 1, 2, 3, 4, 7, 8, 1 << 63, math.MaxUint64} {
		t.Run(strconv.FormatUint(count, 10), func(t *testing.T) {
			var plan compactWindowPlan
			part := chunkPart{Kind: "base", Count: count}
			plan.add(part)
			_, pending := plan.tier()
			require.False(t, pending, "a single base is already settled")
			for range 300 {
				plan.add(part)
			}
			tier, pending := plan.tier()
			require.True(t, pending)
			require.Equal(t, bits.Len64(count), tier)
			require.EqualValues(t, 2, plan.counts[tier], "the bounded counter must not wrap")
		})
	}
	var plan compactWindowPlan
	plan.add(chunkPart{Kind: "base", Count: 1024})
	plan.add(chunkPart{Kind: "delta", Count: 1})
	tier, pending := plan.tier()
	require.True(t, pending)
	require.Equal(t, 1, tier, "a lone delta can settle without rewriting the large base")
}

func tieredDiskRows(count int) []residentRow {
	rows := make([]residentRow, count)
	for i := range rows {
		n := uint64(i + 1)
		point := nativePoint{x: float64(n), y: -float64(n), attrs: []nativeAttr{{name: "value", bits: n}}}
		o := &nativeObservation{point: point}
		if i%5 == 0 {
			o.scan, o.columns = true, new(memberColumns)
			if i%10 == 0 {
				o.columns = testColumns(point, point)
			}
		}
		o.finishSizes()
		rows[i] = residentRow{n, Record{SeriesID: 1, Series: "series", Time: int64(n), CRS: "EPSG:4326", native: o}}
	}
	return rows
}

func TestNativeTieredCompactionPreservesLargeBaseAndConverges(t *testing.T) {
	for _, mode := range []string{"memory", "wal"} {
		t.Run(mode, func(t *testing.T) {
			const large, batches, small = 1024, 20, 4
			rows := tieredDiskRows(large + batches*small + small)
			for i := large + batches*small; i < len(rows); i++ {
				rows[i].record.Time += geoWindowWidth // The current window is not eligible.
			}
			dir := t.TempDir()
			d, err := openTestDisk(dir, mode, func(uint64, Record) error { return nil })
			require.NoError(t, err)
			if mode == "wal" {
				records := make([]Record, len(rows))
				for i := range rows {
					records[i] = rows[i].record
				}
				require.NoError(t, appendTestWAL(d, 1, records))
				require.NoError(t, sealTestWAL(d))
			}
			require.NoError(t, d.flushResident(rows[:large], 1))
			did, err := d.compactWindow(1)
			require.NoError(t, err)
			require.True(t, did)
			base, _ := diskPartForLSN(t, d, 1)
			require.Equal(t, "base", base.Kind)
			original, err := os.Stat(d.partDir(base))
			require.NoError(t, err)
			for i := large; i < len(rows); i += small {
				require.NoError(t, d.flushResident(rows[i:i+small], 1))
			}
			prefix := d.sealedLSN()
			if mode == "wal" {
				require.EqualValues(t, len(rows), prefix)
			}
			require.Equal(t, 1, d.pendingWindows(1))
			steps := 0
			var rewritten uint64
			for ; steps < 2*batches; steps++ {
				known := map[string]bool{}
				for p, err := range d.catalog.parts(byName, nil) {
					require.NoError(t, err)
					known[p.Name] = true
				}
				did, err := d.compactWindow(1)
				require.NoError(t, err)
				if !did {
					break
				}
				for p, err := range d.catalog.parts(byName, nil) {
					require.NoError(t, err)
					if !known[p.Name] {
						rewritten += p.Count
						require.LessOrEqual(t, p.Count, uint64(batches*small))
					}
				}
				found, ok, err := d.catalog.named(base.Name)
				require.NoError(t, err)
				require.True(t, ok, "small deltas must not consume the established large base")
				require.Equal(t, base, found)
				now, err := os.Stat(d.partDir(base))
				require.NoError(t, err)
				require.True(t, os.SameFile(original, now))
				require.Equal(t, prefix, d.sealedLSN(), "compaction cannot alter WAL coverage")
			}
			require.Less(t, steps, 2*batches, "tier compaction must converge")
			require.EqualValues(t, batches*small, rewritten, "the large base must not contribute repeated output")
			require.Zero(t, d.pendingWindows(1))
			tiers := map[int]bool{}
			for p, err := range d.catalog.parts(byWindow, nil) {
				require.NoError(t, err)
				if p.Window == 1 {
					require.Equal(t, "small", p.Kind)
					continue
				}
				require.Equal(t, "base", p.Kind)
				tier := bits.Len64(p.Count)
				require.False(t, tiers[tier], "every settled window has at most one base per tier")
				tiers[tier] = true
			}
			checkParallelRows(t, d, rows)
			keys, err := d.sealedRange(t.Context(), "series", 0, 2*geoWindowWidth, uint64(large+7))
			require.NoError(t, err)
			require.Len(t, keys, large+7, "snapshot filtering still respects each exact LSN")
			require.NoError(t, d.close())
			seen := make(map[uint64]Record)
			d, err = openTestDisk(dir, mode, func(n uint64, r Record) error {
				if _, exists := seen[n]; exists {
					return fmt.Errorf("duplicate recovered LSN %d", n)
				}

				seen[n] = r
				return nil
			})
			require.NoError(t, err)
			require.Len(t, seen, len(rows))
			for _, row := range rows {
				require.True(t, row.record.Series == seen[row.lsn].Series && row.record.Time == seen[row.lsn].Time, "recovered LSN %d changed", row.lsn)
			}
			checkParallelRows(t, d, rows)
			require.Zero(t, d.pendingWindows(1))
			require.NoError(t, d.close())
			// Corruption of an unchanged tier's data must still fail recovery CRC.
			path := filepath.Join(d.partDir(base), packedName)
			data, err := os.ReadFile(path)
			require.NoError(t, err)
			data[len(data)-1] ^= 1
			require.NoError(t, os.WriteFile(path, data, 0o600))
			_, err = openTestDisk(dir, mode, func(uint64, Record) error { return nil })
			require.Error(t, err)
		})
	}
}

func TestNativeTieredCompactionBaseOnlyPending(t *testing.T) {
	d, err := openTestDisk(t.TempDir(), "memory", func(uint64, Record) error { return nil })
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, d.close()) })
	rows := tieredDiskRows(5)
	for _, group := range [][]residentRow{rows[:2], rows[2:]} {
		p, err := testBuiltPart(d, group, 1)
		require.NoError(t, err)
		p.Kind = "base" // Two independently settled sources in the same tier.
		require.NoError(t, d.publishBuiltParts([]chunkPart{p}, func(func(uint64) error) error { return nil }))
	}
	require.Equal(t, 1, d.pendingWindows(1), "same-tier bases are real pending work")
	did, err := d.compactWindow(1)
	require.NoError(t, err)
	require.True(t, did)
	require.EqualValues(t, 1, d.catalog.Count)
	require.Zero(t, d.pendingWindows(1))
	generation := d.catalog.Generation
	did, err = d.compactWindow(1)
	require.NoError(t, err)
	require.False(t, did, "a single settled base must not be rewritten")
	require.Equal(t, generation, d.catalog.Generation)
	checkParallelRows(t, d, rows)
}
