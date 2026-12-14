// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

func TestIncrementalCatalogSeekAndConsolidation(t *testing.T) {
	d, err := openTestDisk(t.TempDir(), "memory", func(uint64, Record) error { return nil })
	require.NoError(t, err)
	defer func() { require.NoError(t, d.close()) }()
	const n = recentCatalogParts
	parts := make([]chunkPart, 2*n+2)
	for i := range parts {
		// Interleave windows, LSNs and names across the two indexes.
		k := uint64(i*17%len(parts) + 1)
		parts[i] = chunkPart{StoreID: d.storeID, Name: fmt.Sprintf("chunk-%d", i+1), Kind: "small", Window: int64(i % 11), Min: k, Max: k + 1, Count: 2, MinID: 1, MaxID: 1, LastMS: uint32(i % 37)}
	}
	install := func(add []chunkPart, remove map[string]bool) chunkCatalog {
		m, err := d.catalog.withParts(slices.Clone(add), remove)
		require.NoError(t, err)
		require.NoError(t, m.validate())
		require.NoError(t, d.install(m, nil))
		return d.catalog
	}
	full := install(parts[:n], nil)
	first := install(parts[n:n+1], nil)
	require.Equal(t, full.Generation, first.BaseGeneration)
	require.Equal(t, full.Count, first.BaseCount)
	pinned, release := d.pin()
	// Exercise the query path separately from the ordinary, paged reader.
	d.mappings.entries = make([]queryMapping, 4)
	d.mappings.limit = 1 << 20
	rFirst, doneFirst := d.pinReadable()
	m := install(parts[n+1:2*n], nil)
	require.EqualValues(t, n, m.BaseCount)
	require.EqualValues(t, n, m.recentIndex().Count)
	require.Equal(t, full.Generation, m.BaseGeneration)
	for order := byLatest; order < catalogOrders; order++ {
		want := slices.Clone(parts[:2*n])
		slices.SortFunc(want, func(a, b chunkPart) int { return partCompare(a, b, order) })
		for _, idx := range []int{0, 1, n - 1, n, 2*n - 1} {
			var got []chunkPart
			for p, err := range m.parts(order, func(p chunkPart) bool { return partCompare(p, want[idx], order) >= 0 }) {
				require.NoError(t, err)
				got = append(got, p)
			}
			require.Equal(t, want[idx:], got)
			for p, err := range m.parts(order, nil) {
				require.NoError(t, err)
				require.Equal(t, want[0], p)
				break
			}
		}
	}
	r, done := d.pinReadable()
	require.Nil(t, d.catalog.readCache)
	require.Nil(t, pinned.readCache)
	for order := byLatest; order < catalogOrders; order++ {
		var got []chunkPart
		for p, err := range r.parts(order, nil) {
			require.NoError(t, err)
			got = append(got, p)
		}
		want := slices.Clone(parts[:2*n])
		slices.SortFunc(want, func(a, b chunkPart) int { return partCompare(a, b, order) })
		require.Equal(t, want, got)
	}
	for _, lsn := range []uint64{0, 1, 2, 62, 123, n + 1, 2*n - 3, 2*n + 2} {
		var got, want []chunkPart
		for _, p := range parts[:2*n] {
			if p.Min <= lsn && lsn <= p.Max {
				want = append(want, p)
			}
		}
		for p, err := range r.coveringLSN(t.Context(), lsn) {
			require.NoError(t, err)
			got = append(got, p)
		}
		require.ElementsMatch(t, want, got)
	}
	for _, bad := range []func(*chunkCatalog){
		func(c *chunkCatalog) { c.BaseCount = 0 },
		func(c *chunkCatalog) { c.BaseCount-- },
		func(c *chunkCatalog) { c.BaseCount++ },
		func(c *chunkCatalog) { c.BaseGeneration = 0 },
		func(c *chunkCatalog) { c.BaseGeneration = c.Generation },
		func(c *chunkCatalog) { c.Count++ },
		func(c *chunkCatalog) { c.Generation += n },
	} {
		broken := m
		bad(&broken)
		require.Error(t, broken.validateIndexFiles())
	}
	next := install(parts[2*n:2*n+1], nil)
	require.Zero(t, next.BaseCount)
	require.Zero(t, next.BaseGeneration)
	require.EqualValues(t, 2*n+1, next.Count)
	require.NoError(t, pinned.validate())
	require.FileExists(t, first.table())
	require.FileExists(t, full.table())
	release()
	done()
	// A reader still owns the first split generation. Neither backing
	// table may disappear, even after the new full table is published.
	for p, err := range rFirst.parts(byName, nil) {
		require.NoError(t, err)
		require.NotEmpty(t, p.Name)
	}
	require.Equal(t, (2*n+1)*catalogRowBytes*int(catalogOrders), d.mappings.size)
	doneFirst()
	require.Zero(t, d.mappings.size)
	require.NoFileExists(t, first.table())
	require.NoFileExists(t, full.table())
	require.NoFileExists(t, m.table())
	require.FileExists(t, next.table())

	// A removal also consolidates, even if the recent table is not full.
	m = install(parts[2*n+1:], nil)
	pinned, release = d.pin()
	defer release()
	gone := map[string]bool{parts[0].Name: true, parts[2*n+1].Name: true}
	merged := install(nil, gone)
	require.Zero(t, merged.BaseCount)
	require.Equal(t, m.Count-2, merged.Count)
	for name := range gone {
		_, ok, err := pinned.named(name)
		require.NoError(t, err)
		require.True(t, ok)
		_, ok, err = merged.named(name)
		require.NoError(t, err)
		require.False(t, ok)
	}
}

func catalogFixture(t *testing.T, dir, mode string, count int) (StoreOptions, chunkCatalog) {
	t.Helper()
	o := testOptions(mode)
	o.FlushBatchRows = 1
	s, err := Open(dir, o)
	require.NoError(t, err)
	rows := make([]Record, count)
	for i := range rows {
		rows[i] = testPoint("x", int64(i), float64(i))
	}
	require.NoError(t, s.Write(t.Context(), rows[:recentCatalogParts]))
	if count > recentCatalogParts {
		require.NoError(t, s.Drain(t.Context()))
		require.NoError(t, s.Write(t.Context(), rows[recentCatalogParts:]))
	}
	require.NoError(t, s.Drain(t.Context()))
	require.NoError(t, s.Close())
	m := s.storage.catalog
	require.EqualValues(t, count, m.Count)
	return o, m
}

func checkCatalogRows(t *testing.T, dir string, o StoreOptions, count int) {
	t.Helper()
	s, err := Open(dir, o)
	require.NoError(t, err)
	defer func() { require.NoError(t, s.Close()) }()
	// Reopening checks the active segment before it advances Prefix.
	require.EqualValues(t, count, s.storage.sealedLSN())
	view := s.Snapshot()
	require.EqualValues(t, count, view.lsn)
	rows, err := view.Range(t.Context(), "x", 0, int64(count))
	require.NoError(t, err)
	require.Len(t, rows, count)
	for i, r := range rows {
		require.EqualValues(t, i, r.Time)
		require.Equal(t, float64(i), r.native.point.x)
	}
}

func TestIncrementalCatalogRecovery(t *testing.T) {
	dir := t.TempDir()
	const count = recentCatalogParts + 8
	o, m := catalogFixture(t, dir, "memory", count)
	require.EqualValues(t, recentCatalogParts, m.BaseCount)
	checkCatalogRows(t, dir, o, count)
	files, err := os.ReadDir(filepath.Join(dir, "catalog"))
	require.NoError(t, err)
	require.Len(t, files, 2)
	for _, path := range []string{m.baseIndex().table(), m.table()} {
		raw, err := os.ReadFile(path)
		require.NoError(t, err)
		for order := range int(catalogOrders) {
			i := order * (len(raw) / int(catalogOrders))
			raw[i] ^= 1
			require.NoError(t, os.WriteFile(path, raw, 0o600))
			rejectUnchanged(t, dir, o)
			raw[i] ^= 1
		}
		require.NoError(t, os.WriteFile(path, raw[:len(raw)-1], 0o600))
		rejectUnchanged(t, dir, o)
		require.NoError(t, os.WriteFile(path, raw, 0o600))
	}
	checkCatalogRows(t, dir, o, count)
}

// Interrupt a real store between installing its first incremental index
// and committing the root. The WAL protects acknowledged but unsealed rows.
// Memory mode can only recover rows referenced by the visible manifest.
func TestIncrementalCatalogCrash(t *testing.T) {
	const n = recentCatalogParts
	if dir := os.Getenv("GEO_INCREMENTAL_DIR"); dir != "" {
		mode, step := os.Getenv("GEO_INCREMENTAL_MODE"), os.Getenv("GEO_INCREMENTAL_STEP")
		o := testOptions(mode)
		o.FlushBatchRows = 1
		s, err := Open(dir, o)
		require.NoError(t, err)
		armed := false
		s.storage.afterSealStep = func(at string) {
			if at == "catalog-synced" {
				armed = true
			}
			if armed && step == at {
				os.Exit(75)
			}
		}
		require.NoError(t, s.Write(t.Context(), []Record{testPoint("x", n, n)}))
		require.NoError(t, s.Drain(t.Context()))
		t.Fatal("did not reach catalog crash boundary")
	}
	for _, mode := range []string{"memory", "wal"} {
		original := t.TempDir()
		o, m := catalogFixture(t, original, mode, n)
		require.Zero(t, m.BaseCount)
		for _, step := range []string{"catalog-synced", "catalog-renamed", "catalog-dir-synced", "manifest-synced"} {
			t.Run(mode+"/"+step, func(t *testing.T) {
				dir := t.TempDir()
				require.NoError(t, os.CopyFS(dir, os.DirFS(original)))
				cmd := exec.Command(os.Args[0], "-test.run=^TestIncrementalCatalogCrash$")
				cmd.Env = append(os.Environ(), "GEO_INCREMENTAL_DIR="+dir, "GEO_INCREMENTAL_MODE="+mode, "GEO_INCREMENTAL_STEP="+step)
				output, err := cmd.CombinedOutput()
				var exit *exec.ExitError
				require.ErrorAs(t, err, &exit, "%s", output)
				require.Equal(t, 75, exit.ExitCode(), "%s", output)
				want := n
				if mode == "wal" || step == "manifest-synced" {
					want++
				}
				checkCatalogRows(t, dir, o, want)
				checkCatalogRows(t, dir, o, want)
				files, err := os.ReadDir(filepath.Join(dir, "catalog"))
				require.NoError(t, err)
				require.Len(t, files, 1+want-n)
			})
		}
	}
}

// Measure actual table lengths and the unchanged prefix against the exact
// same sequence of installations. Neither metric includes a root or a .gc file.
func TestIncrementalCatalogAccounting(t *testing.T) {
	d, err := openTestDisk(t.TempDir(), "memory", func(uint64, Record) error { return nil })
	require.NoError(t, err)
	defer func() { require.NoError(t, d.close()) }()
	m := newStoreMetrics()
	d.metrics = m
	var added int
	var rewritten, reused int64
	for _, count := range []int{recentCatalogParts, 1, 4, recentCatalogParts - 5, 1, 3} {
		parts := make([]chunkPart, count)
		for i := range parts {
			added++
			n := uint64(added)
			parts[i] = chunkPart{StoreID: d.storeID, Name: fmt.Sprintf("chunk-%d", n), Kind: "small", Min: n, Max: n, Count: 1, MinID: 1, MaxID: 1}
		}
		require.NoError(t, d.publish(parts, nil))
		stat, err := os.Stat(d.catalog.table())
		require.NoError(t, err)
		rewritten += stat.Size()
		reused += int64(added)*catalogRowBytes*int64(catalogOrders) - stat.Size()
		sum := func(layout string) float64 { return testutil.ToFloat64(m.catalogBytes.WithLabelValues(layout)) }
		require.Equal(t, float64(rewritten), sum("full")+sum("incremental"))
		require.Equal(t, float64(reused), testutil.ToFloat64(m.catalogReused))
	}
	require.Equal(t, 2., testutil.ToFloat64(m.catalogWrites.WithLabelValues("full")))
	require.Equal(t, 4., testutil.ToFloat64(m.catalogWrites.WithLabelValues("incremental")))
}
