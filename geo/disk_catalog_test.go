// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDiskCatalogPagingAndGenerationPin(t *testing.T) {
	const head = 4096
	d, err := openTestDisk(t.TempDir(), "memory", func(uint64, Record) error { return nil })
	require.NoError(t, err)
	defer func() { require.NoError(t, d.close()) }()
	initial := d.catalog
	const count = 300
	parts := make([]chunkPart, count)
	for i := range parts {
		n := uint64(i + 1)
		parts[i] = chunkPart{StoreID: d.storeID, Name: fmt.Sprintf("chunk-%d", n), Kind: "small", Window: int64(i % 11), Min: n, Max: n, Count: 1, MinID: n, MaxID: n}
	}
	removed := parts[1]
	require.NoError(t, os.Mkdir(d.partDir(removed), 0o750))
	first, err := initial.withParts(parts, nil)
	require.NoError(t, err)
	require.NoError(t, d.install(first, nil))
	pinned, release := d.pin()
	once := false
	defer func() {
		if !once {
			release()
		}
	}()
	require.EqualValues(t, count, pinned.Count)
	// Even one full directory order is larger than the configured Head.
	require.Greater(t, pinned.Count*catalogRowBytes, int64(head))
	root, err := os.ReadFile(filepath.Join(d.dir, "manifest"))
	require.NoError(t, err)
	require.Less(t, len(root), 1024)
	second, err := pinned.withParts(nil, map[string]bool{removed.Name: true})
	require.NoError(t, err)
	require.NoError(t, d.install(second, []string{d.partDir(removed)}))
	third, err := d.catalog.withParts(nil, nil)
	require.NoError(t, err)
	require.NoError(t, d.install(third, nil))
	require.DirExists(t, d.partDir(removed))
	p, ok, err := pinned.named(removed.Name)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, removed, p)
	_, ok, err = d.catalog.named(removed.Name)
	require.NoError(t, err)
	require.False(t, ok)
	var found bool
	for p, err := range d.catalog.parts(byWindow, func(p chunkPart) bool { return p.Window >= 8 }) {
		require.NoError(t, err)
		require.GreaterOrEqual(t, p.Window, int64(8))
		found = true
		break
	}
	require.True(t, found)
	require.NoError(t, d.catalog.validate())
	release()
	once = true
	require.NoDirExists(t, d.partDir(removed))
	require.NoFileExists(t, pinned.table())
	require.FileExists(t, d.catalog.table())
}

func TestDiskCatalogRejectsUnknownRoot(t *testing.T) {
	dir := t.TempDir()
	d, err := openTestDisk(dir, "memory", func(uint64, Record) error { return nil })
	require.NoError(t, err)
	require.NoError(t, d.close())
	root := []byte(catalogMagic + `{"width":7200000,"parts":[{}]}`)
	root = little.AppendUint32(root, crc32.Checksum(root, checksums))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "manifest"), root, 0o600))
	_, err = openTestDisk(dir, "memory", func(uint64, Record) error { return nil })
	require.ErrorContains(t, err, "unknown field")
}

func TestDiskCatalogRejectsGM28WithoutMutation(t *testing.T) {
	dir := t.TempDir()
	d, err := openTestDisk(dir, "memory", func(uint64, Record) error { return nil })
	require.NoError(t, err)
	require.NoError(t, d.close())
	path := filepath.Join(dir, "manifest")
	root, err := os.ReadFile(path)
	require.NoError(t, err)
	copy(root, "GM28")
	little.PutUint32(root[len(root)-4:], crc32.Checksum(root[:len(root)-4], checksums))
	require.NoError(t, os.WriteFile(path, root, 0o600))
	_, err = openTestDisk(dir, "memory", func(uint64, Record) error { return nil })
	require.ErrorContains(t, err, "GM28")
	got, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, root, got)
}

func TestReadableSeekAcrossInterleavedLSNs(t *testing.T) {
	d, err := openTestDisk(t.TempDir(), "memory", func(uint64, Record) error { return nil })
	require.NoError(t, err)
	defer func() { require.NoError(t, d.close()) }()
	part := func(minLSN, maxLSN uint64) chunkPart {
		return chunkPart{StoreID: d.storeID, Name: fmt.Sprintf("chunk-%d", minLSN), Kind: "small", Min: minLSN, Max: maxLSN, Count: 2, MinID: 1, MaxID: 1}
	}
	parts := []chunkPart{part(15, 16), part(2, 6), part(1, 11), part(4, 12)}
	m, err := d.catalog.withParts(parts, nil)
	require.NoError(t, err)
	require.NoError(t, d.install(m, nil))
	catalog := readableCatalog{chunkCatalog: d.catalog, staged: []*readableBatch{{parts: []chunkPart{part(3, 8)}}}}
	for _, tc := range []struct {
		lsn     uint64
		matches []uint64
	}{
		{0, nil},
		{1, []uint64{1}},
		{3, []uint64{3, 2, 1}},
		{6, []uint64{3, 4, 2, 1}},
		{8, []uint64{3, 4, 1}},
		{9, []uint64{4, 1}},
		{11, []uint64{4, 1}},
		{12, []uint64{4}},
		{13, nil},
		{15, []uint64{15}},
		{16, []uint64{15}},
		{17, nil},
	} {
		var got []uint64
		for p, err := range catalog.coveringLSN(t.Context(), tc.lsn) {
			require.NoError(t, err)
			got = append(got, p.Min)
		}
		require.Equal(t, tc.matches, got, "LSN %d", tc.lsn)
	}
}
