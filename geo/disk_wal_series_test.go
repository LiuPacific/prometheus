// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bufio"
	"bytes"
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestWALSeriesDefinitionAcrossReclamation(t *testing.T) {
	rows := chunkRecords(t)
	dir := t.TempDir()
	nop := func(uint64, Record) error { return nil }
	d, err := openChunkDisk(dir, 4096, nop)
	require.NoError(t, err)
	require.NoError(t, d.appendGroup(1, rows[:2]))
	var definitions int
	inspect := func(seg, lsn uint64, r Record) {
		raw, err := os.ReadFile(filepath.Join(dir, "wal", walName(seg)))
		require.NoError(t, err)
		var f []byte
		for n := seg; n <= lsn; n++ {
			f, err = walFrame(raw, n, true)
			require.NoError(t, err)
			raw = raw[len(f):]
		}
		require.Equal(t, "GWL3", string(f[:4]))
		require.Len(t, f, walRecordSize(r, lsn == r.SeriesID))
		p, err := unpackRecord(f[frameHeader:])
		require.NoError(t, err)
		if lsn == r.SeriesID {
			definitions++
			require.Equal(t, r.Series, p.Series)
		} else {
			require.Empty(t, p.Series)
			require.NotContains(t, string(f), r.Series)
		}
		require.Equal(t, r.SeriesID, p.SeriesID)
		require.Equal(t, r.Body, p.Body)
	}
	inspect(1, 1, rows[0])
	inspect(1, 2, rows[1])
	require.NoError(t, d.rotate(2))
	require.NoError(t, d.appendGroup(3, rows[2:3]))
	inspect(3, 3, rows[2])
	require.NoError(t, d.flushChunks([]diskChunk{{Window: 1, LSNs: []uint64{1}}, {Window: 0, LSNs: []uint64{2}}}, 1))
	require.NoFileExists(t, filepath.Join(dir, "wal", walName(1)))
	walOnly, err := d.readRecord(3)
	require.NoError(t, err)
	require.Equal(t, rows[2], walOnly)
	require.NoError(t, d.close())
	for range 2 {
		seen := map[uint64]Record{}
		d, err = openChunkDisk(dir, 4096, func(n uint64, r Record) error { r.Body = bytes.Clone(r.Body); seen[n] = r; return nil })
		require.NoError(t, err)
		for i, want := range rows[:3] {
			require.Equal(t, want, seen[uint64(i+1)])
		}
		if len(seen) == 3 {
			require.NoError(t, d.appendGroup(4, rows[3:]))
			inspect(4, 4, rows[3])
		} else {
			require.Equal(t, rows[3], seen[4])
		}
		require.NoError(t, d.close())
	}
	require.Equal(t, 1, definitions)
	manifest, err := os.ReadFile(filepath.Join(dir, "manifest"))
	require.NoError(t, err)
	require.Equal(t, "GMF4", string(manifest[:4]))
	_, err = openDisk(dir, nop)
	require.ErrorContains(t, err, "unsupported GeoStore manifest")
}

func TestWALSeriesRejectsInvalidReferences(t *testing.T) {
	for _, tc := range []struct {
		name  string
		id    uint64
		label string
		err   string
	}{
		{"unknown", 2, "", "unknown Geo series ID"},
		{"duplicate definition", 1, "wrong", "repeated definition"},
		{"no first definition", 3, "", "missing first-frame"},
		{"future", 4, "", "exceeds observation LSN"},
		{"same labels different IDs", 3, chunkRecords(t)[0].Series, "inconsistent series ID"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			nop := func(uint64, Record) error { return nil }
			d, err := openChunkDisk(dir, 4096, nop)
			require.NoError(t, err)
			rows := chunkRecords(t)
			require.NoError(t, d.appendGroup(1, rows[:2]))
			r := rows[2]
			r.SeriesID = tc.id
			r.Series = tc.label
			payload := packRecord(r)
			var h [frameHeader]byte
			putFrameHeader(h[:], "GWL3", 3, len(payload), crc32.Checksum(payload, checksums))
			_, err = d.active.Write(append(h[:], payload...))
			require.NoError(t, err)
			require.NoError(t, d.close())
			_, err = openChunkDisk(dir, 4096, nop)
			require.ErrorContains(t, err, tc.err)
		})
	}
}

func TestWALSeriesTornFirstFrame(t *testing.T) {
	dir := t.TempDir()
	rows := storageRecords(t)
	nop := func(uint64, Record) error { return nil }
	d, err := openChunkDisk(dir, 4096, nop)
	require.NoError(t, err)
	require.NoError(t, d.appendGroup(1, rows[:1]))
	var raw bytes.Buffer
	out := bufio.NewWriter(&raw)
	_, err = writeWALFrame(out, 2, rows[1], "GWL3", 4096)
	require.NoError(t, err)
	require.NoError(t, out.Flush())
	_, err = d.active.Write(raw.Bytes()[:frameHeader+16+len(rows[1].Series)/2])
	require.NoError(t, err)
	require.NoError(t, d.close())
	d, err = openChunkDisk(dir, 4096, nop)
	require.NoError(t, err)
	require.EqualValues(t, 1, d.last)
	require.NoError(t, d.appendGroup(2, rows[1:]))
	for i, want := range rows {
		got, err := d.readRecord(uint64(i + 1))
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	require.NoError(t, d.close())
}

func TestWALSeriesRejectsReclamationWithoutDefinition(t *testing.T) {
	dir := t.TempDir()
	nop := func(uint64, Record) error { return nil }
	d, err := openChunkDisk(dir, 4096, nop)
	require.NoError(t, err)
	defer func() { require.NoError(t, d.close()) }()
	rows := chunkRecords(t)
	require.NoError(t, d.appendGroup(1, rows[:2]))
	require.NoError(t, d.rotate(2))
	require.NoError(t, d.flushChunks([]diskChunk{{1, []uint64{1}}}, 1))
	var published string
	for part, e := range d.catalog.parts(byLSN, nil) {
		require.NoError(t, e)
		published = filepath.Join(d.partDir(part), "data")
		break
	}
	// Leave the LSN indexes intact, but replace the name in the persisted
	// first observation and repair its CRCs. Coverage by LSN alone suffices
	// for the count check and cannot save subsequent ID-only WAL frames.
	f, err := os.ReadFile(published)
	require.NoError(t, err)
	name, _, err := consumeBytes(f[frameHeader+16:])
	require.NoError(t, err)
	name[len(name)/2] ^= 1
	putFrameHeader(f[:frameHeader], "GWL2", 1, len(f)-frameHeader, crc32.Checksum(f[frameHeader:], checksums))
	require.NoError(t, os.WriteFile(published, f, 0o640))
	err = d.flushChunks([]diskChunk{{0, []uint64{2}}}, 1)
	require.ErrorContains(t, err, "uncovered Geo series ID")
	require.FileExists(t, filepath.Join(dir, "wal", walName(1)))
}

func TestWALSeriesRejectsConflictingCoveredLegacyFrame(t *testing.T) {
	dir := t.TempDir()
	noop := func(uint64, Record) error { return nil }
	d, err := openDisk(dir, noop)
	require.NoError(t, err)
	rows := storageRecords(t)
	require.NoError(t, d.appendGroup(1, rows[:1]))
	path := filepath.Join(dir, "wal", walName(1))
	wal, err := os.ReadFile(path)
	require.NoError(t, err)
	require.NoError(t, d.seal(1))
	require.NoError(t, d.close())
	// The checkpoint is durable; its covered WAL segment still exists after
	// the simulated interruption. A valid CRC must not mask different data.
	other := rows[0]
	other.CRS = "B"
	var corrupted bytes.Buffer
	buf := bufio.NewWriter(&corrupted)
	_, err = writeWALFrame(buf, 1, other, "GWL2", 4096)
	require.NoError(t, err)
	require.NoError(t, buf.Flush())
	require.NoError(t, os.WriteFile(path, corrupted.Bytes(), 0o640))
	_, err = openChunkDisk(dir, 4096, noop)
	require.ErrorContains(t, err, "WAL and legacy block disagree")
	require.FileExists(t, path)
	require.NoError(t, os.WriteFile(path, wal, 0o640))
	upgraded, err := openChunkDisk(dir, 4096, noop)
	require.NoError(t, err)
	require.NoFileExists(t, path)
	got, err := upgraded.readRecord(1)
	require.NoError(t, err)
	require.Equal(t, rows[0], got)
	require.NoError(t, upgraded.close())
}

func TestWALSeriesTornMagicRequiresNewRoot(t *testing.T) {
	for _, version := range []string{"GMF3", "GMF4"} {
		t.Run(version, func(t *testing.T) {
			dir := t.TempDir()
			noop := func(uint64, Record) error { return nil }
			d, err := openChunkDisk(dir, 4096, noop)
			require.NoError(t, err)
			path := d.active.Name()
			_, err = d.active.WriteString("GWL3")
			require.NoError(t, err)
			require.NoError(t, d.close())
			root := filepath.Join(dir, "manifest")
			data, err := os.ReadFile(root)
			require.NoError(t, err)
			copy(data[:4], version)
			little.PutUint32(data[len(data)-4:], crc32.Checksum(data[:len(data)-4], checksums))
			require.NoError(t, os.WriteFile(root, data, 0o640))
			d, err = openChunkDisk(dir, 4096, noop)
			if version == "GMF3" {
				require.ErrorContains(t, err, "invalid frame magic")
				got, err := os.ReadFile(path)
				require.NoError(t, err)
				require.Equal(t, []byte("GWL3"), got)
				got, err = os.ReadFile(root)
				require.NoError(t, err)
				require.Equal(t, data, got)
				return
			}
			require.NoError(t, err)
			st, err := os.Stat(path)
			require.NoError(t, err)
			require.Zero(t, st.Size())
			require.NoError(t, d.appendGroup(1, storageRecords(t)[:1]))
			require.NoError(t, d.close())
		})
	}
}
