// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bufio"
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func streamRecoveryFrame(t *testing.T, n uint64) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := bufio.NewWriter(&buf)
	_, err := writeWALFrame(w, n, Record{SeriesID: n, Series: "test", Body: []byte{1, 2, 3}}, "GWL3", 4096)
	require.NoError(t, err)
	require.NoError(t, w.Flush())
	return buf.Bytes()
}

func writeStreamFixture(t *testing.T, dir string, first uint64, streams ...[]byte) string {
	t.Helper()
	wal := filepath.Join(dir, "wal")
	require.NoError(t, os.MkdirAll(wal, 0o750))
	primary := filepath.Join(wal, walName(first))
	require.NoError(t, os.WriteFile(primary, nil, 0o640))
	files, err := createWALStreams(primary)
	require.NoError(t, err)
	for i, data := range streams {
		_, err = files[i].Write(data)
		require.NoError(t, err)
	}
	require.NoError(t, closeWALStreams(&files))
	return primary
}

func TestWALStreamRecoveryAcrossSegments(t *testing.T) {
	dir := t.TempDir()
	var expected []byte
	var streams [walStreamCount][]byte
	for n, id := range []int{0, 0, 1, 2, 2, 2, 3, 0, 1} {
		frame := streamRecoveryFrame(t, uint64(n+1))
		expected = append(expected, frame...)
		streams[id] = append(streams[id], frame...)
	}
	first := writeStreamFixture(t, dir, 1, streams[:]...)
	// Emulate a crash after the first atomic replacement and before retiring
	// the source streams, followed by a partially written temporary output.
	require.NoError(t, os.WriteFile(first, expected, 0o640))
	require.NoError(t, os.WriteFile(filepath.Join(walStreamDir(first), "merged"), expected[:7], 0o640))
	last := writeStreamFixture(t, dir, 10, streamRecoveryFrame(t, 10))
	for range 2 {
		require.NoError(t, recoverWALStreams(dir, 9, 10))
	}
	for path, want := range map[string][]byte{first: expected, last: streamRecoveryFrame(t, 10)} {
		actual, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, want, actual)
		require.NoDirExists(t, walStreamDir(path))
		require.NoDirExists(t, path+".retired")
	}
}

func TestWALStreamRecoveryUnconfirmedSuffix(t *testing.T) {
	one, two, three, four := streamRecoveryFrame(t, 1), streamRecoveryFrame(t, 2), streamRecoveryFrame(t, 3), streamRecoveryFrame(t, 4)
	for _, tt := range []struct {
		name    string
		streams [][]byte
		prefix  []byte
	}{
		{"empty", nil, nil},
		{"no_first_writer", [][]byte{nil, two, three, four}, nil},
		{"partial_magic", [][]byte{one, two[:2]}, one},
		{"partial_lsn", [][]byte{one, two[:8]}, one},
		{"partial_header", [][]byte{one, two[:25]}, one},
		{"partial_payload", [][]byte{one, two[:len(two)-1], three, four}, one},
		{"gap_before_complete_writer", [][]byte{one, nil, three, four}, one},
		{"torn_group", [][]byte{bytes.Join([][]byte{one, two[:len(two)-1]}, nil), three, four}, one},
		{"next_rotation", [][]byte{bytes.Join([][]byte{one, streamRecoveryFrame(t, 5)}, nil), nil, three, four}, one},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			path := writeStreamFixture(t, dir, 1, tt.streams...)
			require.NoError(t, recoverWALStreams(dir, 0, 0))
			actual, err := os.ReadFile(path)
			require.NoError(t, err)
			require.True(t, bytes.Equal(tt.prefix, actual))
			require.NoDirExists(t, walStreamDir(path))
		})
	}
}

func TestWALStreamRecoveryRejectsCorruption(t *testing.T) {
	one, two, three := streamRecoveryFrame(t, 1), streamRecoveryFrame(t, 2), streamRecoveryFrame(t, 3)
	bad := bytes.Clone(three)
	bad[len(bad)-1] ^= 1
	for _, tt := range []struct {
		name                     string
		streams                  [][]byte
		limit, sealed, persisted uint64
	}{
		{"closed_gap", [][]byte{one, nil, three}, 4, 0, 0},
		{"closed_short", [][]byte{one, two[:15]}, 3, 0, 0},
		{"closed_missing_end", [][]byte{one}, 3, 0, 0},
		{"sealed_missing_end", [][]byte{one}, 3, 2, 2},
		{"sealed_overlap", [][]byte{one, two}, 3, 1, 1},
		{"already_persisted", [][]byte{one, nil, three}, 0, 0, 3},
		{"missing_persisted_tail", [][]byte{one}, 0, 0, 2},
		{"bad_checksum", [][]byte{one, two, bad}, 0, 0, 0},
		{"bad_checksum_after_gap", [][]byte{one, nil, bad}, 0, 0, 0},
		{"duplicate", [][]byte{one, one}, 0, 0, 0},
		{"out_of_order", [][]byte{bytes.Join([][]byte{two, one}, nil)}, 0, 0, 0},
		{"impossible_gap", [][]byte{bytes.Join([][]byte{one, three}, nil)}, 0, 0, 0},
		{"wrong_writer", [][]byte{one, nil, two}, 0, 0, 0},
		{"wrong_torn_writer", [][]byte{one, nil, two[:12]}, 0, 0, 0},
		{"wrong_magic", [][]byte{one, []byte("GWL2")}, 0, 0, 0},
		{"too_far_ahead", [][]byte{nil, bytes.Join([][]byte{two, streamRecoveryFrame(t, 6), streamRecoveryFrame(t, 10)}, nil)}, 0, 0, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			path := writeStreamFixture(t, dir, 1, tt.streams...)
			if tt.limit != 0 {
				require.NoError(t, os.WriteFile(filepath.Join(dir, "wal", walName(tt.limit)), nil, 0o640))
			}
			require.Error(t, recoverWALStreams(dir, tt.sealed, tt.persisted))
			require.DirExists(t, walStreamDir(path))
			require.NoFileExists(t, filepath.Join(walStreamDir(path), "merged"))
			for i, want := range tt.streams {
				got, err := os.ReadFile(walStreamPath(path, i))
				require.NoError(t, err)
				require.True(t, bytes.Equal(want, got))
			}
			got, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Empty(t, got)
		})
	}
}

func TestWALStreamRecoveryProtectsOtherFiles(t *testing.T) {
	for _, mode := range []string{"different_primary", "missing", "unexpected", "symlink"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			path := writeStreamFixture(t, dir, 1, streamRecoveryFrame(t, 1))
			other := filepath.Join(dir, "other")
			require.NoError(t, os.WriteFile(other, []byte("untouched"), 0o640))
			switch mode {
			case "different_primary":
				require.NoError(t, os.WriteFile(path, []byte("different"), 0o640))
			case "missing":
				require.NoError(t, os.Remove(walStreamPath(path, 2)))
			case "unexpected":
				require.NoError(t, os.WriteFile(filepath.Join(walStreamDir(path), "unexpected"), nil, 0o640))
			case "symlink":
				require.NoError(t, os.Symlink(other, filepath.Join(walStreamDir(path), "merged")))
			}
			require.Error(t, recoverWALStreams(dir, 0, 0))
			require.DirExists(t, walStreamDir(path))
			got, err := os.ReadFile(other)
			require.NoError(t, err)
			require.Equal(t, []byte("untouched"), got)
		})
	}
}
