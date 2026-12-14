// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

func walTestFrame(t testing.TB, h segmentHeader, slot uint64) []byte {
	t.Helper()
	n := slot + 1
	r := testPoint(fmt.Sprintf("s%d", n), int64(n), float64(n))
	r.SeriesID = n
	rows := []Record{r}
	var plan walPlan
	require.NoError(t, plan.add(n, rows))
	b := newWALBuffer(31, int(slot%uint64(h.writers)), 0, nil)
	var dst bytes.Buffer
	require.NoError(t, b.encode(&dst, plan, n, slot, h.store, h.number, h.writers, rows))
	require.NoError(t, b.flush())
	return dst.Bytes()
}

func prepareLanes(t testing.TB, dir string, capacity int, write func(segmentHeader, *[2][]byte)) {
	t.Helper()
	d, err := openTestDisk(dir, "wal", func(uint64, Record) error { return nil })
	require.NoError(t, err)
	defer func() { require.NoError(t, d.close()) }()
	o := testOptions("wal")
	o.WALWriters = 2
	o.WALInflightGroups = capacity
	seg, files, err := d.activateSegment(1, o)
	require.NoError(t, err)
	h, err := d.readSegment(d.walPath(seg.number), seg.number)
	require.NoError(t, err)
	var lanes [2][]byte
	write(h, &lanes)
	for i, f := range files {
		_, err := f.Write(lanes[i])
		require.NoError(t, err)
		require.NoError(t, f.Sync())
		require.NoError(t, f.Close())
	}
}

func treeSignature(t testing.TB, dir string) map[string]string {
	t.Helper()
	sig := make(map[string]string)
	require.NoError(t, filepath.WalkDir(dir, func(path string, e fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := e.Info()
		if err != nil {
			return err
		}
		sig[path] = fmt.Sprintf("%v/%v", info.Mode(), info.ModTime().UnixNano())
		if info.Mode().IsRegular() {
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			sig[path] += fmt.Sprintf("/%x", sha256.Sum256(data))
		}
		return nil
	}))
	return sig
}

func rejectUnchanged(t testing.TB, dir string, o StoreOptions) error {
	t.Helper()
	before := treeSignature(t, dir)
	s, err := Open(dir, o)
	if s != nil {
		_ = s.Close()
	}
	require.Error(t, err)
	require.Equal(t, before, treeSignature(t, dir))
	return err
}

func TestWALDualRecoveryFrontier(t *testing.T) {
	for _, tc := range []struct {
		name   string
		groups int
		change string
		want   int
	}{
		{"complete", 1, "", 4},
		{"first_missing", 4, "first", 0},
		{"torn_header", 4, "header", 1},
		{"torn_payload", 4, "payload", 1},
		{"torn_checksum", 4, "checksum", 1},
		{"impossible_tail", 1, "payload", -1},
		{"bad_later_checksum", 4, "later", -1},
		{"wrong_lane", 4, "lane", -1},
		{"foreign_stream", 4, "foreign", -1},
		{"unregistered_lane", 4, "missing", -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			prepareLanes(t, dir, tc.groups, func(h segmentHeader, lanes *[2][]byte) {
				a, b, c, d := walTestFrame(t, h, 0), walTestFrame(t, h, 1), walTestFrame(t, h, 2), walTestFrame(t, h, 3)
				lanes[0], lanes[1] = append(a, c...), append(b, d...)
				switch tc.change {
				case "first":
					lanes[0] = nil
				case "header":
					lanes[1] = b[:33]
				case "payload":
					lanes[1] = b[:columnWALHeader+17]
				case "checksum":
					lanes[1] = b[:len(b)-1]
				case "later":
					lanes[1] = b[:7]
					lanes[0][len(lanes[0])-1] ^= 1
				case "lane":
					lanes[1] = c
				case "foreign":
					h.store++
					lanes[1] = walTestFrame(t, h, 1)
				}
			})
			o := testOptions("wal")
			o.WALInflightGroups = 1 // the on-disk segment, not the new setting, controls the tail
			if tc.change == "missing" {
				require.NoError(t, os.Remove(filepath.Join(dir, "wal", walName(1), laneName(1))))
			}
			if tc.want < 0 {
				rejectUnchanged(t, dir, o)
				return
			}
			for range 2 {
				s, err := Open(dir, o)
				require.NoError(t, err)
				require.Equal(t, uint64(tc.want), s.Snapshot().lsn)
				for i := 1; i <= 4; i++ {
					got, err := s.Snapshot().Range(t.Context(), fmt.Sprint("s", i), 0, 10)
					require.NoError(t, err)
					if i <= tc.want {
						require.Len(t, got, 1)
						require.Equal(t, uint64(i), got[0].SeriesID)
					} else {
						require.Empty(t, got)
					}
				}
				require.NoError(t, s.Close())
			}
		})
	}
}

func TestRecoveryLargeScanSmallWorkspace(t *testing.T) {
	dir := t.TempDir()
	d, err := openTestDisk(dir, "wal", func(uint64, Record) error { return nil })
	require.NoError(t, err)
	const count = 32000
	m := &memberColumns{x: make([]float64, count), y: make([]float64, count)}
	for i := range count {
		m.x[i], m.y[i] = float64(i), -float64(i)
	}
	m.finish()
	o := &nativeObservation{scan: true, columns: m}
	o.finishSizes()
	r := Record{SeriesID: 1, Series: "large", Time: 18, native: o}
	require.NoError(t, appendTestWAL(d, 1, []Record{r}))
	require.NoError(t, d.close())
	cfg := testOptions("memory")
	cfg.FlushWorkBytes = 256 << 10
	for round := range 2 {
		s, err := Open(dir, cfg)
		require.NoError(t, err)
		acct := s.budget.snapshot()[recoveryStage]
		require.Zero(t, acct.held)
		if round == 0 {
			require.Positive(t, acct.high)
		}
		got, err := s.Snapshot().Range(t.Context(), r.Series, 0, 40)
		require.NoError(t, err)
		checkRecords(t, []Record{r}, got)
		require.NoError(t, s.Close())
		// Range owns its strings and member arrays, even after unmapping.
		require.Equal(t, float64(count-1), got[0].native.memberAt(count-1, nil).x)
	}
}

func TestDirectoryOwnershipAndRecoveryIndex(t *testing.T) {
	for _, name := range []string{"unknown", ".manifest-14", "catalog/00000000000000000001.idx", "blocks/chunk-5", "retired/00000000000000000001", "catalog/.build-15"} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			o := testOptions("wal")
			s, err := Open(dir, o)
			require.NoError(t, err)
			require.NoError(t, s.Close())
			path := filepath.Join(dir, name)
			if name == "blocks/chunk-5" || name == "retired/00000000000000000001" {
				require.NoError(t, os.Mkdir(path, 0o700))
			} else {
				require.NoError(t, os.WriteFile(path, []byte("foreign"), 0o600))
			}
			rejectUnchanged(t, dir, o)
		})
	}
	index, err := temporaryIndex()
	require.NoError(t, err)
	defer index.Close()
	const cut = 1<<20 + 3
	c := chunkDisk{catalog: chunkCatalog{WALActive: true, Prefix: cut}, recovered: index, workBytes: 256 << 10}
	ids := []uint64{1, 8, 9, cut, cut + 1, cut + 100000, cut + 2, cut + 16000}
	for i, n := range ids {
		v, err := c.claimStamp(n, uint64(i+11))
		require.NoError(t, err)
		require.Zero(t, v)
	}
	for i, n := range ids {
		v, err := c.claimStamp(n, 888)
		require.NoError(t, err)
		if n <= cut {
			require.Equal(t, uint64(1), v)
		} else {
			require.Equal(t, uint64(i+11), v)
		}
	}
	require.LessOrEqual(t, cap(c.stamps), 64<<10)
}

func FuzzWALColumnFrame(f *testing.F) {
	h := segmentHeader{store: 10, number: 1, first: 1, writers: 2, groups: 4}
	seed := walTestFrame(f, h, 0)
	// Keep mutations small. The full 4097- and 25100-member frames
	// are covered by deterministic dual-lane and streaming tests.
	f.Add(numericWALFrame(f, h, numericWALRows(f, 97), true))
	f.Add(seed)
	f.Add(seed[:columnWALHeader-1])
	f.Add(seed[:len(seed)-1])
	f.Fuzz(func(t *testing.T, raw []byte) {
		frame, err := columnFrame(raw, h, 0)
		if errors.Is(err, io.ErrUnexpectedEOF) {
			_ = checkTail(raw, h, 0, h.first)
		}
		if err != nil {
			return
		}
		require.LessOrEqual(t, frame.size, len(raw))
		c := chunkDisk{disk: &disk{seriesNames: make(map[uint64]string)}, workBytes: 256 << 10}
		_ = c.readFrame(frame, 0, func(uint64, Record) error { return nil })
	})
}

// Crash with two nonempty lanes. A renamed directory or the loss of either
// retired lane is harmless only after the new root has been synchronized.
func TestDualWALRetirementCrash(t *testing.T) {
	if dir := os.Getenv("GEO_DUAL_CRASH_DIR"); dir != "" {
		step := os.Getenv("GEO_DUAL_CRASH_STEP")
		d, err := openTestDisk(dir, "wal", func(uint64, Record) error { return nil })
		require.NoError(t, err)
		cfg := testOptions("wal")
		cfg.WALWriters = 2
		seg, files, err := d.activateSegment(1, cfg)
		require.NoError(t, err)
		h, err := d.readSegment(d.walPath(seg.number), seg.number)
		require.NoError(t, err)
		var rows []residentRow
		for lane, file := range files {
			raw := walTestFrame(t, h, uint64(lane))
			_, err = file.Write(raw)
			require.NoError(t, err)
			require.NoError(t, file.Sync())
			require.NoError(t, file.Close())
			n := uint64(lane + 1)
			r := testPoint(fmt.Sprint("s", n), int64(n), float64(n))
			r.SeriesID = n
			d.recordGroup(seg, n, []Record{r}, int64(len(raw)))
			rows = append(rows, residentRow{lsn: n, record: r})
		}
		_, next, err := d.activateSegment(3, cfg)
		require.NoError(t, err)
		for _, file := range next {
			require.NoError(t, file.Close())
		}
		d.afterSealStep = func(hook string) {
			if step == hook {
				os.Exit(79)
			}
		}
		if step == "replay-root" {
			// Interrupt the second pass after it has published the missing rows,
			// but before it retires the original lane files.
			require.NoError(t, d.progress.Close())
			d.progress = nil
			d.afterSealStep = func(hook string) {
				if hook == "manifest-synced" {
					os.Exit(79)
				}
			}
			require.NoError(t, d.finishRecovery(2))
		} else {
			require.NoError(t, d.flushResident(rows, 0))
		}
		t.Fatal("missed crash hook")
	}
	for _, step := range []string{"manifest-synced", "wal-retired", "wal-removed-lane-0", "wal-removed-lane-1", "wal-removed", "replay-root"} {
		t.Run(step, func(t *testing.T) {
			dir := t.TempDir()
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestDualWALRetirementCrash$")
			cmd.Env = append(os.Environ(), "GEO_DUAL_CRASH_DIR="+dir, "GEO_DUAL_CRASH_STEP="+step)
			out, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			require.ErrorAs(t, err, &exit, "%s", out)
			require.Equal(t, 79, exit.ExitCode(), "%s", out)
			for _, mode := range []string{"wal", "memory", "wal"} {
				next, err := Open(dir, testOptions(mode))
				require.NoError(t, err)
				require.Equal(t, uint64(2), next.Snapshot().lsn)
				for n := 1; n <= 2; n++ {
					r := testPoint(fmt.Sprint("s", n), int64(n), float64(n))
					got, err := next.Snapshot().Range(t.Context(), r.Series, 0, 10)
					require.NoError(t, err)
					require.Len(t, got, 1)
					require.True(t, recordsEqual(r, got[0]))
					require.NoError(t, next.Write(t.Context(), []Record{r}))
				}
				require.Equal(t, uint64(2), next.Snapshot().lsn)
				require.NoError(t, next.Close())
				for _, kind := range []string{"wal", "retired"} {
					files, err := os.ReadDir(filepath.Join(dir, kind))
					require.NoError(t, err)
					require.Empty(t, files)
				}
			}
		})
	}
}

// Every damaged input is rejected before the first persistent mutation,
// even when opening the volume would also switch durability modes.
func TestRecoveryRejectionIsReadOnly(t *testing.T) {
	for _, mode := range []string{"wal", "memory"} {
		t.Run(mode, func(t *testing.T) {
			o := testOptions(mode)
			dir := t.TempDir()
			manifest := filepath.Join(dir, "manifest")
			artifact := filepath.Join(dir, "unknown")
			require.NoError(t, os.WriteFile(artifact, []byte("new"), 0o600))
			rejectUnchanged(t, dir, o)
			require.NoError(t, os.Remove(artifact))

			s, err := Open(dir, o)
			require.NoError(t, err)
			defer s.Close()
			rows := make([]Record, 300)
			for i := range rows {
				rows[i] = testPoint(fmt.Sprintf("s%04d", i), int64(i), float64(i))
			}
			require.NoError(t, s.Write(t.Context(), rows))
			require.NoError(t, s.Close())
			next := testOptions("memory")
			if mode == "memory" {
				next = testOptions("wal")
			}
			small := next
			small.MetadataBytes = 128 << 10
			_, err = small.resolve(detectLimits())
			require.NoError(t, err)
			require.ErrorIs(t, rejectUnchanged(t, dir, small), ErrSeriesLimit)
			files := []string{manifest}
			for _, pattern := range []string{packedName, "columns-*"} {
				paths, err := filepath.Glob(filepath.Join(dir, "blocks", "*", pattern))
				require.NoError(t, err)
				require.NotEmpty(t, paths)
				files = append(files, paths[0])
			}
			for i, path := range files {
				before, err := os.ReadFile(path)
				require.NoError(t, err)
				require.Greater(t, len(before), 8)
				damaged := bytes.Clone(before)
				if i == 0 {
					// Preserve the header checksum to isolate the magic.
					damaged[0] ^= 1
					little.PutUint32(damaged[len(damaged)-4:], crc32.Checksum(damaged[:len(damaged)-4], checksums))
				} else {
					damaged[len(damaged)-1] ^= 1
				}
				require.NoError(t, os.WriteFile(path, damaged, 0o600))
				rejectUnchanged(t, dir, next)
				require.NoError(t, os.WriteFile(path, before, 0o600))
			}
			// Restoring only the bytes we deliberately damaged suffices.
			r, err := Open(dir, next)
			require.NoError(t, err)
			defer r.Close()
			require.Equal(t, uint64(len(rows)), r.Snapshot().lsn)
			for _, i := range []int{0, 149, len(rows) - 1} {
				got, err := r.Snapshot().Range(t.Context(), rows[i].Series, 0, int64(len(rows)))
				require.NoError(t, err)
				require.Len(t, got, 1)
				require.True(t, recordsEqual(rows[i], got[0]))
			}
		})
	}
}

// Stop in each half of a durable write, using the index and receipt
// locks as barriers. The first group is acknowledged. The next scan goes
// to lane one in dual-writer mode and has no receipt at either exit.
func TestWALReceiptCrash(t *testing.T) {
	opts := DefaultStoreOptions()
	opts.ActiveMaxAge, opts.FlushInterval = time.Hour, time.Hour
	const code = 91
	leader := testPoint("leader", 90, 3)
	scan := storageRecords(t)[1]
	check := func(s *Store) {
		t.Helper()
		view := s.Snapshot()
		require.EqualValues(t, 2, view.lsn)
		for j, row := range []Record{leader, scan} {
			got, err := view.Range(t.Context(), row.Series, row.Time, row.Time)
			require.NoError(t, err)
			require.Len(t, got, 1)
			require.Equal(t, uint64(j+1), got[0].SeriesID)
			require.True(t, recordsEqual(row, got[0]))
		}
	}
	if dir := os.Getenv("GEO_RECEIPT_DIR"); dir != "" {
		var err error
		opts.WALWriters, err = strconv.Atoi(os.Getenv("GEO_RECEIPT_LANES"))
		require.NoError(t, err)
		opts.Registerer = prometheus.NewRegistry()
		s, err := Open(dir, opts)
		require.NoError(t, err)
		barrier := make(chan uint64, 1)
		s.pipeline.beforeSync = func(first uint64) error {
			if first == 2 {
				s.indexMu.RLock()
				barrier <- first
			}
			return nil
		}
		require.NoError(t, awaitWrite(t, queuePoint(t, s, leader.Series, leader.Time, 3)))
		old := s.Snapshot()
		batch, err := enqueueTest(s, []Record{scan})
		require.NoError(t, err)
		nextSync(t, barrier, 2)
		require.Eventually(t, func() bool {
			if testutil.ToFloat64(s.metrics.syncedPending) != 1 {
				return false
			}
			d := s.pipeline.disk
			d.mu.Lock()
			defer d.mu.Unlock()
			return d.last == 2
		}, 5*time.Second, time.Millisecond)
		noReceipt(t, batch.done)
		require.EqualValues(t, 1, s.last)
		if os.Getenv("GEO_RECEIPT_PHASE") == "published" {
			// complete needs mu to deliver the receipt. Publication does not.
			s.mu.Lock()
			s.indexMu.RUnlock()
			require.Eventually(t, func() bool { return s.Snapshot().lsn == 2 }, 5*time.Second, time.Millisecond)
			check(s)
			before, err := old.Range(t.Context(), scan.Series, scan.Time, scan.Time)
			require.NoError(t, err)
			require.Empty(t, before)
			require.Zero(t, testutil.ToFloat64(s.metrics.syncedPending))
			noReceipt(t, batch.done)
		}
		os.Exit(code)
	}
	for _, lanes := range []string{"1", "2"} {
		for _, phase := range []string{"synced", "published"} {
			t.Run(lanes+"_"+phase, func(t *testing.T) {
				dir := t.TempDir()
				cmd := exec.Command(os.Args[0], "-test.run=^TestWALReceiptCrash$")
				cmd.Env = append(os.Environ(), "GEO_RECEIPT_DIR="+dir, "GEO_RECEIPT_LANES="+lanes, "GEO_RECEIPT_PHASE="+phase)
				out, err := cmd.CombinedOutput()
				var exit *exec.ExitError
				require.ErrorAs(t, err, &exit, "%s", out)
				require.Equal(t, code, exit.ExitCode(), "%s", out)
				s, err := Open(dir, opts)
				require.NoError(t, err)
				defer func() { require.NoError(t, s.Close()) }()
				check(s)
				require.NoError(t, s.Write(t.Context(), []Record{scan}))
				check(s)
			})
		}
	}
}

// Exercise the payload parser without discarding every mutation at the
// enclosing frame CRC. The frame reader has already proved these size and
// row-count bounds. Only successful, gap-free frames may replay all rows.
func FuzzWALColumnPayload(f *testing.F) {
	h := segmentHeader{store: 10, number: 1, first: 1, writers: 2, groups: 4}
	add := func(raw []byte) {
		frame, err := columnFrame(raw, h, 0)
		require.NoError(f, err)
		f.Add(uint8(frame.rows), frame.payload)
	}
	add(walTestFrame(f, h, 0))
	add(numericWALFrame(f, h, numericWALRows(f, 97), true))
	f.Fuzz(func(t *testing.T, count uint8, payload []byte) {
		if count == 0 || len(payload) < 32+25*int(count) || len(payload) > 1<<20 {
			return
		}
		frame := walColumnFrame{first: 1, rows: uint64(count), payload: payload}
		c := chunkDisk{disk: &disk{seriesNames: make(map[uint64]string)}, workBytes: 256 << 10}
		var seen uint64
		err := c.readFrame(frame, 0, func(n uint64, r Record) error {
			seen++
			if n != seen || n > frame.rows || r.native == nil || r.SeriesID == 0 || r.SeriesID > n || r.Series == "" || c.seriesNames[r.SeriesID] != r.Series {
				t.Fatalf("invalid replay row %d of %d", n, count)
			}
			return nil
		})
		if err == nil && seen != frame.rows {
			t.Fatalf("incomplete replay: %d of %d", seen, count)
		}
	})
}
