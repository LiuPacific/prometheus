// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bufio"
	"bytes"
	"hash/crc32"
	"math"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	v2 "github.com/prometheus/prometheus/geo/writepb/v2"
)

func TestShapeOffsetsCheckBeforeSubtracting(t *testing.T) {
	// Without an explicit range check each signed difference can be
	// positive on 32-bit hosts despite wrapping around the whole address space.
	var offsets memberOffsets
	for _, off := range []uint32{0, 1 << 30, 2 << 30, 3 << 30, 8} {
		offsets = little.AppendUint32(offsets, off)
	}
	require.False(t, offsets.valid(8, 2))
	require.False(t, memberOffsets([]byte{0, 0, 0, 0, 1}).valid(0, 0))
}

func TestShapeColumnChecksums(t *testing.T) {
	opts, req := shapeFixture()
	wire, err := proto.Marshal(req)
	require.NoError(t, err)
	rows, err := decodeV2Records(t.Context(), wire, &opts, nil, nil)
	require.NoError(t, err)
	for i := range rows {
		rows[i].SeriesID = uint64(i + 1)
	}
	page, err := encodeColumnRows(nil, rows)
	require.NoError(t, err)
	require.Equal(t, "CP32", string(page[:4]))
	for j, r := range rows {
		need, err := replayRowBound(page, j)
		require.NoError(t, err)
		require.LessOrEqual(t, need, replayBound(rows[j:j+1]))
		if r.native.topology() != nil {
			owned := ownedRecord(r, nil)
			require.True(t, recordsEqual(r, owned))
			require.NotSame(t, r.native.topology(), owned.native.topology())
			require.GreaterOrEqual(t, copySize(r, nil), r.nativeBytes())
		}
		q := &Query{memoryLeft: need, left: QueryLimits{MaxBytes: math.MaxInt, MaxMembers: math.MaxInt}}
		got, err := readColumnRange(page, j, j+1, q, true)
		require.NoError(t, err)
		require.True(t, recordsEqual(r, got[0]))
		require.GreaterOrEqual(t, q.memoryLeft, 0)
	}
	start := 24 + 25*len(rows)
	dir := 4 * (len(rows) + 1)
	end := start + dir + int(little.Uint32(page[start+dir-4:]))
	for _, i := range []int{13, start, start + dir + 1, end, len(page) - 1} {
		bad := slices.Clone(page)
		bad[i] ^= 1
		_, err = decodeColumnRows(bad)
		require.Error(t, err)
	}
	// A valid checksum alone cannot justify a spurious offset on a point,
	// a truncated ring table or a different number of positions.
	for _, i := range []int{4, 12, dir, dir + 8, dir + 16, end - start - 4} {
		bad := slices.Clone(page)
		little.PutUint32(bad[start+i:], math.MaxUint32)
		little.PutUint32(bad[end:], crc32.Checksum(bad[start:end], checksums))
		_, err = decodeColumnRows(bad)
		require.ErrorIs(t, err, errColumnPage)
	}
	r := rows[2]
	var buf bytes.Buffer
	output := &diskPageOutput{out: bufio.NewWriter(&buf)}
	require.NoError(t, writeColumnScan(output, r))
	require.NoError(t, output.out.Flush())
	row := nativePartRow{id: r.SeriesID, time: r.Time, kind: polygonBody}
	row.column.count = 1
	raw := buf.Bytes()
	require.Equal(t, "GP32", string(raw[:4]))
	header := shapeHeaderSize + len(r.native.topology().data)
	checksum := len(raw) - 4
	for _, i := range []int{4, 12, 13, shapeHeaderSize + 8, header + 20, checksum - 8, checksum} {
		bad := slices.Clone(raw)
		bad[i] ^= 1
		_, err = readColumnScan(bad, row, nil)
		require.Error(t, err)
	}
	bad := slices.Clone(raw)
	little.PutUint32(bad[header-4:], 9)
	little.PutUint32(bad[checksum:], crc32.Update(crc32.Checksum(bad[:header], checksums), checksums, bad[checksum-8:checksum]))
	_, err = readColumnScan(bad, row, nil)
	require.ErrorIs(t, err, errNativePart)
	row.kind = multiPolygonBody
	_, err = readColumnScan(raw, row, nil)
	require.ErrorIs(t, err, errNativePart)
}

func horizontalPath(n int) []xy {
	path := make([]xy, n)
	for i := range path {
		path[i] = xy{float64(i), 0}
	}
	return path
}

func longRing(n int) []xy {
	width := float64(n - 4)
	return append(horizontalPath(n-3), xy{width, 2}, xy{0, 2}, xy{0, 0})
}

func TestShapePageBoundaries(t *testing.T) {
	cfg, _ := shapeFixture()
	req := new(v2.Request)
	var want []float64
	add := func(b *v2.Batch, v float64) {
		b.TimestampMs = proto.Int64(int64(len(want) + 1))
		b.ObsAttrs = []*v2.Column{v2.Strings("quality", []string{"GOOD"})}
		req.Batches = append(req.Batches, b)
		want = append(want, v)
	}
	add(pathBatch(multiLineBody), 0)
	add(pathBatch(multiPolygonBody), 0)
	for _, n := range []int{255, 256, 257, 100000} {
		add(pathBatch(lineBody, horizontalPath(n)), float64(n-1))
		add(pathBatch(polygonBody, longRing(n)), 2*float64(n-4))
	}
	add(pathBatch(multiLineBody, horizontalPath(256), horizontalPath(257)), 511)
	add(pathBatch(polygonBody, rectanglePath(-1, -1, 260, 4), longRing(257)), 260*4-253*2)
	opts := parallelOptions("wal")
	opts.MemoryBytes = 256 << 20
	opts.WALWriters = 2
	opts.WALPageWait = 0
	opts.WALBufferBytes = 16 << 10
	dir := t.TempDir()
	for pass := range 2 {
		s, err := Open(dir, opts)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, s.Close()) })
		h, err := NewReceiver(s, cfg)
		require.NoError(t, err)
		if pass == 0 {
			sendShape(t, h, req, 204)
		}
		for i, b := range req.Batches {
			q := h.NewQuery(s.Snapshot(), DefaultQueryLimits())
			it, err := q.Select(t.Context(), metricMatchers(b.Metric), b.GetTimestampMs(), proto.Int64(0))
			require.NoError(t, err)
			require.True(t, it.Next(), "%v", it.Err())
			row := it.At()
			pts := row.Points()
			require.False(t, pts.Next())
			coords, ok := row.Coordinates()
			require.True(t, ok)
			require.True(t, slices.Equal(b.X, coords.columns.x))
			require.True(t, slices.Equal(b.Y, coords.columns.y))
			rings, vertices := coords.columns.shape.offsets()
			require.Equal(t, appendOffsets(nil, b.VertexOffsets), []byte(vertices))
			require.Equal(t, appendOffsets(nil, b.RingOffsets), []byte(rings))
			require.False(t, it.Next())
			require.NoError(t, it.Err())
			it.Close()
			sel, err := q.PrepareSelection(t.Context(), metricMatchers(b.Metric), b.GetTimestampMs(), proto.Int64(0), nil)
			require.NoError(t, err)
			op := "geo_area"
			if isLine(byte(b.Geometry)) {
				op = "geo_length"
			}
			values, err := sel.ShapeValues(op, nil, 1)
			require.NoError(t, err)
			require.Len(t, values, 1)
			require.Equal(t, want[i], values[0].Value)
			q.ReleaseSamples(values)
			require.Equal(t, DefaultQueryLimits().MaxBytes, q.memoryLeft)
		}
		sendShape(t, h, req, 204)
		require.Equal(t, uint64(len(want)), s.Snapshot().lsn)
		require.NoError(t, s.Close())
	}
}

func TestShapeAfterAcknowledgedCrash(t *testing.T) {
	cfg, req := shapeFixture()
	b := pathBatch(polygonBody, longRing(4096))
	b.TimestampMs = proto.Int64(9000)
	req.Batches = append(req.Batches, b)
	mode := os.Getenv("GEO_SHAPE_CRASH_MODE")
	options := func(name string) StoreOptions {
		if name == "memory" {
			return parallelOptions("memory")
		}
		o := parallelOptions("wal")
		o.WALWriters, _ = strconv.Atoi(name)
		o.WALPageWait = 0
		o.WALBufferBytes = 4096
		return o
	}
	if dir := os.Getenv("GEO_SHAPE_CRASH_DIR"); dir != "" {
		s, err := Open(dir, options(mode))
		require.NoError(t, err)
		h, err := NewReceiver(s, cfg)
		require.NoError(t, err)
		sendShape(t, h, &v2.Request{Batches: req.Batches[3:4]}, 204)
		require.NoError(t, s.Drain(t.Context()))
		sendShape(t, h, req, 204)
		require.Equal(t, uint64(11), s.Snapshot().lsn)
		os.Exit(73)
	}
	for _, mode := range []string{"1", "2", "memory"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			cmd := exec.Command(os.Args[0], "-test.run=^TestShapeAfterAcknowledgedCrash$")
			cmd.Env = append(os.Environ(), "GEO_SHAPE_CRASH_DIR="+dir, "GEO_SHAPE_CRASH_MODE="+mode)
			out, err := cmd.CombinedOutput()
			var status *exec.ExitError
			require.ErrorAs(t, err, &status, "%s", out)
			require.Equal(t, 73, status.ExitCode(), "%s", out)
			s, err := Open(dir, options(mode))
			require.NoError(t, err)
			defer func() { require.NoError(t, s.Close()) }()
			want := uint64(11)
			if mode == "memory" {
				want = 3
			}
			require.Equal(t, want, s.Snapshot().lsn)
			h, err := NewReceiver(s, cfg)
			require.NoError(t, err)
			// A retry compares the entire body of each recovered row.
			sendShape(t, h, req, 204)
			require.Equal(t, uint64(11), s.Snapshot().lsn)
			q := h.NewQuery(s.Snapshot(), DefaultQueryLimits())
			sel, err := q.PrepareSelection(t.Context(), metricMatchers("polygon"), 9000, proto.Int64(0), nil)
			require.NoError(t, err)
			samples, err := sel.ShapeValues("geo_area", nil, 1)
			require.NoError(t, err)
			require.Len(t, samples, 1)
			require.Equal(t, float64(2*4092), samples[0].Value)
			q.ReleaseSamples(samples)
		})
	}
}

func FuzzShapeTopology(f *testing.F) {
	_, in := shapeFixture()
	for _, b := range in.Batches[2:] {
		wire, err := proto.Marshal(b)
		require.NoError(f, err)
		f.Add(wire)
	}
	opts, _ := shapeFixture()
	h := new(Receiver)
	require.NoError(f, h.ApplyOptions(opts))
	f.Fuzz(func(t *testing.T, b []byte) {
		if len(b) > 1<<16 {
			t.Skip()
		}
		wire := append([]byte{0x3a}, protowire.AppendBytes(nil, b)...)
		rows, err := decodeV2Records(t.Context(), wire, h.opts, nil, nil)
		if err != nil {
			return
		}
		page, err := encodeColumnRows(nil, rows)
		require.NoError(t, err)
		got, err := decodeColumnRows(page)
		require.NoError(t, err)
		for i, r := range rows {
			require.True(t, recordsEqual(r, got[i]))
			if typ := r.native.topology(); typ != nil {
				require.True(t, typ.valid(r.native.memberCount()))
			}
		}
	})
}
