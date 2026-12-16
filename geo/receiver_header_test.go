// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"fmt"
	"math"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	v2 "github.com/prometheus/prometheus/geo/writepb/v2"
)

func fixedBatch(n int, metric string) *v2.Batch {
	b := &v2.Batch{Metric: metric, Count: uint32(n), SeriesCount: uint32(n), TimestampMs: proto.Int64(1), Geometry: v2.Geometry_POINT}
	names := make([]string, n)
	values := make([]float64, n)
	for i := range n {
		names[i] = fmt.Sprintf("vehicle-%03d", i)
		b.Series = append(b.Series, uint32(n-i-1))
		b.X = append(b.X, float64(i))
		b.Y = append(b.Y, -float64(i))
		values[i] = float64(i) / 10
	}
	b.Labels = []*v2.Column{v2.Strings("id", names)}
	b.PointAttrs = []*v2.Column{v2.Numbers("speed", values)}
	return b
}

func TestBatchHeaderCache(t *testing.T) {
	s, err := Open(t.TempDir(), parallelOptions("memory"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	opts, _ := v2Fixture()
	h, err := NewReceiver(s, opts)
	require.NoError(t, err)
	b := fixedBatch(50, "car_location")
	for ts := int64(1); ts <= 3; ts++ {
		*b.TimestampMs = ts
		b.X[0] = float64(ts)
		postV2(t, h, &v2.Request{Batches: []*v2.Batch{b}}, 204)
	}
	raw, err := proto.Marshal(b)
	require.NoError(t, err)
	var parsed v2.Batch
	xy, err := decodeBatchHeader(raw, &parsed, s.labels)
	require.NoError(t, err)
	require.NotNil(t, xy.header)
	require.Len(t, parsed.Series, 50)
	require.Equal(t, uint32(49), parsed.Series[0])
	wire := func(body []byte) []byte {
		return protowire.AppendBytes(protowire.AppendTag(nil, 7, protowire.BytesType), body)
	}
	// A field after the timestamp can change any earlier header. Do
	// not hide it behind an entry for an identical initial prefix.
	for _, tail := range [][]byte{
		protowire.AppendString(protowire.AppendTag(nil, 1, protowire.BytesType), "unknown"),
		protowire.AppendVarint(protowire.AppendTag(nil, 2, protowire.VarintType), 2),
		protowire.AppendVarint(protowire.AppendTag(nil, 4, protowire.VarintType), 1),
		protowire.AppendFixed32(protowire.AppendTag(nil, 6, protowire.Fixed32Type), 0),
	} {
		_, err := decodeV2Records(t.Context(), wire(slices.Concat(raw, tail)), h.opts, nil, nil)
		require.Error(t, err)
	}
	// New data and current declarations are always validated.
	b.X[0] = math.Inf(1)
	corrupt, err := proto.Marshal(b)
	require.NoError(t, err)
	_, err = decodeV2Records(t.Context(), wire(corrupt), h.opts, nil, nil)
	require.ErrorContains(t, err, "finite")
	b.X[0] = 17
	b.Series[0], b.Series[1] = b.Series[1], b.Series[0]
	swapped, err := proto.Marshal(b)
	require.NoError(t, err)
	rows, err := decodeV2Records(t.Context(), wire(swapped), h.opts, nil, nil)
	require.NoError(t, err)
	require.Contains(t, rows[0].Series, "vehicle-048")
	require.Contains(t, rows[1].Series, "vehicle-049")
	clear(swapped)
	require.Equal(t, 17., rows[0].native.memberAt(0, nil).x)
	cfg, _ := v2Fixture()
	delete(cfg.Metrics["car_location"].PointAttributes, "speed")
	require.NoError(t, h.ApplyOptions(cfg))
	_, err = decodeV2Records(t.Context(), wire(raw), h.opts, nil, nil)
	require.ErrorContains(t, err, "undeclared")
	s.labels.clear()
	xy, err = decodeBatchHeader(raw, &parsed, s.labels)
	require.NoError(t, err)
	require.Nil(t, xy.header)
}

func TestDensePointBlocks(t *testing.T) {
	s, err := Open(t.TempDir(), parallelOptions("wal"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	opts, _ := v2Fixture()
	h, err := NewReceiver(s, opts)
	require.NoError(t, err)
	b := fixedBatch(50, "car_location")
	write := func(ts int64, value float64) {
		*b.TimestampMs = ts
		for i := range b.X {
			b.X[i], b.Y[i], b.PointAttrs[0].Numbers[i] = value, -value, value
		}
		postV2(t, h, &v2.Request{Batches: []*v2.Batch{b}}, 204)
	}
	pool := func() *memoryPage {
		s.budget.mu.Lock()
		defer s.budget.mu.Unlock()
		return s.budget.wires.dense[50][1]
	}
	write(10, 71)
	r, unpin, ok, err := s.borrowResident(17, nil, nil)
	require.NoError(t, err)
	require.True(t, ok)
	require.True(t, r.pointStorage().reusablePoint)
	require.NoError(t, s.Drain(t.Context()))
	require.Nil(t, pool())
	write(11, 83)
	require.NoError(t, s.Drain(t.Context()))
	page := pool()
	require.NotNil(t, page)
	require.NotSame(t, r.pointStorage(), page)
	write(12, math.Copysign(0, -1))
	require.Nil(t, pool())
	next, release, ok, err := s.borrowResident(121, nil, nil)
	require.NoError(t, err)
	require.True(t, ok)
	require.Same(t, page, next.pointStorage())
	for i := range page.x {
		require.Equal(t, uint64(0), math.Float64bits(page.x[i]))
		require.Equal(t, uint64(0), math.Float64bits(page.y[i]))
		require.Zero(t, page.point[0].numbers[i])
		require.Equal(t, 71., r.pointStorage().x[i])
		require.Equal(t, math.Float64bits(71), r.pointStorage().point[0].numbers[i])
	}
	unpin()
	release()
	require.NoError(t, s.Drain(t.Context()))
	require.Same(t, page, pool())
	budget := s.budget
	budget.mu.Lock()
	size := budget.wires.columnBytes
	budget.window += 4
	budget.trimColumnBlocks()
	left := budget.wires.columnBytes
	budget.mu.Unlock()
	require.Positive(t, size)
	require.Zero(t, left)
	require.Nil(t, pool())
}
