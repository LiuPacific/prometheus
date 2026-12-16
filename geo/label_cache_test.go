// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"fmt"
	"strings"
	"testing"
	"unsafe"

	"github.com/cespare/xxhash/v2"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	v2 "github.com/prometheus/prometheus/geo/writepb/v2"
)

func TestLabelCacheBindsOnlyPublishedIdentities(t *testing.T) {
	require.LessOrEqual(t, int(unsafe.Sizeof(nativeObservation{})), 112)
	cfg, msg := v2Fixture()
	b := msg.Batches[2]
	b.Count, b.TimestampMs = 2, nil
	b.Series = []uint32{0, 0}
	b.X, b.Y = []float64{1, 2}, []float64{-1, -2}
	b.TimestampsMs = []int64{0, 1}
	s, err := Open(t.TempDir(), testOptions("memory"))
	require.NoError(t, err)
	defer s.Close()
	h, err := NewReceiver(s, cfg)
	require.NoError(t, err)
	raw, err := proto.Marshal(msg)
	require.NoError(t, err)
	decode := func() []Record {
		rows, err := decodeV2Records(t.Context(), raw, h.opts, nil, nil)
		require.NoError(t, err)
		require.Len(t, rows, 5)
		return rows
	}
	for _, r := range decode() {
		require.Nil(t, r.native.known)
	}
	postV2(t, h, msg, 204)
	dict := s.budget.snapshot()[metadataStage].used()
	cached := decode()
	used := s.budget.snapshot()[metadataStage].used()
	require.Greater(t, used, dict)
	for _, r := range cached {
		require.NotNil(t, r.native.known)
		require.Same(t, s.summaries[r.Series], r.native.known)
		require.Same(t, unsafe.StringData(r.native.known.name), unsafe.StringData(r.Series))
	}
	require.Same(t, cached[3].native.known, cached[4].native.known)
	require.NoError(t, h.ApplyOptions(cfg))
	again := decode()
	require.Equal(t, used, s.budget.snapshot()[metadataStage].used())
	s.labels.clear()
	require.Equal(t, dict, s.budget.snapshot()[metadataStage].used())
	for j, r := range again {
		require.Same(t, cached[j].native.known, r.native.known)
	}
	require.NoError(t, s.writePrepared(t.Context(), again, nil))
	require.Equal(t, uint64(5), s.Snapshot().lsn)
	// A caller writing to another store must resolve that dictionary, even
	// when it supplies records just decoded against the first store.
	other, err := Open(t.TempDir(), testOptions("wal"))
	require.NoError(t, err)
	defer other.Close()
	require.NoError(t, other.Write(t.Context(), []Record{testPoint("prior", 0, 0)}))
	require.NoError(t, other.Write(t.Context(), cached))
	require.Equal(t, uint64(6), other.Snapshot().lsn)
	for _, r := range cached {
		ss := other.summaries[r.Series]
		require.NotNil(t, ss)
		require.NotSame(t, r.native.known, ss)
		require.NotEqual(t, r.native.known.id, ss.id)
	}
	require.Equal(t, uint64(5), s.Snapshot().lsn)
}

func TestLabelCacheShardCollisionAndReorderedLabels(t *testing.T) {
	cfg, msg := v2Fixture()
	msg.Batches = msg.Batches[2:]
	b := msg.Batches[0]
	s, err := Open(t.TempDir(), testOptions("wal"))
	require.NoError(t, err)
	defer s.Close()
	h, err := NewReceiver(s, cfg)
	require.NoError(t, err)
	signature := func(id string) uint64 {
		b.Labels = []*v2.Column{v2.Strings("id", []string{id}), v2.Strings("site", []string{"east"})}
		return xxhash.Sum64(labelSignature(b, nil)) % uint64(len(s.labels.shards))
	}
	orig := "unit"
	bucket := signature(orig)
	var collision string
	for j := range 2048 {
		k := fmt.Sprintf("other%d", j)
		if signature(k) == bucket {
			collision = k
			break
		}
	}
	require.NotEmpty(t, collision)
	for round := range 3 {
		for j, k := range []string{orig, collision} {
			signature(k)
			b.X[0] = float64(j + 1)
			if round == 2 {
				b.Labels[0], b.Labels[1] = b.Labels[1], b.Labels[0]
			}
			postV2(t, h, msg, 204)
		}
	}
	require.Len(t, s.labels.shards[bucket].entries, 2)
	require.Equal(t, uint64(2), s.Snapshot().lsn)
	signature(orig)
	postV2(t, h, msg, 400)
	require.NoError(t, s.Drain(t.Context()))
	for j, k := range []string{orig, collision} {
		name := strings.Replace(`{"__name__":"car_location","id":"$","site":"east"}`, "$", k, 1)
		rows, err := s.Snapshot().Range(t.Context(), name, 0, 0)
		require.NoError(t, err)
		require.Len(t, rows, 1)
		require.Equal(t, float64(j+1), rows[0].native.memberAt(0, nil).x)
	}
}
