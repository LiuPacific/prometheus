// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo/writepb"
)

func TestLegacyColumnStreamingRoundTrip(t *testing.T) {
	dir := t.TempDir()
	d, err := openDisk(dir, func(uint64, Record) error { return nil })
	require.NoError(t, err)
	records := storageRecords(t)
	// Exercise dense and sparse member attributes, empty geometry, long
	// observation attributes, duplicate points, and negative-zero coordinates.
	var scan writepb.Observation
	require.NoError(t, proto.Unmarshal(records[1].Body, &scan))
	members := scan.GetMultipoint()
	for len(members.Points) < 2048 {
		members.Points = append(members.Points, members.Points...)
	}
	for i, p := range members.Points {
		p = proto.CloneOf(p)
		members.Points[i] = p
		if p.Attrs == nil {
			p.Attrs = Attributes{}
		}
		p.X = proto.Float64(math.Copysign(0, -1))
		p.Attrs["dense"] = attributeNumber(0)
		if i%93 == 0 {
			p.Attrs["sparse"] = attributeText("")
		}
	}
	scan.Attrs["description"] = attributeText(strings.Repeat("a", 128<<10))
	records[1].Body, err = proto.MarshalOptions{Deterministic: true}.Marshal(&scan)
	require.NoError(t, err)
	require.NoError(t, d.appendGroup(1, records))
	require.NoError(t, d.seal(3))
	require.NoError(t, d.close())
	block, err := openGeoBlock(d.blockPath(1, 3), 3)
	require.NoError(t, err)
	defer func() { require.NoError(t, block.close()) }()
	reader := legacyFrames{block: block, first: 1, workBytes: 1, scratchDir: t.TempDir()}
	defer reader.closeFrame()
	for i, original := range records {
		lsn := uint64(i + 1)
		f, err := reader.read(lsn)
		require.NoError(t, err)
		require.Equal(t, packRecord(original), f[frameHeader:])
		r, err := decodeChunkFrame(f, lsn)
		require.NoError(t, err)
		require.Equal(t, original, r)
	}
}
