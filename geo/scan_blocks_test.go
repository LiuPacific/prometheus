// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo/geotest"
)

func TestScanBlockReuse(t *testing.T) {
	for _, mode := range []string{"memory", "wal"} {
		t.Run(mode, func(t *testing.T) {
			s, err := Open(t.TempDir(), parallelOptions(mode))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, s.Close()) })
			cfg, req := receiverFixture()
			h, err := NewReceiver(s, cfg)
			require.NoError(t, err)
			update := func(ts int64, n int, x float64) {
				series := req.Series[0]
				series.Observations = series.Observations[:1]
				obs := series.Observations[0]
				obs.TimestampMs = proto.Int64(ts)
				points := make([]*geotest.Point, n)
				for i := range points {
					points[i] = &geotest.Point{X: proto.Float64(x), Y: proto.Float64(-x), Attrs: map[string]*geotest.Attribute{"confidence": attributeNumber(x)}}
				}
				obs.GetMultipoint().Points = points
				postStoreObservations(t, h, series, 204)
			}
			b := s.budget
			pool := func() *memberColumns {
				b.mu.Lock()
				defer b.mu.Unlock()
				if pg := b.wires.scans[4][1]; pg != nil {
					return pg.scan.columns
				}
				return nil
			}
			resident := func(lsn uint64) (*memberColumns, func()) {
				r, unpin, ok, err := s.borrowResident(lsn, nil, nil)
				require.NoError(t, err)
				require.True(t, ok)
				t.Cleanup(func() {
					if unpin != nil {
						unpin()
					}
				})
				return r.native.columns, func() { unpin(); unpin = nil }
			}

			update(1, 128, 3)
			old, release := resident(1)
			require.Equal(t, uint8(5), old.sizeClass)
			require.NoError(t, s.Drain(t.Context()))
			require.Nil(t, pool())
			update(2, 128, 19)
			next, releaseNext := resident(2)
			require.NotSame(t, old, next)
			releaseNext()
			require.NoError(t, s.Drain(t.Context()))
			require.Same(t, next, pool())
			update(3, 128, math.Copysign(0, -1))
			current, releaseCurrent := resident(3)
			require.Same(t, next, current)
			require.Nil(t, pool())
			for i := range 128 {
				require.Zero(t, math.Float64bits(current.x[i]))
				require.Zero(t, math.Float64bits(current.y[i]))
				require.Zero(t, current.attrs[0].numbers[i])
				require.Equal(t, math.Float64bits(3), old.attrs[0].numbers[i])
			}
			release()
			releaseCurrent()
			require.NoError(t, s.Drain(t.Context()))
			require.Same(t, next, pool())
			// An unsupported shape takes the general path. Its allocation
			// cannot be mistaken for a reusable, equal-sized block.
			update(4, 127, 4)
			other, releaseOther := resident(4)
			require.Zero(t, other.sizeClass)
			releaseOther()
			require.NoError(t, s.Drain(t.Context()))
			require.Same(t, next, pool())
			b.mu.Lock()
			b.dropScratch()
			b.mu.Unlock()
			require.Nil(t, pool())
			require.Zero(t, b.snapshot()[decodeStage].owned)
			all, err := s.Snapshot().Range(t.Context(), `{"__name__":"fire_hotspots","region":"forest_17"}`, 1, 4)
			require.NoError(t, err)
			require.Len(t, all, 4)
			for i, v := range []float64{3, 19, 0, 4} {
				col := all[i].native.columns
				require.Equal(t, v, col.x[0])
				require.Equal(t, math.Float64bits(v), col.attrs[0].numbers[0])
			}
		})
	}
}
