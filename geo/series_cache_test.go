// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"encoding/binary"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo/geotest"
	readv1 "github.com/prometheus/prometheus/geo/readpb/v1"
)

func seriesPageFixture(t *testing.T, mode string) (*Store, *Receiver) {
	t.Helper()
	o := parallelOptions(mode)
	o.SeriesPages = true
	o.QueryCacheBytes = 24 << 20
	s, err := Open(t.TempDir(), o)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	cfg, _ := receiverFixture()
	h, err := NewReceiver(s, cfg)
	require.NoError(t, err)
	return s, h
}

func awaitSeriesPages(t *testing.T, s *Store, rows int) {
	t.Helper()
	c := s.budget.recent.cache.series
	require.Eventually(t, func() bool {
		c.mu.RLock()
		defer c.mu.RUnlock()
		return !c.building.Load() && c.live != nil && c.live.rows == rows
	}, 5*time.Second, time.Millisecond)
}

func TestSeriesPromotionDuringIngest(t *testing.T) {
	s, h := seriesPageFixture(t, "memory")
	postStoreObservations(t, h, vehicleSeries(10, 1), 204)
	require.NoError(t, s.Drain(t.Context()))
	b := s.budget
	c := b.recent.cache.series
	request := func() {
		s.filesMu.RLock()
		defer s.filesMu.RUnlock()
		s.requestSeriesPages()
	}
	func() {
		for range seriesBusyWrites {
			require.True(t, b.tryReceipt())
			defer b.releaseReceipt()
		}
		request()
		require.False(t, c.building.Load())
		require.Nil(t, c.live)
		require.Equal(t, b.directoryBytes(), b.snapshot()[cacheStage].owned)
	}()
	c.retryAt.Store(0)
	request()
	awaitSeriesPages(t, s, 1)
}

func TestSeriesPagesSparseTimestampsAcrossUpdates(t *testing.T) {
	for _, mode := range []string{"wal", "memory"} {
		t.Run(mode, func(t *testing.T) {
			s, h := seriesPageFixture(t, mode)
			data := vehicleSeries(0, 0)
			for i := 1; i < 300; i++ {
				data.Observations = append(data.Observations, vehicleSeries(int64(i)*2, float64(i)).Observations[0])
			}
			postStoreObservations(t, h, data, 204)
			before := s.Snapshot()
			require.NoError(t, s.Drain(t.Context()))
			b := s.budget
			require.Equal(t, b.directoryBytes(), b.snapshot()[cacheStage].owned)
			// No write, replay or non-query range scan may populate pages.
			got, err := before.Range(t.Context(), vehicleLabels, 0, 2)
			require.NoError(t, err)
			require.Len(t, got, 2)
			require.Equal(t, b.directoryBytes(), b.snapshot()[cacheStage].owned)
			read := func(v View, at int64) *readv1.Row {
				q := NewQuery(v, h.QuerySchemas(), DefaultQueryLimits())
				rows := decodeLookup(t, q, &readv1.LookupRequest{Metric: "vehicle_position", Label: "vehicle", Values: []string{"A"}, StartMs: at, MaxAgeMs: proto.Int64(10)})
				require.Len(t, rows, 1)
				return rows[0]
			}
			require.Equal(t, []float64{299}, read(before, 598).X)
			awaitSeriesPages(t, s, 300)
			for _, n := range []int64{0, 2, 137, 254, 255, 256, 597, 598, 599} {
				require.Equal(t, []float64{float64(n / 2)}, read(before, min(n, 599)).X)
			}
			require.Equal(t, readv1.Row_STALE, read(before, 612).Kind)
			require.Equal(t, readv1.Row_MISSING, read(before, -1).Kind)
			require.Positive(t, testutil.ToFloat64(s.metrics.seriesHits))
			postStoreObservations(t, h, vehicleSeries(137, 159), 204)
			after := s.Snapshot()
			// The live frontier advanced, but the newest observation of
			// this series is still the one at 598.
			hits := testutil.ToFloat64(s.metrics.seriesHits)
			require.Equal(t, []float64{299}, read(after, 599).X)
			require.Equal(t, hits+1, testutil.ToFloat64(s.metrics.seriesHits))
			require.Equal(t, []float64{68}, read(before, 137).X)
			require.Equal(t, []float64{159}, read(after, 137).X)
			require.NoError(t, s.Drain(t.Context()))
			require.Equal(t, []float64{159}, read(after, 137).X)
			require.Equal(t, []float64{68}, read(before, 137).X)
			// A refresh containing the late row cannot change an older view.
			b.recent.cache.series.retryAt.Store(0)
			s.filesMu.RLock()
			outcome := s.buildSeriesPages(b.recent.cache)
			s.filesMu.RUnlock()
			require.Contains(t, []string{"complete", "partial"}, outcome)
			require.Equal(t, []float64{68}, read(before, 137).X)
			require.Equal(t, []float64{159}, read(after, 137).X)
			postStoreObservations(t, h, vehicleSeries(599, 61), 204)
			require.Equal(t, []float64{61}, read(s.Snapshot(), 600).X)
			require.Equal(t, []float64{299}, read(after, 600).X)
		})
	}
}

func TestSeriesPageSeekEdges(t *testing.T) {
	for _, times := range [][]int64{
		{math.MaxInt64},
		{math.MaxInt64, math.MinInt64},
		{math.MaxInt64, math.MaxInt64 - 1, math.MinInt64 + 1, math.MinInt64},
		{math.MaxInt64, 4, 1, -90, math.MinInt64},
		{11, 9, 7, 5, 3, 1, -1, -3},
		{100, 90, 79, 73, 72, 4, 0, -2, -5, -127},
	} {
		p := &seriesKeys{count: len(times)}
		copy(p.times[:], times)
		s := numericSeries{first: p}
		for _, at := range append([]int64{math.MinInt64, math.MinInt64 + 1, math.MaxInt64, math.MaxInt64 - 1}, times...) {
			for offset := int64(-16); offset <= 16; offset++ {
				want := 0
				for want < len(times) && times[want] > at+offset {
					want++
				}
				page, actual := s.seek(at + offset)
				if want == len(times) {
					require.Nil(t, page)
				} else {
					require.Same(t, p, page)
					require.Equal(t, want, actual)
				}
			}
		}
	}
}

func TestSeriesPagesProjectedScanAndRetirement(t *testing.T) {
	s, h := seriesPageFixture(t, "wal")
	_, data := receiverFixture()
	input := data.Series[0]
	input.Observations = input.Observations[:1]
	obs := input.Observations[0]
	obs.Attrs = nil
	points := obs.GetMultipoint()
	points.Points = nil
	for i := range 128 {
		points.Points = append(points.Points, &geotest.Point{X: proto.Float64(float64(i)), Y: proto.Float64(2), Attrs: map[string]*geotest.Attribute{"confidence": attributeNumber(float64(i))}})
	}
	postStoreObservations(t, h, input, 204)
	require.NoError(t, s.Drain(t.Context()))
	req := &readv1.LookupRequest{Metric: "fire_hotspots", Label: "region", Values: []string{"forest_17"}, MaxAgeMs: proto.Int64(0)}
	q := func() *Query { return NewQuery(s.Snapshot(), h.QuerySchemas(), DefaultQueryLimits()) }
	full := decodeLookup(t, q(), req)
	awaitSeriesPages(t, s, 1)
	require.True(t, proto.Equal(full[0], decodeLookup(t, q(), req)[0]))
	var coordinateHit float64
	if binary.NativeEndian.Uint16([]byte{1, 0}) == 1 {
		coordinateHit = 1
	}
	require.Equal(t, coordinateHit, testutil.ToFloat64(s.metrics.seriesHits))
	req.Count = &readv1.Count{Field: "confidence", Ge: 71}
	var buf LookupBuffer
	require.Equal(t, uint64(57), decodeBufferedLookup(t, q(), req, &buf)[0].Count)
	page := buf.scan
	require.NotNil(t, page)
	require.Zero(t, page.row)
	require.Zero(t, page.attrs)
	require.Zero(t, page.columns)
	require.Equal(t, coordinateHit+1, testutil.ToFloat64(s.metrics.seriesHits))
	req.Count.Ge = 10
	require.Equal(t, uint64(118), decodeBufferedLookup(t, q(), req, &buf)[0].Count)
	require.Same(t, page, buf.scan)
	limits := DefaultQueryLimits()
	limits.MaxMembers = 255
	limited := NewQuery(s.Snapshot(), h.QuerySchemas(), limits)
	_, err := limited.Lookup(t.Context(), req, 100, nil)
	require.ErrorIs(t, err, ErrQueryLimit)
	require.Equal(t, limits.MaxBytes, limited.memoryLeft)
	req.Count = nil
	require.True(t, proto.Equal(full[0], decodeBufferedLookup(t, q(), req, &buf)[0]))
	require.Same(t, page, buf.scan)
	req.Count = &readv1.Count{Field: "confidence", Ge: 10}

	b := s.budget
	cache := b.recent.cache
	left := b.snapshot()[cacheStage].owned
	require.Greater(t, left, b.directoryBytes())
	// Readers can be copying rows while a global pressure signal retires
	// the cache. Owned results must survive without a retained page.
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for range 20 {
				f := q()
				out, err := f.Lookup(t.Context(), req, 100, nil)
				if err != nil {
					t.Error(err)
					return
				}
				out.Release()
			}
		})
	}
	b.mu.Lock()
	b.reclaimRecent(b.limit)
	b.mu.Unlock()
	s.signal()
	wg.Wait()
	require.Eventually(t, func() bool {
		return !cache.paused.Load() && b.snapshot()[cacheStage].owned == b.directoryBytes()
	}, 5*time.Second, time.Millisecond)
	require.Zero(t, testutil.ToFloat64(s.metrics.seriesPageBytes))
	require.Equal(t, math.Float64bits(127), full[0].PointAttrs[0].NumberBits[127])
	require.Equal(t, uint64(118), decodeLookup(t, q(), req)[0].Count)
}

func TestSeriesCoordinatesRequireExactPair(t *testing.T) {
	b := seriesBuilder{store: &Store{opts: StoreOptions{QueryCacheBytes: 32 << 20}}, archive: &seriesArchive{through: 1}}
	m := &memberColumns{x: []float64{0, .1, 1, 2}, y: []float64{-1, -.1, 0, 0}}
	for _, v := range []float64{math.Copysign(0, -1), math.Float64frombits(1), math.Pi, math.Inf(1), math.NaN()} {
		m.y[3] = v
		x, y := b.coordinates(m, 4)
		require.Nil(t, x)
		require.Nil(t, y)
	}
	m.y[3] = 1
	x, y := b.coordinates(m, seriesValueWords-1)
	require.Nil(t, x)
	require.Nil(t, y)
	b.archive.through = 1000000
	x, y = b.coordinates(m, 4)
	require.Nil(t, x)
	require.Nil(t, y)
}

func TestSeriesPackedAndRawRowsSurviveKeySort(t *testing.T) {
	s, _ := seriesPageFixture(t, "memory")
	cache := s.budget.recent.cache
	a := &seriesArchive{through: 300, blocks: make([]*[seriesValueWords]uint64, 0, 128)}
	b := seriesBuilder{store: s, cache: cache, archive: a}
	defer func() { s.budget.returnBlocks(a.bytes) }()
	const members = 128
	record := func(i int) Record {
		m := &memberColumns{x: make([]float64, members), y: make([]float64, members), attrs: []memoryAttributeColumn{
			{name: "a", numbers: make([]uint64, members)},
			{name: "b", numbers: make([]uint64, members)},
		}}
		for k := range members {
			m.x[k] = float64(k-17) / 1000
			m.y[k] = float64(2*k) / 100
			m.attrs[0].numbers[k] = math.Float64bits(float64(k+i) / 100)
			m.attrs[1].numbers[k] = math.Float64bits(float64(-k - i))
		}
		if i%2 != 0 {
			m.attrs[1].numbers[64] = math.Float64bits(math.Copysign(0, -1))
		}
		if i%3 == 0 {
			m.x[0] = math.Copysign(0, -1)
		}
		return Record{
			Series: "a", SeriesID: 1, Time: int64((73 * i) % 300), CRS: "OGC:CRS84",
			native: &nativeObservation{scan: true, columns: m},
		}
	}
	for i := range 300 {
		require.True(t, b.add(uint64(i+1), record(i)))
	}
	a.orderKeys()
	require.Greater(t, len(a.blocks), 1)
	series := a.find(1, "a")
	var buf seriesScanBuffer
	littleHost := binary.NativeEndian.Uint16([]byte{1, 0}) == 1
	for i := range 300 {
		r := record(i)
		want := r.native.columns
		p, k := series.seek(r.Time)
		require.NotNil(t, p)
		require.Equal(t, uint64(i+1), p.lsns[k])
		loc := p.offsets[k]
		packed, xy := loc&seriesPacked != 0, loc&seriesHasXY != 0
		require.Equal(t, littleHost && i%2 == 0, packed)
		require.Equal(t, littleHost && i%3 != 0, xy)
		off := loc &^ (seriesPacked | seriesHasXY)
		block := a.blocks[off/seriesValueWords][off%seriesValueWords:]
		read, err := series.readScan(block, packed, xy, nil)
		require.NoError(t, err)
		require.Equal(t, want.attrs, read.attrs)
		projected, err := series.readScan(block, packed, false, nil)
		require.NoError(t, err)
		require.Nil(t, projected.x)
		require.Nil(t, projected.y)
		require.Equal(t, want.attrs, projected.attrs)
		cached, err := series.readScan(block, packed, xy, &buf)
		require.NoError(t, err)
		require.Equal(t, read, cached)
		cached, err = series.readScan(block, packed, false, &buf)
		require.NoError(t, err)
		require.Equal(t, projected, cached)
		if xy {
			require.Equal(t, want.x, read.x)
			require.Equal(t, want.y, read.y)
		}
	}
}

func TestSeriesScanBufferBounds(t *testing.T) {
	small := &numericSeries{members: 128, fields: []string{"a", "b"}}
	big := &numericSeries{members: 400, fields: []string{"a"}}
	for _, maxBytes := range []int{4096, 1 << 20} {
		buf := new(LookupBuffer)
		q := NewQuery(View{}, nil, QueryLimits{MaxBytes: maxBytes})
		it := &ObservationIterator{query: q, lookup: buf}
		require.Nil(t, it.scanBuffer(big, true))
		page := it.scanBuffer(small, true)
		if maxBytes == 4096 {
			require.Nil(t, page)
			require.Nil(t, buf.scan)
		} else {
			require.NotNil(t, page)
			after := q.memoryLeft
			require.Less(t, after, maxBytes)
			require.Same(t, page, it.scanBuffer(big, false))
			require.Equal(t, after, q.memoryLeft)
			require.Nil(t, it.scanBuffer(big, true))
		}
		it.Close()
		require.Equal(t, maxBytes, q.memoryLeft)
	}
}
