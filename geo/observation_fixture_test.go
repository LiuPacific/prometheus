// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/prometheus/prometheus/geo/geotest"
)

func observationRecord(series string, schema MetricSchema, obs *geotest.Observation) (Record, error) {
	b := geotest.Batch(map[string]string{"__name__": "fixture"}, obs)
	opts := DefaultReceiverOptions()
	opts.Metrics = map[string]MetricSchema{"fixture": schema}
	var r Receiver
	if err := r.ApplyOptions(opts); err != nil {
		return Record{}, err
	}
	rows := make([]Record, 1)
	if err := decodeV2Batch(b, rows, r.opts, nil, nil, packedScan{}, nil); err != nil {
		return Record{}, err
	}
	rows[0].Series = series
	return rows[0], nil
}

func testPoint(series string, t int64, x float64) Record {
	o := &nativeObservation{point: nativePoint{x: x, y: -1}}
	o.finishSizes()
	return Record{Series: series, Time: t, native: o}
}

func testColumns(points ...nativePoint) *memberColumns {
	var m memberColumns
	for _, p := range points {
		if err := m.add(p, nil); err != nil {
			panic(err)
		}
	}
	m.finish()
	return &m
}

func testOptions(mode string) StoreOptions {
	opts := DefaultStoreOptions()
	opts.Durability = mode
	opts.MemoryBytes = 128 << 20
	o, err := opts.resolve(detectLimits())
	if err != nil {
		panic(err)
	}
	return o
}

func testReceiver(f receiverWriteFunc) Receiver {
	o := testOptions("wal")
	return Receiver{store: f, limits: o, budget: newLedger(o)}
}

func (f receiverWriteFunc) writePrepared(ctx context.Context, rows []Record, _ *decodeLease) error {
	return f(ctx, rows)
}

func openTestDisk(dir, mode string, visit func(uint64, Record) error) (*chunkDisk, error) {
	o := testOptions(mode)
	return openGeoDisk(dir, o, newLedger(o), visit)
}

// Produce a real one-lane, synchronized segment for overlap and crash tests.
func appendTestWAL(d *chunkDisk, first uint64, rows []Record) (err error) {
	o := testOptions("wal")
	seg, files, err := d.activateSegment(first, o)
	if err != nil {
		return err
	}
	f := files[0]
	defer func() { err = errors.Join(err, f.Close()) }()
	b := newWALBuffer(o.WALBufferBytes, 0, 0, nil)
	var plan walPlan
	if err = plan.add(first, rows); err != nil {
		return err
	}
	if err = b.encode(f, plan, first, 0, d.storeID, seg.number, 1, rows); err != nil {
		return err
	}
	if err = b.flush(); err != nil {
		return err
	}
	if err = f.Sync(); err != nil {
		return err
	}
	d.recordGroup(seg, first, rows, int64(b.written))
	return nil
}

func flushTestParts(d *chunkDisk, parts []*memoryPart, current int64) error {
	chunks, err := d.buildFlush(parts, current)
	if err != nil {
		return err
	}
	for _, ch := range chunks {
		defer ch.close()
	}
	group := []*flushBatch{packedTestGroup(chunks)}
	if err = d.syncFlushGroup(group); err != nil {
		return err
	}
	return d.publishFlushGroup(group)
}

func checkRecords(t testing.TB, want, got []Record) {
	t.Helper()
	require.Len(t, got, len(want))
	for i, r := range want {
		require.Equal(t, r.Series, got[i].Series)
		require.Equal(t, r.SeriesID, got[i].SeriesID)
		require.Equal(t, r.Time, got[i].Time)
		require.Equal(t, r.CRS, got[i].CRS)
		require.True(t, recordsEqual(r, got[i]), "typed values differ at %d", i)
	}
}

func enqueueTest(s *Store, rows []Record) (*writeBatch, error) {
	if err := s.prepareInput(rows, nil); err != nil {
		return nil, err
	}
	b, err := s.beginRequest(rows, nil)
	if err != nil {
		return nil, err
	}
	for len(rows) > 0 {
		n, e := s.transferFragment(context.Background(), b, rows, nil)
		if e != nil {
			err = e
			break
		}
		rows = rows[n:]
	}
	s.endInput(b, err)
	return b, err
}

func testBuiltParts(d *chunkDisk, rows []residentRow, current int64) ([]chunkPart, error) {
	chunks, err := d.buildFlush([]*memoryPart{buildMemoryPart(rows, time.Now())}, current)
	if err != nil {
		return nil, err
	}
	parts := make([]chunkPart, len(chunks))
	for i, ch := range chunks {
		defer ch.close()
		parts[i] = ch.part
	}
	return parts, d.syncFlushGroup([]*flushBatch{packedTestGroup(chunks)})
}

func testBuiltPart(d *chunkDisk, rows []residentRow, current int64) (chunkPart, error) {
	parts, err := testBuiltParts(d, rows, current)
	if err != nil {
		return chunkPart{}, err
	}
	if len(parts) != 1 {
		return chunkPart{}, errors.New("fixture spans windows")
	}
	return parts[0], nil
}

func checkObservation(t testing.TB, r Record, obs *geotest.Observation) {
	t.Helper()
	o := r.native.expandedPoint()
	require.NotNil(t, o)
	require.Equal(t, *obs.TimestampMs, r.Time)
	check := func(attrs []nativeAttr, want map[string]*geotest.Attribute) {
		t.Helper()
		require.Len(t, attrs, len(want))
		for _, a := range attrs {
			b := want[a.name]
			require.NotNil(t, b)
			if v, ok := b.Value.(*geotest.TextValue); ok {
				require.True(t, a.isText)
				require.Equal(t, v.Text, a.text)
			} else {
				require.False(t, a.isText)
				n := b.GetNumber()
				if n == 0 {
					n = 0
				}
				require.Equal(t, math.Float64bits(n), a.bits)
			}
		}
	}
	check(o.attrs, obs.Attrs)
	points := []*geotest.Point{obs.GetPoint()}
	require.Equal(t, obs.GetMultipoint() != nil, o.scan)
	if o.scan {
		points = obs.GetMultipoint().Points
	}
	require.Equal(t, len(points), o.memberCount())
	for i, p := range points {
		got := o.memberAt(i, nil)
		require.Equal(t, *p.X, got.x)
		require.Equal(t, *p.Y, got.y)
		check(got.attrs, p.Attrs)
	}
}

func sealTestWAL(d *chunkDisk) error {
	_, files, err := d.activateSegment(d.last+1, testOptions("wal"))
	if err != nil {
		return err
	}
	return files[0].Close()
}
