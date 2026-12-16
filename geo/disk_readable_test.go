// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestReadableHandoffAcrossPublicationAndCompaction(t *testing.T) {
	for _, mode := range []string{"memory", "wal"} {
		t.Run(mode, func(t *testing.T) {
			d, err := openTestDisk(t.TempDir(), mode, func(uint64, Record) error { return nil })
			require.NoError(t, err)
			defer func() { require.NoError(t, d.close()) }()
			rows := columnPartRows()
			rows[0].record.Time -= geoWindowWidth
			rows[2].record.Time += geoWindowWidth
			if mode == "wal" {
				var records []Record
				for _, r := range rows {
					records = append(records, r.record)
				}
				require.NoError(t, appendTestWAL(d, 1, records))
				require.NoError(t, sealTestWAL(d))
			}
			// The second builder finishes first. Its LSN interval overlaps the
			// first batch, whose windows are in a different order from its LSNs.
			build := func(input []residentRow) ([]chunkPart, func()) {
				t.Helper()
				chunks, err := d.buildFlush([]*memoryPart{buildMemoryPart(input, time.Now())}, 2)
				require.NoError(t, err)
				var parts []chunkPart
				for _, b := range chunks {
					t.Cleanup(b.close)
					parts = append(parts, b.part)
				}
				syncFiles := func() {
					t.Helper()
					for _, b := range chunks {
						require.NoError(t, b.sync(d))
					}
					require.NoError(t, d.syncPartDirectory("flush", filepath.Join(d.dir, "blocks")))
				}
				if mode == "memory" {
					syncFiles()
				}
				require.True(t, d.stageReadable(parts))
				return parts, func() {
					t.Helper()
					if mode == "wal" {
						syncFiles()
					}
					require.NoError(t, d.publishFlushGroup([]*flushBatch{packedTestGroup(chunks)}))
				}
			}
			scans, publishScans := build([]residentRow{rows[1], rows[3], rows[5]})
			_, publishPoints := build([]residentRow{rows[0], rows[2], rows[4]})
			before, release := d.pinReadable()
			require.Zero(t, before.Count)
			require.Len(t, before.staged, 2)
			did, err := d.compactWindow(2)
			require.NoError(t, err)
			require.False(t, did)
			require.Zero(t, d.sealedLSN())

			gate := &coldBodyGate{logBackend: d, entered: make(chan struct{}), resume: make(chan struct{})}
			resume := sync.OnceFunc(func() { close(gate.resume) })
			defer resume()
			s := &Store{log: gate, storage: d, last: 6, budget: d.budget}
			old := View{s: s, lsn: 3}
			same := rows[1].record
			changed := same
			other := *same.native
			points := other.points()
			points[1] = points[2]
			other.columns = testColumns(points...)
			changed.native = &other
			check := func() {
				t.Helper()
				checkParallelRows(t, d, rows)
				got, err := old.Range(t.Context(), "point", math.MinInt64, math.MaxInt64)
				require.NoError(t, err)
				require.Len(t, got, 2)
				require.True(t, recordsEqual(got[0], rows[0].record))
				require.True(t, recordsEqual(got[1], rows[2].record))
				q := NewQuery(old, nil, DefaultQueryLimits())
				key, err := q.latest(t.Context(), "point", 3)
				require.NoError(t, err)
				require.EqualValues(t, 1, key.lsn)
				after, err := d.latestBetween(t.Context(), "point", 1, 3, 6, func() error { return nil }, nil)
				require.NoError(t, err)
				require.EqualValues(t, 5, after.lsn)
				keys, err := d.sealedRange(t.Context(), "scan", 1, 3, 6)
				require.NoError(t, err)
				require.ElementsMatch(t, []uint64{2, 4, 6}, keys)
				equal, err := d.equalColdRecord(2, same, new(historyScratch))
				require.NoError(t, err)
				require.True(t, equal)
				equal, err = d.equalColdRecord(2, changed, new(historyScratch))
				require.NoError(t, err)
				require.False(t, equal)
				q = NewQuery(old, nil, DefaultQueryLimits())
				q.projection = &columnProjection{fields: map[string]bool{"temperature": true}, schema: MetricSchema{
					Geometry:              "multipoint",
					PointAttributes:       map[string]string{"temperature": "float64"},
					ObservationAttributes: map[string]string{"source": "string"},
				}}
				projected, count, err := d.readQueryRecord(t.Context(), 2, q, nil)
				require.NoError(t, err)
				require.Equal(t, 3, count)
				require.Len(t, projected.native.columns.attrs, 1)
				temp := projected.native.columns.attrs[0]
				_, present := temp.at(1)
				require.False(t, present)
				zero, present := temp.at(2)
				require.True(t, present)
				require.Zero(t, zero.bits)
			}
			check()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			err = d.walkIndexes(ctx, 6, func(*keyIndex) error {
				cancel()
				return nil
			})
			require.ErrorIs(t, err, context.Canceled)

			// Let a real history worker find the key in the staged index. Delay the
			// cold comparison until both publication and compaction have completed.
			for _, r := range []Record{same, changed} {
				s.history.wait(observationID{r.SeriesID, r.Time}, &item{record: r, batch: &writeBatch{}}, s.last, 0)
			}
			s.startHistory()
			select {
			case <-gate.entered:
			case <-time.After(5 * time.Second):
				t.Fatal("history worker did not find staged scan")
			}
			publishPoints()
			require.Zero(t, d.sealedLSN())
			did, err = d.compactWindow(2)
			require.NoError(t, err)
			require.True(t, did)
			require.Len(t, d.staged, 1)
			check()
			publishScans()
			require.Empty(t, d.staged)
			require.Equal(t, 2, d.retiredReadable)
			if mode == "wal" {
				require.EqualValues(t, 6, d.sealedLSN())
			}
			for range 8 {
				did, err = d.compactWindow(2)
				require.NoError(t, err)
				if !did {
					break
				}
			}
			// An old reader may open a staged path even after a compactor
			// removed that part from the latest durable catalog.
			var seen int
			for p, err := range before.parts(byLSN, nil) {
				require.NoError(t, err)
				v, err := mapChunk(d.partDir(p), p)
				require.NoError(t, err)
				v.close()
				seen++
			}
			require.Equal(t, 4, seen)
			release()
			require.Zero(t, d.retiredReadable)
			require.NoDirExists(t, d.partDir(scans[0]))
			resume()
			select {
			case res := <-s.history.results:
				require.NoError(t, res.err)
				require.EqualValues(t, 2, res.lsn)
				require.Len(t, res.items, 2)
				require.Equal(t, []bool{true, false}, res.equal)
				for _, i := range res.items {
					require.False(t, i.compared, "the worker cannot publish decisions directly")
				}
				s.receiveHistory(res)
				require.Equal(t, 2, s.history.ready.count)
				for j, i := range takeInputRows(&s.history.ready, 2) {
					require.Same(t, res.items[j], i)
					require.True(t, i.compared)
					require.Equal(t, j == 0, i.equal)
					s.history.release(i)
				}
				require.Empty(t, s.history.keys)
			case <-time.After(5 * time.Second):
				t.Fatal("cold comparison blocked after publication")
			}
			check()
			require.Empty(t, d.pins)
		})
	}
}

func TestReadableHandoffSurvivesFailedPublication(t *testing.T) {
	for _, mode := range []string{"memory", "wal"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			d, err := openTestDisk(dir, mode, func(uint64, Record) error { return nil })
			require.NoError(t, err)
			rows := parallelDiskRows()
			if mode == "wal" {
				var records []Record
				for _, r := range rows {
					records = append(records, r.record)
				}
				require.NoError(t, appendTestWAL(d, 1, records))
				require.NoError(t, sealTestWAL(d))
			}
			parts, err := testBuiltParts(d, rows, 1)
			require.NoError(t, err)
			require.True(t, d.stageReadable(parts))
			// Fail creation of the replacement catalog after handoff.
			catalog := filepath.Join(dir, "catalog")
			require.NoError(t, os.Rename(catalog, catalog+".paused"))
			err = d.publishBuiltParts(parts, func(visit func(uint64) error) error {
				for _, r := range rows {
					if err := visit(r.lsn); err != nil {
						return err
					}
				}
				return nil
			})
			require.ErrorIs(t, err, os.ErrNotExist)
			require.NoError(t, os.Rename(catalog+".paused", catalog))
			require.Zero(t, d.sealedLSN())
			require.Len(t, d.staged, 1)
			checkParallelRows(t, d, rows)
			require.NoError(t, d.close())

			// A staged path can serve readers in process, but recovery only
			// trusts the durable root and the previous mode's WAL.
			var recovered int
			d, err = openTestDisk(dir, mode, func(uint64, Record) error { recovered++; return nil })
			require.NoError(t, err)
			defer func() { require.NoError(t, d.close()) }()
			require.NoDirExists(t, d.partDir(parts[0]))
			if mode == "wal" {
				require.Equal(t, len(rows), recovered)
				checkParallelRows(t, d, rows)
			} else {
				require.Zero(t, recovered)
			}
		})
	}
}
