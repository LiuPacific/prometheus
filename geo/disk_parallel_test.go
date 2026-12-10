// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func parallelDiskRows() []residentRow {
	rows := make([]residentRow, 4)
	for i := range rows {
		n := uint64(i + 1)
		o := &nativeObservation{point: nativePoint{x: float64(n), y: -float64(n)}}
		if i%2 == 0 {
			o.scan = true
			o.members = []nativePoint{o.point, o.point}
		}
		o.finishSizes()
		rows[i] = residentRow{n, Record{SeriesID: n, Series: fmt.Sprintf("series-%d", n), Time: int64(n), native: o}}
	}
	return rows
}

func waitDiskWork(t *testing.T, done <-chan error) {
	t.Helper()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("independent disk work was blocked by another builder")
	}
}

func checkParallelRows(t *testing.T, d *chunkDisk, rows []residentRow) {
	t.Helper()
	for _, row := range rows {
		q := NewQuery(View{}, nil, DefaultQueryLimits())
		got, _, err := d.readQueryRecord(t.Context(), row.lsn, q)
		require.NoError(t, err)
		require.True(t, recordsEqual(row.record, got), "LSN %d changed", row.lsn)
	}
}

func TestNativeParallelFlushPublishesLatestCatalog(t *testing.T) {
	for _, mode := range []string{"memory", "wal"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			d, err := openStoreDisk(dir, 1<<20, mode, func(uint64, Record) error { return nil })
			require.NoError(t, err)
			d.metrics = newStoreMetrics()
			rows := parallelDiskRows()
			if mode == "wal" {
				records := make([]Record, len(rows))
				for i := range rows {
					records[i] = rows[i].record
				}
				require.NoError(t, d.appendGroup(1, records))
				require.NoError(t, d.rotate(4))
			}
			entered, release := make(chan struct{}), make(chan struct{})
			resume := sync.OnceFunc(func() { close(release) })
			defer resume()
			var finished atomic.Int32
			d.afterSealStep = func(step string) {
				if step == "block-renamed" && finished.Add(1) == 1 {
					close(entered)
					<-release
				}
			}
			first, second := make(chan error, 1), make(chan error, 1)
			go func() { first <- d.flushResident(rows[:2], 1) }()
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("first builder never reached publication")
			}
			go func() { second <- d.flushResident(rows[2:], 1) }()
			waitDiskWork(t, second)
			checkParallelRows(t, d, rows[2:])
			if mode == "wal" {
				require.Zero(t, d.sealedLSN(), "a later publication cannot retire the missing WAL prefix")
			}
			resume()
			waitDiskWork(t, first)
			checkParallelRows(t, d, rows)
			if mode == "wal" {
				require.EqualValues(t, 4, d.sealedLSN())
				require.Len(t, d.segments, 1)
			}
			families, err := d.metrics.registry.Gather()
			require.NoError(t, err)
			stages := map[string]bool{}
			for _, family := range families {
				if family.GetName() != "prometheus_geo_storage_stage_duration_seconds" {
					continue
				}
				for _, metric := range family.Metric {
					for _, label := range metric.Label {
						if label.GetName() == "stage" && metric.Histogram.GetSampleCount() > 0 {
							stages[label.GetValue()] = true
						}
					}
				}
			}
			for _, stage := range []string{"sort", "encode", "validate", "fsync", "wait", "catalog", "install"} {
				require.True(t, stages[stage], "missing stage %s", stage)
			}
			require.NoError(t, d.close())
			recovered := 0
			d, err = openStoreDisk(dir, 1<<20, mode, func(uint64, Record) error { recovered++; return nil })
			require.NoError(t, err)
			require.Equal(t, len(rows), recovered)
			checkParallelRows(t, d, rows)
			require.NoError(t, d.close())
		})
	}
}

func TestNativeCompactionKeepsPinnedInputsAndConcurrentFlush(t *testing.T) {
	for _, replace := range []bool{false, true} {
		t.Run(fmt.Sprintf("replace-input-%t", replace), func(t *testing.T) {
			d, err := openStoreDisk(t.TempDir(), 1<<20, "memory", func(uint64, Record) error { return nil })
			require.NoError(t, err)
			rows := parallelDiskRows()
			require.NoError(t, d.flushResident(rows[:2], 1))
			var original chunkPart
			for p, e := range d.catalog.parts(byName, nil) {
				require.NoError(t, e)
				original = p
			}
			entered, release := make(chan struct{}), make(chan struct{})
			resume := sync.OnceFunc(func() { close(release) })
			defer resume()
			var finished atomic.Int32
			d.afterSealStep = func(step string) {
				if step == "block-renamed" && finished.Add(1) == 1 {
					close(entered)
					<-release
				}
			}
			compacted, flushed := make(chan error, 1), make(chan error, 1)
			go func() {
				did, err := d.compactWindow(1)
				if err == nil && did == replace {
					err = fmt.Errorf("unexpected compaction publication: %t", did)
				}
				compacted <- err
			}()
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("compaction never reached publication")
			}
			go func() {
				if replace {
					p, err := d.writeResidentPart(rows[:2], 0, 1)
					if err == nil {
						d.sealMu.Lock()
						err = d.publish([]chunkPart{p}, map[string]bool{original.Name: true}, nil)
						d.sealMu.Unlock()
					}
					if err != nil {
						flushed <- err
						return
					}
				}
				flushed <- d.flushResident(rows[2:], 1)
			}()
			waitDiskWork(t, flushed)
			require.DirExists(t, d.partDir(original), "builder pin must retain removed source paths")
			checkParallelRows(t, d, rows)
			resume()
			waitDiskWork(t, compacted)
			require.NoDirExists(t, d.partDir(original))
			checkParallelRows(t, d, rows)
			// A stale builder must remove its never-published output as well.
			files, err := os.ReadDir(filepath.Dir(d.partDir(original)))
			require.NoError(t, err)
			m, unpin := d.pin()
			require.Len(t, files, int(m.Count))
			unpin()
			require.NoError(t, d.close())
		})
	}
}

func TestNativeBuilderRechecksPublicationFailure(t *testing.T) {
	dir := t.TempDir()
	d, err := openStoreDisk(dir, 1<<20, "memory", func(uint64, Record) error { return nil })
	require.NoError(t, err)
	entered, release := make(chan struct{}), make(chan struct{})
	resume := sync.OnceFunc(func() { close(release) })
	defer resume()
	d.afterSealStep = func(step string) {
		if step == "block-renamed" {
			close(entered)
			<-release
		}
	}
	rows := parallelDiskRows()
	done := make(chan error, 1)
	go func() { done <- d.flushResident(rows[:2], 1) }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("builder never reached publication")
	}
	failed := errors.New("injected uncertain manifest outcome")
	d.sealMu.Lock()
	d.publishError = failed
	d.sealMu.Unlock()
	require.ErrorIs(t, d.flushResident(rows[2:], 1), failed)
	resume()
	select {
	case err := <-done:
		require.ErrorIs(t, err, failed)
	case <-time.After(5 * time.Second):
		t.Fatal("builder did not observe publication failure")
	}
	require.Zero(t, d.catalog.Count)
	require.NoError(t, d.close())
	recovered := 0
	d, err = openStoreDisk(dir, 1<<20, "memory", func(uint64, Record) error { recovered++; return nil })
	require.NoError(t, err)
	require.Zero(t, recovered, "a complete but unpublished part is not durable data")
	files, err := os.ReadDir(filepath.Join(dir, "blocks"))
	require.NoError(t, err)
	require.Empty(t, files)
	require.NoError(t, d.close())
}
