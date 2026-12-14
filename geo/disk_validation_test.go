// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPartValidationPreservesOrderAndStopsReaders(t *testing.T) {
	dir := t.TempDir()
	d, err := openTestDisk(dir, "memory", func(uint64, Record) error { return nil })
	require.NoError(t, err)
	const perPart = 1073
	var n uint64
	for range 5 {
		rows := make([]residentRow, perPart)
		for i := range rows {
			n++
			r := testPoint("station", int64(n), float64(n))
			r.SeriesID = 1
			rows[i] = residentRow{lsn: n, record: r}
		}
		require.NoError(t, d.flushResident(rows, 0))
	}
	require.EqualValues(t, 5, d.catalog.Count)
	o := testOptions("memory")
	b := d.budget
	require.True(t, b.acquireWork(d.workBytes, true))
	base := b.snapshot()[workStage].used()
	num := d.validationWorkers(o)
	require.Equal(t, min(2, runtime.GOMAXPROCS(0)), num)
	b.releaseWork((num - 1) * d.workBytes)
	// Keep enough for a full dictionary even if the background stage
	// has spare capacity. A shortage falls back to ordered single reads.
	used := b.free() - b.snapshot()[metadataStage].left() - d.workBytes + 1
	b.limit -= used
	require.Equal(t, 1, d.validationWorkers(o))
	b.limit += used
	for _, workers := range []int{1, 2} {
		o.BackgroundConcurrency = workers
		for _, failAt := range []uint64{1, 512, 513, perPart, perPart + 1, n - 1, 0} {
			sentinel := errors.New("visitor stopped")
			var seen uint64
			err := d.checkParts(o, func(seq uint64, r Record, id uint64) error {
				seen++
				if seq != seen || r.Series != "station" || r.SeriesID != 1 || r.Time != int64(seq) || id == 0 {
					return errors.New("validation did not preserve row identity or catalog order")
				}
				if seq == failAt {
					return sentinel
				}
				return nil
			})
			if failAt == 0 {
				require.NoError(t, err)
				require.Equal(t, n, seen)
			} else {
				require.ErrorIs(t, err, sentinel)
				require.Equal(t, failAt, seen)
			}
			require.Equal(t, base, b.snapshot()[workStage].used())
		}
	}
	// Force an odd, tiny directory on a multi-page input. The next
	// send must not recycle a page still owned by the coordinator.
	for p, e := range d.catalog.parts(byLSN, nil) {
		require.NoError(t, e)
		for _, stopAt := range []int{1, 7, 26, 0} {
			j := partValidation{buffer: make([]validatedRow, 15), ready: make(chan []validatedRow), stop: make(chan struct{})}
			go j.validate(d.partDir(p), p)
			var count int
			stop := errors.New("stop after page")
			err := j.finish(func(lsn uint64, r Record, _ uint64) error {
				count++
				if int(lsn) != count || r.Series != "station" || r.Time != int64(count) {
					return errors.New("recycled a live validation row")
				}
				if count == stopAt {
					return stop
				}
				return nil
			})
			if stopAt != 0 {
				require.ErrorIs(t, err, stop)
			} else {
				require.NoError(t, err)
				require.Equal(t, perPart, count)
			}
			require.Nil(t, j.part)
		}
		break
	}
	b.releaseWork(d.workBytes)
	var name string
	for p, e := range d.catalog.parts(byLSN, nil) {
		require.NoError(t, e)
		if p.Min == perPart+1 {
			name = filepath.Join(d.partDir(p), packedName)
		}
	}
	require.NotEmpty(t, name)
	require.NoError(t, d.close())
	raw, err := os.ReadFile(name)
	require.NoError(t, err)
	raw[len(raw)-1] ^= 1
	require.NoError(t, os.WriteFile(name, raw, 0o600))
	before := treeSignature(t, dir)
	_, err = Open(dir, testOptions("memory"))
	require.ErrorIs(t, err, errPackedIndex)
	require.Equal(t, before, treeSignature(t, dir))
	raw[len(raw)-1] ^= 1
	require.NoError(t, os.WriteFile(name, raw, 0o600))
	s, err := Open(dir, testOptions("memory"))
	require.NoError(t, err)
	require.Equal(t, n, s.Snapshot().lsn)
	require.NoError(t, s.Close())
}
