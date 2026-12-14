// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

func TestFlushMemoryPartsUsesBothIndexesAcrossWindows(t *testing.T) {
	for _, mode := range []string{"memory", "wal"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			d, err := openTestDisk(dir, mode, func(uint64, Record) error { return nil })
			require.NoError(t, err)
			d.metrics = newStoreMetrics()
			rows := make([]residentRow, 24)
			for i := range rows {
				n := uint64(i + 1)
				point := nativePoint{x: float64(i), y: -float64(i), attrs: []nativeAttr{{name: "value", bits: n}}}
				o := &nativeObservation{point: point, attrs: []nativeAttr{{name: "source", isText: true, text: strconv.Itoa(i)}}}
				switch i % 4 {
				case 0:
					o.scan, o.columns = true, new(memberColumns) // Preserve a complete empty scan as one observation.
				case 1:
					o.scan, o.columns = true, testColumns(point, point)
				}
				o.finishSizes()
				rows[i] = residentRow{n, Record{
					SeriesID: n, Series: fmt.Sprintf("series-%02d", 23-i),
					Time: int64(i%3-1)*geoWindowWidth + int64(i+1), CRS: "EPSG:4326", native: o,
				}}
			}
			if mode == "wal" {
				records := make([]Record, len(rows))
				for i := range rows {
					records[i] = rows[i].record
				}
				require.NoError(t, appendTestWAL(d, 1, records))
				require.NoError(t, sealTestWAL(d))
			}
			var odd, even []residentRow
			for i, row := range rows {
				if i%2 == 0 {
					odd = append(odd, row)
				} else {
					even = append(even, row)
				}
			}
			first := buildMemoryPart(odd, time.Now())
			second := buildMemoryPart(even, time.Now())
			merged := mergeMemoryParts([]*memoryPart{second, first})
			require.Len(t, merged.windows, 3)
			ordered, err := memoryWindowLSNs(merged)
			require.NoError(t, err)
			for _, window := range merged.windows {
				var previous uint64
				for _, i := range ordered[window.start:window.end] {
					require.Equal(t, window.window, geoWindow(merged.metadata(i).Time))
					require.Greater(t, merged.lsn(i), previous)
					previous = merged.lsn(i)
				}
			}
			require.NoError(t, flushTestParts(d, []*memoryPart{nil, second, first}, 1))
			require.EqualValues(t, 3, d.catalog.Count)
			require.EqualValues(t, 1, testutil.ToFloat64(d.metrics.partPublications.WithLabelValues("flush")))
			require.EqualValues(t, 3, testutil.ToFloat64(d.metrics.partOutputs.WithLabelValues("flush")), "all inputs in one window must share an output part")
			checkParallelRows(t, d, rows)
			// The memory indexes remain queryable and unchanged after publication.
			for _, row := range rows {
				i, ok := merged.findLSN(row.lsn)
				require.True(t, ok)
				require.True(t, recordsEqual(row.record, merged.record(i)))
			}
			families, err := d.metrics.registry.Gather()
			require.NoError(t, err)
			for _, family := range families {
				if family.GetName() != "prometheus_geo_storage_stage_duration_seconds" {
					continue
				}
				for _, metric := range family.Metric {
					for _, label := range metric.Label {
						require.False(t, label.GetName() == "stage" && label.GetValue() == "sort", "persisting ordered memory parts must not sort again")
					}
				}
			}
			require.NoError(t, d.close())
			recovered := make(map[uint64]Record)
			d, err = openTestDisk(dir, mode, func(n uint64, r Record) error {
				recovered[n] = r
				return nil
			})
			require.NoError(t, err)
			require.Len(t, recovered, len(rows))
			for _, row := range rows {
				require.True(t, row.record.Series == recovered[row.lsn].Series && row.record.Time == recovered[row.lsn].Time)
			}
			checkParallelRows(t, d, rows)
			require.NoError(t, d.close())
		})
	}
}
