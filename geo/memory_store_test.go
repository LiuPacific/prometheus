// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"testing"
)

func memoryStoreTestRows(t *testing.T, scan bool, count int) []Record {
	t.Helper()
	seed := storageRecords(t)[0]
	rows := make([]Record, count)
	for i := range rows {
		o := &nativeObservation{point: seed.native.point, attrs: seed.native.attrs}
		o.point.x = float64(i % 179)
		if scan {
			o.scan = true
			o.columns = new(memberColumns)
			if i%5 != 0 {
				// Preserve the duplicate member and its position in a complete scan.
				o.columns = testColumns(o.point, nativePoint{x: -1, y: 4}, o.point)
			}
			o.point = nativePoint{}
		}
		o.finishSizes()
		rows[i] = Record{Series: seed.Series, Time: int64(100 + i), CRS: seed.CRS, native: o}
	}
	return rows
}
