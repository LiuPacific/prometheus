// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"errors"

	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/atomic"
)

type spatialReads struct {
	bodies, members atomic.Uint64
}

const (
	spatialUsed = iota
	spatialBuilding
	spatialBehind
	spatialSnapshot
	spatialOutside
	spatialConflict
	spatialPressure
	spatialDamaged
	spatialBroad
)

var spatialReasons = [...]string{"index", "building", "lag", "snapshot", "outside", "schema", "pressure", "read_error", "broad"}

type spatialStats struct {
	selections       [len(spatialReasons)]atomic.Uint64
	pressure, faults atomic.Uint64
	lastFailure      atomic.Int32
}

func (s *spatialStats) failure(err error) {
	if errors.Is(err, errSpatialBudget) || errors.Is(err, ErrQueryLimit) {
		s.pressure.Add(1)
		s.lastFailure.Store(spatialPressure)
	} else {
		s.faults.Add(1)
		s.lastFailure.Store(spatialDamaged)
	}
}

func spatialDesc(name, help string, extra ...string) *prometheus.Desc {
	return prometheus.NewDesc("prometheus_geo_spatial_index_"+name, help, append([]string{"metric", "scope"}, extra...), nil)
}

var (
	spatialReady      = spatialDesc("ready", "Whether the requested spatial range covers the current published snapshot.")
	spatialWindow     = spatialDesc("window_seconds", "Configured sliding duration in seconds, zero for other scopes.")
	spatialProgress   = spatialDesc("through_lsn", "Highest contiguous store LSN processed by this spatial index.")
	spatialCovered    = spatialDesc("observations", "Number of observations in the current spatial index, including empty scans.")
	spatialRAM        = spatialDesc("memory_bytes", "GeoStore memory reserved for this index and its build workspace.")
	spatialDisk       = spatialDesc("disk_bytes", "Bytes of checksummed derived data in the spatial scratch file.")
	spatialSelections = spatialDesc("selections_total", "Series selections using the spatial index or falling back by reason.", "result")
	spatialFailures   = spatialDesc("failures_total", "Rebuilds requested due to pressure or an index read or build failure.", "reason")
	spatialReadCount  = prometheus.NewDesc("prometheus_geo_spatial_query_reads_total", "Bodies read or point members examined for dynamic spatial predicates, including unindexed reads.", []string{"geometry", "kind"}, nil)
)

// A scrape borrows the current configuration. Removed metrics do not
// leave a resident label set or a misleading ready gauge behind.
type spatialCollector struct{ store *Store }

func (spatialCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, desc := range []*prometheus.Desc{spatialReady, spatialWindow, spatialProgress, spatialCovered, spatialRAM, spatialDisk, spatialSelections, spatialFailures, spatialReadCount} {
		ch <- desc
	}
}

func (c spatialCollector) Collect(ch chan<- prometheus.Metric) {
	s := c.store
	for kind, geometry := range geometryConfigs {
		if kind == 0 {
			continue
		}
		r := &s.metrics.spatialReads[kind]
		ch <- prometheus.MustNewConstMetric(spatialReadCount, prometheus.CounterValue, float64(r.bodies.Load()), geometry, "body")
		if kind <= int(scanBody) {
			ch <- prometheus.MustNewConstMetric(spatialReadCount, prometheus.CounterValue, float64(r.members.Load()), geometry, "member")
		}
	}
	indexes := s.spatial.Load()
	if indexes == nil {
		return
	}
	view := s.Snapshot()
	for name, x := range *indexes {
		x.mu.RLock()
		var ready float64
		if x.ready(view) {
			ready = 1
		}
		through, rows, disk := x.through, x.rows, x.diskBytes
		x.mu.RUnlock()
		gauge := func(d *prometheus.Desc, v float64) {
			ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, v, name, x.scope)
		}
		gauge(spatialReady, ready)
		gauge(spatialProgress, float64(through))
		gauge(spatialWindow, float64(x.window)/1000)
		gauge(spatialCovered, float64(rows))
		gauge(spatialRAM, float64(x.held.Load()))
		gauge(spatialDisk, float64(disk))
		for reason, label := range spatialReasons {
			ch <- prometheus.MustNewConstMetric(spatialSelections, prometheus.CounterValue, float64(x.stats.selections[reason].Load()), name, x.scope, label)
		}
		ch <- prometheus.MustNewConstMetric(spatialFailures, prometheus.CounterValue, float64(x.stats.pressure.Load()), name, x.scope, "pressure")
		ch <- prometheus.MustNewConstMetric(spatialFailures, prometheus.CounterValue, float64(x.stats.faults.Load()), name, x.scope, "read_error")
	}
}

func (x *spatialIndex) ready(v View) bool {
	return x.built && !x.moving && !x.invalid.Load() && x.through >= v.lsn &&
		(x.window == 0 || v.nowMS >= x.now && v.nowMS < x.next)
}
