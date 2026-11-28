// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/prometheus/prometheus/geo/plan"
)

type geometryMetrics struct {
	newObservations, duplicates prometheus.Counter
	queueBytes                  prometheus.Gauge
	wait, visibility            prometheus.Observer
}

type storeMetrics struct {
	registry                                           *prometheus.Registry
	point, scan                                        geometryMetrics
	newMembers, duplicateMembers                       prometheus.Counter
	active, frozen, walBytes, recovery                 prometheus.Gauge
	walSync, groupBytes, groupObservations, checkpoint prometheus.Histogram
	rejected                                           *prometheus.CounterVec
	queries                                            *prometheus.HistogramVec
	queryObservations, queryMembers                    *prometheus.CounterVec
	nativeAttempts                                     prometheus.Counter
}

func newStoreMetrics() *storeMetrics {
	reg := prometheus.NewRegistry()
	f := promauto.With(prometheus.WrapRegistererWithPrefix("prometheus_geo_", reg))
	seconds := prometheus.ExponentialBuckets(0.0000625, 2, 19)
	observations := f.NewCounterVec(prometheus.CounterOpts{Name: "write_observations_total", Help: "Durably published observations and confirmed identical observations, including individually committed items in partially acknowledged requests."}, []string{"geometry", "result"})
	members := f.NewCounterVec(prometheus.CounterOpts{Name: "write_scan_members_total", Help: "Members of new or confirmed identical MultiPoint observations. Empty scans contribute zero."}, []string{"result"})
	queue := f.NewGaugeVec(prometheus.GaugeOpts{Name: "write_queue_bytes", Help: "GeoStore admission bytes held by queued and in-flight observations."}, []string{"geometry"})
	wait := f.NewHistogramVec(prometheus.HistogramOpts{Name: "write_queue_wait_seconds", Help: "Time from admission to group selection, per dequeued observation.", Buckets: seconds}, []string{"geometry"})
	visibility := f.NewHistogramVec(prometheus.HistogramOpts{Name: "write_visibility_duration_seconds", Help: "Time from admission to publication or confirmation of an already visible observation.", Buckets: seconds}, []string{"geometry"})
	geometry := func(kind string) geometryMetrics {
		return geometryMetrics{
			newObservations: observations.WithLabelValues(kind, "new"),
			duplicates:      observations.WithLabelValues(kind, "duplicate"),
			queueBytes:      queue.WithLabelValues(kind),
			wait:            wait.WithLabelValues(kind),
			visibility:      visibility.WithLabelValues(kind),
		}
	}
	head := f.NewGaugeVec(prometheus.GaugeOpts{Name: "head_bytes", Help: "GeoStore accounted Head bytes by checkpoint state."}, []string{"state"})
	rejected := f.NewCounterVec(prometheus.CounterOpts{Name: "write_rejected_requests_total", Help: "Geo write requests rejected by the receiver or store, by reason."}, []string{"reason"})
	for _, reason := range []string{"method", "media_type", "bad_data", "decode_busy", "store_busy", "too_large", "conflict", "canceled", "storage"} {
		rejected.WithLabelValues(reason)
	}
	return &storeMetrics{
		registry:          reg,
		point:             geometry("point"),
		scan:              geometry("multipoint"),
		newMembers:        members.WithLabelValues("new"),
		duplicateMembers:  members.WithLabelValues("duplicate"),
		active:            head.WithLabelValues("active"),
		frozen:            head.WithLabelValues("frozen"),
		walBytes:          f.NewGauge(prometheus.GaugeOpts{Name: "wal_uncheckpointed_bytes", Help: "Durable WAL frame bytes not yet covered by a published checkpoint."}),
		recovery:          f.NewGauge(prometheus.GaugeOpts{Name: "recovery_duration_seconds", Help: "Seconds spent opening and recovering GeoStore, including checkpointing the recovered WAL prefix."}),
		walSync:           f.NewHistogram(prometheus.HistogramOpts{Name: "wal_sync_duration_seconds", Help: "Time spent in the WAL file sync operation, once per attempted group sync.", Buckets: seconds}),
		groupBytes:        f.NewHistogram(prometheus.HistogramOpts{Name: "wal_group_bytes", Help: "Actual WAL frame bytes per successfully synced group.", Buckets: prometheus.ExponentialBuckets(64, 2, 19)}),
		groupObservations: f.NewHistogram(prometheus.HistogramOpts{Name: "wal_group_observations", Help: "New observations per successfully synced WAL group.", Buckets: prometheus.ExponentialBuckets(1, 2, 15)}),
		checkpoint:        f.NewHistogram(prometheus.HistogramOpts{Name: "checkpoint_duration_seconds", Help: "Time spent building, validating and publishing a checkpoint and reclaiming its WAL.", Buckets: seconds}),
		rejected:          rejected,
		nativeAttempts:    f.NewCounter(prometheus.CounterOpts{Name: "join_native_queries_total", Help: "Calls from geo_join to its native instant-vector query reader."}),
		queries:           f.NewHistogramVec(prometheus.HistogramOpts{Name: "query_duration_seconds", Help: "Execution time per Geo geometry, join or numeric projection evaluation, including each range-query step.", Buckets: seconds}, []string{"kind", "result"}),
		queryObservations: f.NewCounterVec(prometheus.CounterOpts{Name: "query_observations_total", Help: "Observation candidates charged to Geo query budgets."}, []string{"kind"}),
		queryMembers:      f.NewCounterVec(prometheus.CounterOpts{Name: "query_members_total", Help: "Member visits charged to Geo query budgets. Counts using block summaries avoid member visits."}, []string{"kind"}),
	}
}

// The receiver validated this payload. Locating a MultiPoint skips its wire
// bytes in constant time, so queue admission never walks the member array.
func (m *storeMetrics) inputGeometry(body []byte) (*geometryMetrics, []byte) {
	g := &m.point
	var points []byte
	_ = visitMessages(body, 4, func(scan []byte) error {
		g, points = &m.scan, scan
		return nil
	})
	return g, points
}

// Count length-delimited member messages without materializing coordinates or attributes.
func countInputMembers(points []byte) float64 {
	var n int
	_ = visitMessages(points, 1, func([]byte) error {
		n++
		return nil
	})
	return float64(n)
}

func queryKind(p *plan.Expr, numeric bool) string {
	history := p != nil && p.History
	switch {
	case history && numeric:
		return "count_over_time"
	case history:
		return "raw"
	case numeric:
		return "count"
	default:
		return "latest"
	}
}

func (m *storeMetrics) observeQuery(kind string, start time.Time, before, after QueryLimits, err error) {
	result := "success"
	if err != nil {
		result = "error"
	}
	m.queries.WithLabelValues(kind, result).Observe(time.Since(start).Seconds())
	m.queryObservations.WithLabelValues(kind).Add(float64(before.MaxObservations - after.MaxObservations))
	m.queryMembers.WithLabelValues(kind).Add(float64(before.MaxMembers - after.MaxMembers))
}
