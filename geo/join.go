// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strconv"
	"time"

	"github.com/prometheus/prometheus/geo/plan"
	"github.com/prometheus/prometheus/model/labels"
)

// JoinMatch identifies the numeric input and evaluation time for a map row.
type JoinMatch struct {
	Key          labels.Labels `json:"key"`
	MetricLabels labels.Labels `json:"metric_labels"`
	Value        MetricValue   `json:"value"`
	EvaluationMS int64         `json:"evaluation_ms"`
}

// MetricValue is a numeric PromQL sample. JSON represents nonfinite values
// with the standard Prometheus float spellings.
type MetricValue float64

// MarshalJSON preserves the numeric value while producing valid JSON.
func (v MetricValue) MarshalJSON() ([]byte, error) {
	n := float64(v)
	if math.IsInf(n, 0) || math.IsNaN(n) {
		return json.Marshal(strconv.FormatFloat(n, 'g', -1, 64))
	}
	return json.Marshal(n)
}

// JoinRow preserves both the source geometry and the matching native sample.
type JoinRow struct {
	Observation
	JoinMatch
}

// JoinResult contains the one-to-one inner join plus unknown geometry keys.
type JoinResult struct {
	Rows         []JoinRow    `json:"rows"`
	Diagnostics  []Diagnostic `json:"diagnostics"`
	EvaluationMS int64        `json:"evaluation_ms"`
}

// MetricReader runs one instant query and yields its float samples before
// releasing that query. Yield copies labels that outlive the result.
type MetricReader func(yield func(labels.Labels, float64) error) error

type joinCandidate struct {
	match          JoinMatch
	series         string
	geometryLabels labels.Labels
}

// Join resolves all candidate keys in one pass over a snapshot. Input order
// is retained, and native query resources are released before geometry reads.
func (q *Query) Join(ctx context.Context, p *plan.Expr, keys []string, t, ref int64, read MetricReader) (_ JoinResult, retErr error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if m := q.view.s.metrics; m != nil {
		before, start := q.left, time.Now()
		defer func() { m.observeQuery("join", start, before, q.left, retErr) }()
	}
	if err := ctx.Err(); err != nil {
		return JoinResult{}, err
	}
	if p == nil || p.History || len(keys) == 0 {
		return JoinResult{}, fmt.Errorf("%w: join requires instant geometry and business labels", ErrQuery)
	}
	// Label encoding for BytesWithLabels requires sorted names.
	names := slices.Clone(keys)
	slices.Sort(names)
	if len(slices.Compact(names)) != len(names) {
		return JoinResult{}, fmt.Errorf("%w: duplicate join label", ErrQuery)
	}
	items := make(map[string]*joinCandidate)
	var ordered []*joinCandidate
	if m := q.view.s.metrics; m != nil {
		m.nativeAttempts.Inc()
	}
	err := read(func(ls labels.Labels, value float64) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		for _, k := range names {
			if !ls.Has(k) {
				return fmt.Errorf("%w: metric series %s is missing join label %q", ErrQuery, ls, k)
			}
		}
		if err := spend(&q.left.MaxBytes, ls.ByteSize()+16, "metric candidate bytes"); err != nil {
			return err
		}
		metric := ls.Copy()
		key := metric.MatchLabels(true, names...)
		signature := string(metric.BytesWithLabels(nil, names...))
		if _, exists := items[signature]; exists {
			return fmt.Errorf("%w: duplicate metric join key %s", ErrQuery, key)
		}
		if err := spend(&q.left.MaxSeries, 1, "metric candidate series"); err != nil {
			return err
		}
		c := &joinCandidate{match: JoinMatch{Key: key, MetricLabels: metric, Value: MetricValue(value), EvaluationMS: t}}
		items[signature] = c
		ordered = append(ordered, c)
		return nil
	})
	if err != nil {
		return JoinResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return JoinResult{}, err
	}
	result := JoinResult{Rows: []JoinRow{}, Diagnostics: []Diagnostic{}, EvaluationMS: t}
	if len(items) == 0 {
		return result, nil
	}
	s := q.view.s
	s.filesMu.RLock()
	defer s.filesMu.RUnlock()
	if s.closed {
		return JoinResult{}, errClosed
	}

	err = q.visitVisibleSeries(ctx, func(series string) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		var ls labels.Labels
		if err := json.Unmarshal([]byte(series), &ls); err != nil {
			return fmt.Errorf("decode stored series labels: %w", err)
		}
		if !matchesSeries(ls, p.Matchers) {
			return nil
		}
		// Incomplete geometry keys cannot match a full candidate tuple.
		for _, k := range names {
			if !ls.Has(k) {
				return nil
			}
		}
		c := items[string(ls.BytesWithLabels(nil, names...))]
		if c == nil || c.series == series {
			return nil
		}
		if c.series != "" {
			return fmt.Errorf("%w: duplicate geometry join key %s", ErrQuery, c.match.Key)
		}
		if err := spend(&q.left.MaxSeries, 1, "geometry candidate series"); err != nil {
			return err
		}
		if err := spend(&q.left.MaxBytes, uint64(len(series)), "geometry candidate bytes"); err != nil {
			return err
		}
		if err := q.checkFields(ls.Get(labels.MetricName), p.Filters); err != nil {
			return err
		}
		c.series, c.geometryLabels = series, ls
		return nil
	})
	if err != nil {
		return JoinResult{}, err
	}
	for _, c := range ordered {
		if err := ctx.Err(); err != nil {
			return JoinResult{}, err
		}
		var geometry GeometryResult
		if c.series == "" {
			if err := q.diagnose(&geometry, false, false, c.match.Key, "missing", nil); err != nil {
				return JoinResult{}, err
			}
		} else {
			if _, _, err := q.evaluateSeries(ctx, p, ref, false, false, c.series, c.geometryLabels, &geometry); err != nil {
				return JoinResult{}, err
			}
		}
		if len(geometry.Diagnostics) > 0 {
			d := geometry.Diagnostics[0]
			d.Labels = c.match.Key
			result.Diagnostics = append(result.Diagnostics, d)
			continue
		}
		if err := q.chargeJSON(c.match); err != nil {
			return JoinResult{}, err
		}
		result.Rows = append(result.Rows, JoinRow{Observation: geometry.Observations[0], JoinMatch: c.match})
	}
	if err := ctx.Err(); err != nil {
		return JoinResult{}, err
	}
	return result, nil
}
