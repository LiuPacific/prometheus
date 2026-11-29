// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package queryservice

import (
	"context"
	"errors"
	"math"
	"slices"
	"strconv"
	"sync"

	"github.com/prometheus/common/model"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/util/annotations"
)

// A hybridQueryable belongs to a single top-level request and evaluation time.
// Only the exact selectors generated for this request are resolved locally.
type hybridQueryable struct {
	native    storage.Queryable
	ts        int64
	mu        sync.RWMutex
	userNames map[string]struct{}
	next      uint64
	slots     map[string][]storage.Series
}

func newHybridQueryable(native storage.Queryable, original parser.Expr, ts int64) *hybridQueryable {
	h := &hybridQueryable{native: native, ts: ts, userNames: make(map[string]struct{}), slots: make(map[string][]storage.Series)}
	walkQueryExpr(original, func(e parser.Expr) {
		vs, ok := e.(*parser.VectorSelector)
		if !ok {
			return
		}
		for _, m := range vs.LabelMatchers {
			if m.Name == labels.MetricName && m.Type == labels.MatchEqual {
				h.userNames[m.Value] = struct{}{}
			}
		}
	})
	return h
}

// Duration expressions contain only duration arithmetic and no selectors.
// ChildrenIter intentionally has no case for them.
func walkQueryExpr(root parser.Expr, visit func(parser.Expr)) {
	if root == nil {
		return
	}
	visit(root)
	if _, duration := root.(*parser.DurationExpr); duration {
		return
	}
	for child := range parser.ChildrenIter(root) {
		if e, ok := child.(parser.Expr); ok {
			walkQueryExpr(e, visit)
		}
	}
}

func (h *hybridQueryable) nextSlot() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	for {
		h.next++
		name := "__geo_slot_" + strconv.FormatUint(h.next, 10)
		if _, reserved := h.userNames[name]; !reserved {
			return name
		}
	}
}

func (h *hybridQueryable) register(ctx context.Context, vec promql.Vector) (string, error) {
	slot := h.nextSlot()
	series := make([]storage.Series, 0, len(vec))
	builder := labels.NewBuilder(labels.EmptyLabels())
	for _, pt := range vec {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		if pt.H != nil || pt.DropName || pt.Metric.Has(labels.MetricName) || pt.Metric.Has(model.MetricTypeLabel) || pt.Metric.Has(model.MetricUnitLabel) {
			return "", errors.New("spatial projection requires float samples with business labels")
		}
		f := pt.F
		if value.IsStaleNaN(f) {
			f = math.NaN()
		}
		builder.Reset(pt.Metric)
		builder.Set(labels.MetricName, slot)
		series = append(series, promql.NewStorageSeries(promql.Series{
			Metric: builder.Labels(), Floats: []promql.FPoint{{T: h.ts, F: f}},
		}))
	}
	// Publish a sorted, immutable view. Each consumer owns its own cursor.
	slices.SortFunc(series, func(a, b storage.Series) int { return labels.Compare(a.Labels(), b.Labels()) })
	for i := 1; i < len(series); i++ {
		if labels.Equal(series[i-1].Labels(), series[i].Labels()) {
			return "", errors.New("duplicate business labels in spatial projection")
		}
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	h.mu.Lock()
	h.slots[slot] = series
	h.mu.Unlock()
	return slot, nil
}

func (h *hybridQueryable) release(slot string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	// Keep the name reserved until the request ends. A late reader must not
	// fall through to an unrelated real series after the samples are freed.
	if _, issued := h.slots[slot]; issued {
		h.slots[slot] = nil
	}
}

func (h *hybridQueryable) Querier(mint, maxt int64) (storage.Querier, error) {
	return &hybridQuerier{store: h, mint: mint, maxt: maxt}, nil
}

type hybridQuerier struct {
	store      *hybridQueryable
	mint, maxt int64
	mu         sync.Mutex
	native     storage.Querier
	closed     bool
}

func (q *hybridQuerier) nativeQuerier(ctx context.Context) (storage.Querier, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if q.closed {
		return nil, errors.New("querier closed")
	}
	if q.native == nil {
		if q.store.native == nil {
			return nil, errors.New("native query storage unavailable")
		}
		r, err := q.store.native.Querier(q.mint, q.maxt)
		if err != nil {
			return nil, err
		}
		q.native = r
	}
	return q.native, nil
}

func (q *hybridQuerier) Select(ctx context.Context, sorted bool, hints *storage.SelectHints, ms ...*labels.Matcher) storage.SeriesSet {
	if err := ctx.Err(); err != nil {
		return storage.ErrSeriesSet(err)
	}
	q.mu.Lock()
	closed := q.closed
	q.mu.Unlock()
	if closed {
		return storage.ErrSeriesSet(errors.New("querier closed"))
	}
	if len(ms) == 1 && ms[0].Type == labels.MatchEqual && ms[0].Name == labels.MetricName {
		q.store.mu.RLock()
		series, virtual := q.store.slots[ms[0].Value]
		q.store.mu.RUnlock()
		if virtual {
			if series == nil {
				return storage.ErrSeriesSet(errors.New("spatial result has been released"))
			}
			t := q.store.ts
			if t < q.mint || t > q.maxt || (hints != nil && (t < hints.Start || t > hints.End)) {
				return storage.EmptySeriesSet()
			}
			return &virtualSet{ctx: ctx, series: series}
		}
	}
	r, err := q.nativeQuerier(ctx)
	if err != nil {
		return storage.ErrSeriesSet(err)
	}
	return r.Select(ctx, sorted, hints, ms...)
}

func (q *hybridQuerier) LabelNames(ctx context.Context, hints *storage.LabelHints, ms ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	r, err := q.nativeQuerier(ctx)
	if err != nil {
		return nil, nil, err
	}
	return r.LabelNames(ctx, hints, ms...)
}

func (q *hybridQuerier) LabelValues(ctx context.Context, name string, hints *storage.LabelHints, ms ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	r, err := q.nativeQuerier(ctx)
	if err != nil {
		return nil, nil, err
	}
	return r.LabelValues(ctx, name, hints, ms...)
}

func (q *hybridQuerier) Close() error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return nil
	}
	q.closed = true
	if q.native != nil {
		return q.native.Close()
	}
	return nil
}

type virtualSet struct {
	ctx    context.Context
	series []storage.Series
	i      int
}

func (s *virtualSet) Next() bool {
	if s.i >= len(s.series) || s.ctx.Err() != nil {
		return false
	}
	s.i++
	return true
}
func (s *virtualSet) At() storage.Series              { return s.series[s.i-1] }
func (s *virtualSet) Err() error                      { return s.ctx.Err() }
func (*virtualSet) Warnings() annotations.Annotations { return nil }
