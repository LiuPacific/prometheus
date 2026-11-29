// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package queryservice

import (
	"context"
	"math"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/promql/promqltest"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
)

func TestHybridNativeSelectIsolation(t *testing.T) {
	data := promqltest.LoadedStorage(t, "load 1s\n  __geo_slot_1{car_id=\"A\"} 40\n  __geo_slot_2{car_id=\"B\"} 77\n")
	t.Cleanup(func() { require.NoError(t, data.Close()) })
	var opened atomic.Int32
	upstream := storage.QueryableFunc(func(mint, maxt int64) (storage.Querier, error) {
		opened.Add(1)
		return data.Querier(mint, maxt)
	})
	p := parser.NewParser(parser.Options{})
	original := `{__name__="__geo_slot_1"} + on(car_id) abs(ignored)`
	tree, err := p.ParseExpr(original)
	require.NoError(t, err)
	spatial := tree.(*parser.BinaryExpr).RHS
	ts := time.Unix(2, 0)
	hybrid := newHybridQueryable(upstream, tree, ts.UnixMilli())
	slot, err := hybrid.register(t.Context(), promql.Vector{{Metric: labels.FromStrings("car_id", "A"), F: 18}})
	require.NoError(t, err)
	require.Equal(t, "__geo_slot_2", slot)
	t.Cleanup(func() { hybrid.release(slot) })
	stage, positions, err := rewriteNative(original, tree, map[parser.Expr]string{spatial: slot})
	require.NoError(t, err)
	for _, delayed := range []bool{false, true} {
		engine := promqltest.NewTestEngineWithOpts(t, promql.EngineOpts{
			Parser: p, Timeout: time.Minute, MaxSamples: 1000, EnableDelayedNameRemoval: delayed,
		})
		q, err := engine.NewInstantQuery(t.Context(), hybrid, nil, stage, ts)
		require.NoError(t, err)
		positions.relocate(q.Statement())
		v, err := q.Exec(t.Context()).Vector()
		require.NoError(t, err)
		require.Len(t, v, 1)
		require.Equal(t, 58., v[0].F)
		require.True(t, labels.Equal(labels.FromStrings("car_id", "A"), v[0].Metric), "result labels %s", v[0].Metric)
		q.Close()
		wide, err := engine.NewInstantQuery(t.Context(), hybrid, nil, `sum({__name__=~"__geo_slot_.+"})`, ts)
		require.NoError(t, err)
		w, err := wide.Exec(t.Context()).Vector()
		require.NoError(t, err)
		require.Len(t, w, 1)
		require.Equal(t, 117., w[0].F)
		wide.Close()

		// The real series named like the slot remains visible via native selectors.
		qr, err := hybrid.Querier(0, ts.UnixMilli())
		require.NoError(t, err)
		values, _, err := qr.LabelValues(t.Context(), "car_id", nil, labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, slot))
		require.NoError(t, err)
		require.Equal(t, []string{"B"}, values)
		require.NoError(t, qr.Close())
		require.NoError(t, qr.Close())

		reads := opened.Load()
		for _, expression := range []string{"count by (__name__) (abs(ignored))", "timestamp(abs(ignored))", "absent(abs(ignored))"} {
			ast, err := p.ParseExpr(expression)
			require.NoError(t, err)
			var bound parser.Expr
			parser.Inspect(ast, func(n parser.Node, _ []parser.Node) error {
				if c, ok := n.(*parser.Call); ok && c.Func.Name == "abs" {
					bound = c
				}
				return nil
			})
			transformed, spans, err := rewriteNative(expression, ast, map[parser.Expr]string{bound: slot})
			require.NoError(t, err)
			nq, err := engine.NewInstantQuery(t.Context(), hybrid, nil, transformed, ts)
			require.NoError(t, err)
			spans.relocate(nq.Statement())
			result, err := nq.Exec(t.Context()).Vector()
			require.NoError(t, err)
			switch expression {
			case "count by (__name__) (abs(ignored))":
				require.Len(t, result, 1)
				require.True(t, result[0].Metric.IsEmpty())
				require.Equal(t, 1., result[0].F)
			case "timestamp(abs(ignored))":
				require.Len(t, result, 1)
				require.Equal(t, 2., result[0].F)
			case "absent(abs(ignored))":
				require.Empty(t, result)
			}
			nq.Close()
		}
		require.Equal(t, reads, opened.Load(), "virtual-only queries must not open native storage")
	}
	// The underlying real series with this name must remain unreachable to a
	// stale synthetic selector, even after its immutable samples were released.
	reads := opened.Load()
	hybrid.release(slot)
	qr, err := hybrid.Querier(0, ts.UnixMilli())
	require.NoError(t, err)
	stale := qr.Select(t.Context(), false, nil, labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, slot))
	require.False(t, stale.Next())
	require.ErrorContains(t, stale.Err(), "released")
	require.NotContains(t, stale.Err().Error(), slot)
	require.NoError(t, qr.Close())
	require.Equal(t, reads, opened.Load())
}

func TestVirtualSlotLifecycle(t *testing.T) {
	ast, err := parser.NewParser(parser.Options{}).ParseExpr("ignored")
	require.NoError(t, err)
	h := newHybridQueryable(nil, ast, 1000)
	vec := promql.Vector{
		{Metric: labels.FromStrings("k", "z"), F: 5},
		{Metric: labels.FromStrings("k", "a"), F: math.Float64frombits(value.StaleNaN)},
	}
	_, err = h.register(t.Context(), append(vec, vec[0]))
	require.ErrorContains(t, err, "duplicate")
	slot, err := h.register(t.Context(), vec)
	require.NoError(t, err)
	defer h.release(slot)
	q, err := h.Querier(0, 3000)
	require.NoError(t, err)
	defer q.Close()
	m := labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, slot)
	excluded := q.Select(t.Context(), true, &storage.SelectHints{Start: 1001, End: 3000}, m)
	require.False(t, excluded.Next())
	require.NoError(t, excluded.Err())
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	failed := q.Select(cancelled, true, nil, m)
	require.ErrorIs(t, failed.Err(), context.Canceled)
	empty, err := h.register(t.Context(), nil)
	require.NoError(t, err)
	defer h.release(empty)
	require.False(t, q.Select(t.Context(), true, nil, labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, empty)).Next())
	t.Run("parallel reads", func(t *testing.T) {
		for i := range 6 {
			t.Run(strconv.Itoa(i), func(t *testing.T) {
				t.Parallel()
				rows := q.Select(t.Context(), true, nil, m)
				require.True(t, rows.Next())
				require.Equal(t, "a", rows.At().Labels().Get("k"))
				require.True(t, m.Matches(rows.At().Labels().Get(m.Name)))
				it := rows.At().Iterator(nil)
				require.Equal(t, chunkenc.ValFloat, it.Seek(1000))
				ts, f := it.At()
				require.Equal(t, int64(1000), ts)
				require.True(t, math.IsNaN(f))
				require.False(t, value.IsStaleNaN(f))
				require.True(t, rows.Next())
				require.Equal(t, "z", rows.At().Labels().Get("k"))
				require.False(t, rows.Next())
				require.NoError(t, rows.Err())
			})
		}
	})
}

func TestVirtualSlotNamesAreRequestLocal(t *testing.T) {
	p := parser.NewParser(parser.Options{})
	original := `abs(left) + on(car_id) abs(right)`
	ast, err := p.ParseExpr(original)
	require.NoError(t, err)
	bin := ast.(*parser.BinaryExpr)
	engine := promqltest.NewTestEngine(t, false, time.Minute, 1000)
	for _, tc := range []struct {
		name    string
		sec     int64
		present bool
		value   float64
	}{
		{"first", 1000, true, 40}, {"concurrent", 1000, true, 300}, {"missing_next_step", 1001, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ts := time.Unix(tc.sec, 0)
			h := newHybridQueryable(nil, ast, ts.UnixMilli())
			var left promql.Vector
			key := labels.FromStrings("car_id", "A")
			if tc.present {
				left = promql.Vector{{Metric: key, F: tc.value}}
			}
			a, err := h.register(t.Context(), left)
			require.NoError(t, err)
			b, err := h.register(t.Context(), promql.Vector{{Metric: key, F: 2}})
			require.NoError(t, err)
			defer h.release(a)
			defer h.release(b)
			require.Equal(t, "__geo_slot_1", a)
			require.Equal(t, "__geo_slot_2", b)
			text, spans, err := rewriteNative(original, ast, map[parser.Expr]string{bin.LHS: a, bin.RHS: b})
			require.NoError(t, err)
			q, err := engine.NewInstantQuery(t.Context(), h, nil, text, ts)
			require.NoError(t, err)
			defer q.Close()
			spans.relocate(q.Statement())
			result, err := q.Exec(t.Context()).Vector()
			require.NoError(t, err)
			if !tc.present {
				require.Empty(t, result)
				return
			}
			require.Len(t, result, 1)
			require.Equal(t, tc.value+2, result[0].F)
			require.Equal(t, ts.UnixMilli(), result[0].T)
			require.True(t, labels.Equal(key, result[0].Metric), "expected %s, got %s", key, result[0].Metric)
		})
	}
}

func TestSlotReservationWithDurationExpressions(t *testing.T) {
	p := parser.NewParser(parser.Options{EnableExperimentalFunctions: true})
	tree, err := p.ParseExpr(`rate({__name__="__geo_slot_1"}[max_of(step(),5s)] offset 2s) + abs(other)`)
	require.NoError(t, err)
	h := newHybridQueryable(nil, tree, 0)
	id, err := h.register(t.Context(), nil)
	require.NoError(t, err)
	require.Equal(t, "__geo_slot_2", id)
	// The same duration AST may also be passed as a subtree by the planner.
	fn := tree.(*parser.BinaryExpr).LHS.(*parser.Call)
	duration := fn.Args[0].(*parser.MatrixSelector).RangeExpr
	require.NotNil(t, duration)
	stage := newHybridQueryable(nil, duration, 0)
	id, err = stage.register(t.Context(), nil)
	require.NoError(t, err)
	require.Equal(t, "__geo_slot_1", id)
}
