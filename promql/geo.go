// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package promql

import (
	"context"
	"errors"

	"github.com/prometheus/prometheus/geo/plan"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/util/annotations"
)

// GeoQueryFunc evaluates a compiled numeric projection against one spatial read
// snapshot. The reference time is Unix milliseconds with selector modifiers applied.
// The returned vector contains one float per output label set.
type GeoQueryFunc func(context.Context, *plan.Expr, int64) (Vector, error)

// A Geo projection owns its selector. Skip its children for both TSDB time
// bounds and Select calls, even if a native series has identical labels.
type storageSelectorVisitor func(parser.Node, []parser.Node)

func (v storageSelectorVisitor) Visit(node parser.Node, path []parser.Node) (parser.Visitor, error) {
	if node == nil {
		return nil, nil
	}
	v(node, path)
	if c, ok := node.(*parser.Call); ok && parser.IsGeoProjection(c) {
		return nil, nil
	}
	return v, nil
}

func inspectStorageSelectors(expr parser.Expr, f storageSelectorVisitor) {
	var path [4]parser.Node
	_ = parser.Walk(f, expr, path[:0])
}

type geoEvaluation struct {
	project    GeoQueryFunc
	plans      map[*parser.Call]*plan.Expr
	start, end int64
}

func prepareGeoEvaluation(s *parser.EvalStmt, calls []*parser.Call, open func() GeoQueryFunc) (*geoEvaluation, error) {
	if len(calls) == 0 {
		return nil, nil
	}
	if open == nil {
		return nil, errors.New("geo queries are disabled")
	}
	g := &geoEvaluation{plans: make(map[*parser.Call]*plan.Expr, len(calls)), start: timeMilliseconds(s.Start), end: timeMilliseconds(s.End)}
	for _, c := range calls {
		p, err := parser.CompileGeoPlan(c)
		if err != nil {
			return nil, err
		}
		g.plans[c] = p
	}
	g.project = open()
	return g, nil
}

func (ev *evaluator) evalGeo(ctx context.Context, call *parser.Call) (Matrix, annotations.Annotations) {
	p := ev.geo.plans[call]
	seen := make(map[string]struct{})
	return ev.rangeEval(ctx, nil, func(_ []Vector, _ Matrix, _ [][]EvalSeriesHelper, enh *EvalNodeHelper) (Vector, annotations.Annotations) {
		ref, err := p.ReferenceTime(enh.Ts, ev.geo.start, ev.geo.end)
		if err != nil {
			ev.error(err)
		}
		vec, err := ev.geo.project(ctx, p, ref)
		if ce := contextDone(ctx, "geo evaluation"); ce != nil {
			ev.error(ce)
		}
		if err != nil {
			ev.error(err)
		}
		if len(vec) > ev.maxSamples-ev.currentSamples {
			ev.error(ErrTooManySamples(env))
		}
		// Charge the returned samples to the same per-query budget as the native
		// branch. The spatial reader independently limits bytes and members read.
		step := int((enh.Ts - ev.startTimestamp) / ev.interval)
		n := int64(len(vec))
		ev.samplesStats.IncrementSamplesAtStep(step, n)
		ev.samplesStats.IncrementSamplesReadAtStep(step, n)
		ev.consumeSamples(n)
		for _, sample := range vec {
			key := string(sample.Metric.Bytes(nil))
			if _, ok := seen[key]; !ok {
				seen[key] = struct{}{}
				ev.samplesStats.IncrementSeries(1)
				ev.consumeSeries()
			}
		}
		return vec, nil
	})
}
