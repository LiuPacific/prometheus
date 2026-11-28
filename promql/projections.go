// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package promql

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/util/annotations"
)

// StepProjection produces a numeric instant vector at an evaluator step. All
// projections in one query may share their provider's snapshot and read budget.
type StepProjection func(ctx context.Context, stepMS int64) (Vector, error)

// ProjectionProvider owns the selectors within the calls it recognizes. Bind
// receives preprocessed call nodes and the top-level query bounds once per Exec.
type ProjectionProvider interface {
	IsProjection(*parser.Call) bool
	Bind(ctx context.Context, calls []*parser.Call, startMS, endMS int64) (map[*parser.Call]StepProjection, error)
}

// NewInstantQueryWithProjections accepts an independently validated, request-owned
// expression. Preprocessing mutates this tree. The original text is used for
// logging and error positions. The provider is local to the returned query.
func (ng *Engine) NewInstantQueryWithProjections(ctx context.Context, q storage.Queryable, opts QueryOpts, qs string, ts time.Time, expr parser.Expr, provider ProjectionProvider) (Query, error) {
	if expr == nil || provider == nil {
		return nil, errors.New("missing expression or projection provider")
	}
	return ng.newEvalQuery(ctx, q, opts, qs, ts, ts, 0, false, expr, provider)
}

// NewRangeQueryWithProjections is the range counterpart of NewInstantQueryWithProjections.
func (ng *Engine) NewRangeQueryWithProjections(ctx context.Context, q storage.Queryable, opts QueryOpts, qs string, start, end time.Time, step time.Duration, expr parser.Expr, provider ProjectionProvider) (Query, error) {
	if expr == nil || provider == nil {
		return nil, errors.New("missing expression or projection provider")
	}
	return ng.newEvalQuery(ctx, q, opts, qs, start, end, step, true, expr, provider)
}

func bindProjections(ctx context.Context, provider ProjectionProvider, calls []*parser.Call, stmt *parser.EvalStmt) (map[*parser.Call]StepProjection, error) {
	if len(calls) == 0 {
		return nil, nil
	}
	bound, err := provider.Bind(ctx, calls, stmt.Start.UnixMilli(), stmt.End.UnixMilli())
	if err != nil {
		return nil, err
	}
	for _, c := range calls {
		if bound[c] == nil {
			return nil, fmt.Errorf("missing projection for %s", c.Func.Name)
		}
	}
	return bound, nil
}

type storageSelectorVisitor struct {
	projection ProjectionProvider
	visit      func(parser.Node, []parser.Node)
}

func (v *storageSelectorVisitor) Visit(node parser.Node, path []parser.Node) (parser.Visitor, error) {
	if node == nil {
		return nil, nil
	}
	v.visit(node, path)
	if c, ok := node.(*parser.Call); ok && v.projection != nil && v.projection.IsProjection(c) {
		return nil, nil
	}
	return v, nil
}

func inspectStorageSelectors(expr parser.Expr, provider ProjectionProvider, visit func(parser.Node, []parser.Node)) {
	var path [4]parser.Node
	_ = parser.Walk(&storageSelectorVisitor{projection: provider, visit: visit}, expr, path[:0])
}

func (ev *evaluator) evalProjection(ctx context.Context, project StepProjection) (Matrix, annotations.Annotations) {
	seen := make(map[string]struct{})
	return ev.rangeEval(ctx, nil, func(_ []Vector, _ Matrix, _ [][]EvalSeriesHelper, enh *EvalNodeHelper) (Vector, annotations.Annotations) {
		vec, err := project(ctx, enh.Ts)
		if ce := contextDone(ctx, "projection evaluation"); ce != nil {
			ev.error(ce)
		}
		if err != nil {
			ev.error(err)
		}
		if len(vec) > ev.maxSamples-ev.currentSamples {
			ev.error(ErrTooManySamples(env))
		}
		// Charge the returned samples to the same per-query budget as the native
		// branch. The provider may additionally limit what it reads.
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
