// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package expr

import (
	"context"

	"github.com/prometheus/prometheus/geo"
	"github.com/prometheus/prometheus/geo/plan"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
)

type countReader interface {
	Count(context.Context, *plan.Expr, int64) ([]geo.Count, error)
}

type projectionProvider struct {
	open func() countReader
}

// NewProjectionProvider binds all count calls in a query to a single spatial read view.
func NewProjectionProvider(open func() *geo.Query) promql.ProjectionProvider {
	return projectionProvider{open: func() countReader { return open() }}
}

func (projectionProvider) IsProjection(call *parser.Call) bool { return IsGeoProjection(call) }

func (p projectionProvider) Bind(ctx context.Context, calls []*parser.Call, startMS, endMS int64) (map[*parser.Call]promql.StepProjection, error) {
	result := make(map[*parser.Call]promql.StepProjection, len(calls))
	var reader countReader
	for _, call := range calls {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		compiled, err := CompileGeoPlan(call)
		if err != nil {
			return nil, err
		}
		result[call] = func(ctx context.Context, ms int64) (promql.Vector, error) {
			ref, err := compiled.ReferenceTime(ms, startMS, endMS)
			if err != nil {
				return nil, err
			}
			counts, err := reader.Count(ctx, compiled, ref)
			if err != nil {
				return nil, err
			}
			vector := make(promql.Vector, 0, len(counts))
			for _, count := range counts {
				vector = append(vector, promql.Sample{Metric: count.Labels, F: count.Value})
			}
			return vector, nil
		}
	}
	reader = p.open()
	return result, nil
}
