// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geoapi

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/prometheus/prometheus/geo"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/storage"
)

var errMapExpression = errors.New("invalid map expression")

// evaluateMap validates both branches before opening either store. A native
// branch is compiled by the same engine and with the same queryable as /api/v1/query.
func evaluateMap(ctx context.Context, text string, expr parser.Expr, t time.Time, open func() *geo.Query, engine promql.QueryEngine, queryable storage.Queryable) (any, queryNotes, error) {
	var join *parser.GeoJoinPlan
	var notes queryNotes
	switch expr.Type() {
	case parser.ValueTypeGeoJoin:
		var err error
		join, err = parser.CompileGeoJoin(expr)
		if err != nil {
			return nil, notes, fmt.Errorf("%w: %w", errMapExpression, err)
		}
		expr = join.GeometryExpr
	case parser.ValueTypeGeometry:
	default:
		pos := expr.PositionRange()
		return nil, notes, fmt.Errorf("%w: expected geometry or join at expression bytes %d..%d, got %s", errMapExpression, pos.Start, pos.End, expr.Type())
	}
	expr, err := promql.PreprocessExpr(expr, t, t, 0)
	if err != nil {
		return nil, notes, fmt.Errorf("%w: %w", errMapExpression, err)
	}
	p, err := parser.CompileGeoPlan(expr)
	if err != nil {
		return nil, notes, fmt.Errorf("%w: %w", errMapExpression, err)
	}
	ts := t.UnixMilli()
	ref, err := p.ReferenceTime(ts, ts, ts)
	if err != nil {
		return nil, notes, fmt.Errorf("%w: %w", errMapExpression, err)
	}
	if join == nil {
		out, err := open().Geometry(ctx, p, ref)
		return struct {
			geo.GeometryResult
			EvaluationMS int64 `json:"evaluation_ms"`
		}{out, ts}, notes, err
	}
	// Preserve the native expression verbatim, including selector modifiers
	// and comments. Positions are byte offsets into the unmodified query.
	pos := join.Metric.PositionRange()
	metric := text[pos.Start:pos.End]
	out, err := open().Join(ctx, p, join.Keys, ts, ref, func(yield func(labels.Labels, float64) error) error {
		var err error
		notes, err = readNative(ctx, engine, queryable, metric, t, yield)
		return err
	})
	return out, notes, err
}

func readNative(ctx context.Context, engine promql.QueryEngine, queryable storage.Queryable, expr string, t time.Time, yield func(labels.Labels, float64) error) (queryNotes, error) {
	if engine == nil {
		return queryNotes{}, errors.New("native query engine is unavailable")
	}
	q, err := engine.NewInstantQuery(ctx, queryable, promql.NewPrometheusQueryOpts(false, 0, nil), expr, t)
	if err != nil {
		return queryNotes{}, nativeError(err)
	}
	defer q.Close()
	result := q.Exec(ctx)
	// Use the native API's two annotation categories and truncation notices.
	warnings, infos := result.Warnings.AsStrings(expr, 10, 10)
	notes := queryNotes{Warnings: warnings, Infos: infos}
	if result.Err != nil {
		return notes, nativeError(result.Err)
	}
	vector, ok := result.Value.(promql.Vector)
	if !ok {
		return notes, fmt.Errorf("%w: geo_join requires a native float instant vector", geo.ErrQuery)
	}
	for _, sample := range vector {
		if err := ctx.Err(); err != nil {
			return notes, err
		}
		if sample.H != nil {
			return notes, fmt.Errorf("%w: geo_join cannot match histogram sample %s", geo.ErrQuery, sample.Metric)
		}
		if err := yield(sample.Metric, sample.F); err != nil {
			return notes, err
		}
	}
	return notes, ctx.Err()
}

func nativeError(err error) error {
	var canceled promql.ErrQueryCanceled
	var timeout promql.ErrQueryTimeout
	var storageErr promql.ErrStorage
	switch {
	case errors.As(err, &canceled):
		return fmt.Errorf("%w: %w", context.Canceled, err)
	case errors.As(err, &timeout):
		return fmt.Errorf("%w: %w", context.DeadlineExceeded, err)
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded), errors.As(err, &storageErr):
		return err
	default:
		return fmt.Errorf("%w: %w", geo.ErrQuery, err)
	}
}
