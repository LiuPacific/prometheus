// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package queryservice

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/prometheus/prometheus/geo"
	geoexpr "github.com/prometheus/prometheus/geo/expr"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/storage"
)

// ErrMapExpression identifies invalid geometry or join requests.
var ErrMapExpression = errors.New("invalid map expression")

// Notes carries annotations from the native side of a join, including failures.
type Notes struct {
	Warnings []string `json:"warnings,omitempty"`
	Infos    []string `json:"infos,omitempty"`
}

// EvaluateMap validates both branches before opening either store. A native
// branch is compiled by the same engine and with the same queryable as /api/v1/query.
func (s *Service) EvaluateMap(ctx context.Context, text string, expr parser.Expr, t time.Time) (any, Notes, error) {
	var join *geoexpr.GeoJoinPlan
	var notes Notes
	switch expr.Type() {
	case geoexpr.ValueTypeGeoJoin:
		var err error
		join, err = geoexpr.CompileGeoJoin(expr)
		if err != nil {
			return nil, notes, fmt.Errorf("%w: %w", ErrMapExpression, err)
		}
		expr = join.GeometryExpr
	case geoexpr.ValueTypeGeometry:
	default:
		pos := expr.PositionRange()
		return nil, notes, fmt.Errorf("%w: expected geometry or join at expression bytes %d..%d, got %s", ErrMapExpression, pos.Start, pos.End, expr.Type())
	}
	expr, err := promql.PreprocessExpr(expr, t, t, 0)
	if err != nil {
		return nil, notes, fmt.Errorf("%w: %w", ErrMapExpression, err)
	}
	p, err := geoexpr.CompileGeoPlan(expr)
	if err != nil {
		return nil, notes, fmt.Errorf("%w: %w", ErrMapExpression, err)
	}
	ts := t.UnixMilli()
	ref, err := p.ReferenceTime(ts, ts, ts)
	if err != nil {
		return nil, notes, fmt.Errorf("%w: %w", ErrMapExpression, err)
	}
	if join == nil {
		out, err := s.open().Geometry(ctx, p, ref)
		return struct {
			geo.GeometryResult
			EvaluationMS int64 `json:"evaluation_ms"`
		}{out, ts}, notes, err
	}
	// Preserve the native expression verbatim, including selector modifiers
	// and comments. Positions are byte offsets into the unmodified query.
	pos := join.Metric.PositionRange()
	metric := text[pos.Start:pos.End]
	out, err := s.open().Join(ctx, p, join.Keys, ts, ref, func(yield func(labels.Labels, float64) error) error {
		var err error
		notes, err = readNative(ctx, s.engine, s.data, metric, t, yield)
		return err
	})
	return out, notes, err
}

func readNative(ctx context.Context, engine promql.QueryEngine, queryable storage.Queryable, expr string, t time.Time, yield func(labels.Labels, float64) error) (Notes, error) {
	if engine == nil {
		return Notes{}, errors.New("native query engine is unavailable")
	}
	q, err := engine.NewInstantQuery(ctx, queryable, promql.NewPrometheusQueryOpts(false, 0, nil), expr, t)
	if err != nil {
		return Notes{}, nativeError(err)
	}
	defer q.Close()
	result := q.Exec(ctx)
	// Use the native API's two annotation categories and truncation notices.
	warnings, infos := result.Warnings.AsStrings(expr, 10, 10)
	notes := Notes{Warnings: warnings, Infos: infos}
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
