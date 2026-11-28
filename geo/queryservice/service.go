// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

// Package queryservice dispatches GeoQuery API and rule expressions in process.
package queryservice

import (
	"context"
	"errors"
	"time"

	"github.com/prometheus/prometheus/geo"
	"github.com/prometheus/prometheus/geo/expr"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/storage"
)

// Engine is the shared native engine with request-scoped projection support.
type Engine interface {
	promql.QueryEngine
	EffectiveQueryTimeout() time.Duration
	NewInstantQueryWithProjections(context.Context, storage.Queryable, promql.QueryOpts, string, time.Time, parser.Expr, promql.ProjectionProvider) (promql.Query, error)
	NewRangeQueryWithProjections(context.Context, storage.Queryable, promql.QueryOpts, string, time.Time, time.Time, time.Duration, parser.Expr, promql.ProjectionProvider) (promql.Query, error)
}

// Service uses the same engine and data source as the standard API.
type Service struct {
	parser parser.Parser
	engine Engine
	data   storage.Queryable
	open   func() *geo.Query
}

// NewService shares the server's fully configured native engine and fanout.
func NewService(p parser.Parser, engine Engine, data storage.Queryable, open func() *geo.Query) *Service {
	return &Service{parser: p, engine: engine, data: data, open: open}
}

// WithTimeout starts the current server-wide query budget at the request or
// rule entry point. Reconfiguration takes effect on the following query.
func (s *Service) WithTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, s.engine.EffectiveQueryTimeout())
}

// Parse validates an expression with the private Geo function signatures.
// The resulting AST belongs to this request and is consumed by one query.
func (s *Service) Parse(ctx context.Context, text string) (parser.Expr, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ast, parseErr := s.parser.ParseExpr(text)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return ast, parseErr
}

// NewNumericQuery builds an instant query when step is zero, otherwise a range
// query. The caller owns the query until its result has been consumed.
func (s *Service) NewNumericQuery(ctx context.Context, text string, ast parser.Expr, start, end time.Time, step time.Duration) (promql.Query, error) {
	if expr.HasGeo(ast) {
		provider := expr.NewProjectionProvider(s.open)
		if step == 0 {
			return s.engine.NewInstantQueryWithProjections(ctx, s.data, nil, text, start, ast, provider)
		}
		return s.engine.NewRangeQueryWithProjections(ctx, s.data, nil, text, start, end, step, ast, provider)
	}
	if step == 0 {
		return s.engine.NewInstantQuery(ctx, s.data, nil, text, start)
	}
	return s.engine.NewRangeQuery(ctx, s.data, nil, text, start, end, step)
}

// RuleQuery lets ordinary rules use the native query function. A spatial rule
// acquires one service lifetime guard for its complete expression. The rule
// manager already applied the rule group's query offset to at.
func (s *Service) RuleQuery(native func(context.Context, string, time.Time) (promql.Vector, error), acquire func(context.Context) (context.Context, func())) func(context.Context, string, time.Time) (promql.Vector, error) {
	return func(ctx context.Context, text string, at time.Time) (promql.Vector, error) {
		ctx, cancel := s.WithTimeout(ctx)
		defer cancel()
		ast, err := s.Parse(ctx, text)
		if err != nil {
			return nil, err
		}
		if !expr.HasGeo(ast) {
			return native(ctx, text, at)
		}
		// Alert annotation templates also invoke QueryFunc. Their query may be
		// constructed at runtime, outside rule-file expression validation.
		if typ := ast.Type(); typ != parser.ValueTypeVector && typ != parser.ValueTypeScalar {
			return nil, errors.New("rule result is not a vector or scalar")
		}
		ctx, release := acquire(ctx)
		defer release()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		q, err := s.NewNumericQuery(ctx, text, ast, at, at, 0)
		if err != nil {
			return nil, err
		}
		defer q.Close()
		result := q.Exec(ctx)
		if result.Err != nil {
			return nil, result.Err
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		switch v := result.Value.(type) {
		case promql.Vector:
			return v, nil
		case promql.Scalar:
			return promql.Vector{{Metric: labels.EmptyLabels(), T: v.T, F: v.V}}, nil
		default:
			return nil, errors.New("rule result is not a vector or scalar")
		}
	}
}
