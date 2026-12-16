// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

// Package queryservice plans and executes native and spatial expression subtrees.
package queryservice

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/prometheus/prometheus/geo"
	"github.com/prometheus/prometheus/geo/expr"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/storage"
)

// ErrBadData identifies a query that cannot be planned or constructed.
var ErrBadData = errors.New("invalid query")

// Limits is the operator configuration in force when a query enters the service.
type Limits struct {
	Timeout                   time.Duration
	MaxSamples                int
	MaxSeries, MaxSamplesRead uint64
}

// Notes carries native warnings and infos in the public query protocol.
type Notes struct {
	Warnings []string `json:"warnings,omitempty"`
	Infos    []string `json:"infos,omitempty"`
}

// Result owns a successful native or spatial result until Close.
type Result struct {
	Value         parser.Value
	Geometry      *geo.GeometryResult
	Static        *StaticResult
	StaticVersion string
	JSON          *geo.EncodedResult
	Notes
	close func()
}

// Close releases the query and the retained geometry after the caller consumes it.
func (r *Result) Close() {
	if r.close != nil {
		r.close()
		r.close = nil
	}
}

// Service shares the independently configured native engine and normal data source.
type Service struct {
	parser parser.Parser
	engine promql.QueryEngine
	data   storage.Queryable
	open   func() *geo.Query
	limits func() Limits
}

// NewService binds query execution to the server's native storage and Geo snapshot provider.
func NewService(p parser.Parser, engine promql.QueryEngine, data storage.Queryable, open func() *geo.Query, limits func() Limits) *Service {
	return &Service{parser: p, engine: engine, data: data, open: open, limits: limits}
}

// Begin pins budgets before either the HTTP admission queue or the rule parser.
func (s *Service) Begin(ctx context.Context) (context.Context, context.CancelFunc, Limits) {
	limits := s.limits()
	ctx, cancel := context.WithTimeout(ctx, limits.Timeout)
	return ctx, cancel, limits
}

func (s *Service) prepare(ctx context.Context, text string, ranged bool) (parser.Expr, *expr.Node, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	ast, root, err := expr.Prepare(s.parser, text, ranged)
	if canceled := ctx.Err(); canceled != nil {
		return nil, nil, canceled
	}
	if err != nil {
		return nil, nil, fmt.Errorf("%w: %w", ErrBadData, err)
	}
	return ast, root, nil
}

// Evaluate executes an instant query, or a range query when step is positive.
// The caller must close a successful result after consuming it.
func (s *Service) Evaluate(ctx context.Context, text string, start, end time.Time, step time.Duration, limits Limits) (Result, error) {
	return s.evaluate(ctx, text, start, end, step, limits, nil)
}

// EvaluateHTTP allows a geometry-only root to encode into private response
// pages while its iterator is open. Close the result before reusing buf.
func (s *Service) EvaluateHTTP(ctx context.Context, text string, start, end time.Time, step time.Duration, limits Limits, buf *geo.LookupBuffer) (Result, error) {
	if buf == nil {
		buf = new(geo.LookupBuffer)
	}
	return s.evaluate(ctx, text, start, end, step, limits, buf)
}

func (s *Service) evaluate(ctx context.Context, text string, start, end time.Time, step time.Duration, limits Limits, buf *geo.LookupBuffer) (Result, error) {
	ast, root, err := s.prepare(ctx, text, step != 0)
	if err != nil {
		return Result{}, err
	}
	if root == nil {
		var q promql.Query
		if step == 0 {
			q, err = s.engine.NewInstantQuery(ctx, s.data, nil, text, start)
		} else {
			q, err = s.engine.NewRangeQuery(ctx, s.data, nil, text, start, end, step)
		}
		if err != nil {
			return Result{}, fmt.Errorf("%w: %w", ErrBadData, err)
		}
		result := q.Exec(ctx)
		warnings, infos := result.Warnings.AsStrings(text, 10, 10)
		out := Result{Notes: Notes{warnings, infos}}
		if result.Err != nil {
			q.Close()
			return out, result.Err
		}
		if err := ctx.Err(); err != nil {
			q.Close()
			return out, err
		}
		out.Value, out.close = result.Value, q.Close
		return out, nil
	}
	if buf != nil && root.Op == "geo_tsdb" {
		q := s.open()
		// A bare selector has no dependent stages. LookupJSON
		// already binds it before any storage read. Build parser source
		// positions only when an error actually needs reporting.
		json, err := q.LookupJSON(ctx, root.Matchers, start.UnixMilli(), root.MaxAgeMS, buf)
		if err != nil {
			if bindErr := expr.Bind(root, q.Bind); bindErr != nil {
				return Result{}, fmt.Errorf("%w: %w", ErrBadData, bindErr)
			}
			return Result{}, atNode(root, err)
		}
		return Result{JSON: json, close: json.Release}, nil
	}
	return s.mixed(ctx, text, ast, root, start, limits)
}

// RuleQuery delegates pure PromQL rules and evaluates mixed rules with one store lifetime guard.
func (s *Service) RuleQuery(native func(context.Context, string, time.Time) (promql.Vector, error), acquire func(context.Context) (context.Context, func())) func(context.Context, string, time.Time) (promql.Vector, error) {
	return func(ctx context.Context, text string, at time.Time) (promql.Vector, error) {
		ctx, cancel, limits := s.Begin(ctx)
		defer cancel()
		ast, root, err := s.prepare(ctx, text, false)
		if err != nil {
			return nil, err
		}
		if root == nil {
			return native(ctx, text, at)
		}
		if ast.Type() != parser.ValueTypeVector && ast.Type() != parser.ValueTypeScalar {
			return nil, errors.New("rule result is not a vector or scalar")
		}
		ctx, release := acquire(ctx)
		defer release()
		out, err := s.mixed(ctx, text, ast, root, at, limits)
		if err != nil {
			return nil, err
		}
		defer out.Close()
		switch v := out.Value.(type) {
		case promql.Vector:
			return v, nil
		case promql.Scalar:
			return promql.Vector{{Metric: labels.EmptyLabels(), T: v.T, F: v.V}}, nil
		default:
			return nil, errors.New("rule result is not a vector or scalar")
		}
	}
}
