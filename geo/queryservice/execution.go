// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package queryservice

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/prometheus/prometheus/geo"
	"github.com/prometheus/prometheus/geo/expr"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/util/annotations"
)

// An execution is private to one instant. Only materialized values cross stages.
type execution struct {
	service       *Service
	query         *geo.Query
	storage       *hybridQueryable
	text          string
	at            time.Time
	root          *expr.Node
	limits        Limits
	series, reads uint64
	live          int
	uses          map[*expr.Node]int
	values        map[*expr.Node]*stageValue
	notes         annotations.Annotations
	staticVersion string
}

type stageValue struct {
	geometry       *geo.GeometryResult
	static         *StaticResult
	number         parser.Value
	keys           []labels.Labels
	bytes, samples int
	close          func()
}

func (s *Service) mixed(ctx context.Context, text string, ast parser.Expr, root *expr.Node, at time.Time, limits Limits) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	q := s.open()
	if err := expr.Bind(root, q.Bind); err != nil {
		return Result{}, fmt.Errorf("%w: %w", ErrBadData, err)
	}
	ex := &execution{
		service: s, query: q,
		text: text, at: at, root: root, limits: limits,
		uses: make(map[*expr.Node]int), values: make(map[*expr.Node]*stageValue),
	}
	ex.countUses(root)
	// Only native PromQL stages can read virtual series. A pure Geo
	// projection needs neither the registration maps nor an AST walk.
	for n := range ex.uses {
		if n.Op == "native" {
			ex.storage = newHybridQueryable(s.data, ast, at.UnixMilli())
			break
		}
	}
	value, err := ex.eval(ctx, root)
	warnings, infos := ex.notes.AsStrings(text, 10, 10)
	out := Result{Notes: Notes{warnings, infos}, StaticVersion: ex.staticVersion}
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		ex.close()
		return out, err
	}
	out.Value, out.Geometry, out.Static, out.close = value.number, value.geometry, value.static, ex.close
	return out, nil
}

func (e *execution) countUses(n *expr.Node) {
	e.uses[n]++
	if e.uses[n] > 1 {
		return
	}
	for _, arg := range n.Inputs {
		e.countUses(arg)
	}
}

func (e *execution) close() {
	for node, v := range e.values {
		e.release(v)
		delete(e.values, node)
	}
}

func (e *execution) release(v *stageValue) {
	if v.geometry != nil {
		v.geometry.Release()
	}
	if v.close != nil {
		v.close()
	}
	e.query.ReleaseBytes(v.bytes)
	e.live -= v.samples
}

func (e *execution) eval(ctx context.Context, n *expr.Node) (*stageValue, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if v := e.values[n]; v != nil {
		return v, nil
	}
	var value *stageValue
	var err error
	if n.Op == "native" || n.Op == "geo_select_by" || staticStage(n) {
		for _, dep := range n.Inputs {
			if _, err := e.eval(ctx, dep); err != nil {
				return nil, err
			}
		}
		switch n.Op {
		case "native":
			value, err = e.native(ctx, n)
		case "geo_select_by":
			value, err = e.selectBy(ctx, n)
		default:
			value, err = e.static(ctx, n)
			if err != nil {
				err = atNode(n, err)
			}
		}
		for _, dep := range n.Inputs {
			e.consumed(dep)
		}
	} else {
		value, err = e.pipeline(ctx, n)
	}
	if err != nil {
		return nil, err
	}
	e.values[n] = value
	return value, nil
}

func (e *execution) consumed(n *expr.Node) {
	e.uses[n]--
	if e.uses[n] == 0 {
		e.release(e.values[n])
		delete(e.values, n)
	}
}

func (e *execution) selectBy(ctx context.Context, n *expr.Node) (*stageValue, error) {
	left, right := e.values[n.Inputs[0]], e.values[n.Inputs[1]]
	keys := right.keys
	if vec, ok := right.number.(promql.Vector); ok {
		size := len(vec) * 32
		if err := e.query.ReserveBytes(size); err != nil {
			return nil, err
		}
		defer e.query.ReleaseBytes(size)
		keys = make([]labels.Labels, len(vec))
		for i, s := range vec {
			keys[i] = s.Metric
		}
	}
	g, err := e.query.SelectBy(ctx, left.geometry, keys, n.Keys)
	if err != nil {
		return nil, atNode(n, err)
	}
	return &stageValue{geometry: g}, nil
}

func (e *execution) reserve(n, bytes int) error {
	if n < 0 || n > e.limits.MaxSamples-e.live {
		return promql.ErrTooManySamples("mixed query")
	}
	if err := e.query.ReserveBytes(bytes); err != nil {
		return err
	}
	e.live += n
	return nil
}

// A zero configured cost ceiling is unlimited. An exhausted finite ceiling must
// never be passed to the native engine as a zero override.
func remaining(initial, current, used uint64) (uint64, bool) {
	limit := initial
	if current != 0 && (limit == 0 || current < limit) {
		limit = current
	}
	if limit == 0 {
		return 0, true
	}
	if used >= limit {
		return 0, false
	}
	return limit - used, true
}

func mayReadSeries(ast parser.Expr) bool {
	read := false
	walkQueryExpr(ast, func(child parser.Expr) {
		switch n := child.(type) {
		case *parser.VectorSelector:
			read = true
		case *parser.Call:
			if n.Func.Name == "info" {
				read = true
			}
		}
	})
	return read
}

// Open a native stage with the remaining request-wide ceilings. The engine may
// already have applied a stricter reload between taking our snapshot and its
// own constructor. Retry construction only when it supplies a strictly smaller
// ceiling; an execution that already started is never retried.
func (e *execution) openNative(ctx context.Context, n *expr.Node, text string, headroom int) (promql.Query, error) {
	current := e.service.limits()
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		series, hasSeries := remaining(e.limits.MaxSeries, current.MaxSeries, e.series)
		reads, hasReads := remaining(e.limits.MaxSamplesRead, current.MaxSamplesRead, e.reads)
		if (!hasSeries || !hasReads) && mayReadSeries(n.AST) {
			if !hasSeries {
				return nil, promql.ErrTooManySeries("mixed query")
			}
			return nil, promql.ErrTooManySamplesRead("mixed query")
		}
		opts := promql.NewPrometheusQueryOptsWithLimits(false, 0, series, reads, 0, nil)
		q, err := e.service.engine.NewInstantQuery(ctx, e.storage, promql.WithMaxSamples(opts, headroom), text, e.at)
		var limit promql.ErrLimitAboveCeiling
		if !errors.As(err, &limit) {
			return q, err
		}
		ceiling, parseErr := strconv.ParseUint(limit.Ceiling, 10, 64)
		switch {
		case parseErr != nil || ceiling == 0:
			return nil, err
		case limit.Limit == "max_series" && ceiling < series:
			current.MaxSeries = ceiling
		case limit.Limit == "max_samples_read" && ceiling < reads:
			current.MaxSamplesRead = ceiling
		default:
			return nil, err
		}
	}
}

func (e *execution) native(ctx context.Context, n *expr.Node) (*stageValue, error) {
	slots := make(map[parser.Expr]string, len(n.Sources))
	byInput := make(map[*expr.Node]string, len(n.Inputs))
	for _, src := range n.Sources {
		name, ok := byInput[src.Input]
		if !ok {
			vec := e.values[src.Input].number.(promql.Vector)
			size := 0
			for _, s := range vec {
				size += 192 + int(s.Metric.ByteSize())
			}
			if err := e.reserve(len(vec), size); err != nil {
				return nil, err
			}
			defer func() { e.live -= len(vec); e.query.ReleaseBytes(size) }()
			var err error
			name, err = e.storage.register(ctx, vec)
			if err != nil {
				return nil, err
			}
			defer e.storage.release(name)
			byInput[src.Input] = name
		}
		slots[src.AST] = name
	}
	text, positions, err := rewriteNative(e.text, n.AST, slots)
	if err != nil {
		return nil, err
	}
	headroom := e.limits.MaxSamples - e.live
	if headroom <= 0 {
		return nil, promql.ErrTooManySamples("mixed query")
	}
	q, err := e.openNative(ctx, n, text, headroom)
	if err != nil {
		var parseErr parser.ParseErrors
		var single *parser.ParseErr
		if errors.As(err, &parseErr) || errors.As(err, &single) {
			return nil, fmt.Errorf("%w: %w", ErrBadData, positions.parseError(err, e.text))
		}
		return nil, err
	}
	positions.relocate(q.Statement())
	result := q.Exec(ctx)
	// Format positions before deduplicating across independently parsed stages.
	result.Warnings.AsStrings(e.text, 0, 0)
	for _, note := range result.Warnings {
		e.notes.Add(note)
	}
	if stats := q.Stats().Samples; stats != nil {
		e.series += uint64(stats.TotalSeries)
		e.reads += uint64(stats.SamplesRead)
	}
	if result.Err != nil {
		q.Close()
		return nil, result.Err
	}
	if n == e.root {
		return &stageValue{number: result.Value, close: q.Close}, nil
	}
	defer q.Close()
	switch v := result.Value.(type) {
	case promql.Scalar:
		return &stageValue{number: v}, nil
	case promql.Vector:
		size := 0
		for _, s := range v {
			size += 32 + int(s.Metric.ByteSize())
			if n.KeepValues {
				if s.H != nil {
					return nil, fmt.Errorf("%w: geo_locate requires a finite float at %s", geo.ErrQuery, s.Metric)
				}
				size += 48
			}
		}
		if v.TotalSamples()+len(v) > headroom {
			return nil, promql.ErrTooManySamples("copying selected keys")
		}
		if err = e.reserve(len(v), size); err != nil {
			return nil, err
		}
		if n.KeepValues {
			return &stageValue{number: slices.Clone(v), samples: len(v), bytes: size}, nil
		}
		keys := make([]labels.Labels, len(v))
		for i, s := range v {
			keys[i] = s.Metric
		}
		return &stageValue{keys: keys, samples: len(v), bytes: size}, nil
	default:
		return nil, fmt.Errorf("unexpected cross-engine value of type %s", result.Value.Type())
	}
}
