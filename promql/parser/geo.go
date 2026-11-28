// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package parser

import (
	"fmt"
	"math"
	"time"

	"github.com/prometheus/common/model"

	"github.com/prometheus/prometheus/geo/plan"
	"github.com/prometheus/prometheus/schema"
)

// Geometry is an intermediate value. Filters preserve the source's instant or
// historical shape, which the plan compiler checks when a count consumes it.
var geoFunctions = map[string]*Function{
	"geo_join": {
		Name:       "geo_join",
		ArgTypes:   []ValueType{ValueTypeGeometry, ValueTypeVector, ValueTypeString, ValueTypeString},
		Variadic:   -1,
		ReturnType: ValueTypeGeoJoin,
	},
	"geo_latest": {
		Name:       "geo_latest",
		ArgTypes:   []ValueType{ValueTypeVector, ValueTypeScalar},
		ReturnType: ValueTypeGeometry,
	},
	"geo_raw": {
		Name:       "geo_raw",
		ArgTypes:   []ValueType{ValueTypeMatrix},
		ReturnType: ValueTypeGeometry,
	},
	"geo_bbox": {
		Name:       "geo_bbox",
		ArgTypes:   []ValueType{ValueTypeGeometry, ValueTypeScalar, ValueTypeScalar, ValueTypeScalar, ValueTypeScalar, ValueTypeString},
		ReturnType: ValueTypeGeometry,
	},
	"geo_attr_ge": {
		Name:       "geo_attr_ge",
		ArgTypes:   []ValueType{ValueTypeGeometry, ValueTypeString, ValueTypeScalar},
		ReturnType: ValueTypeGeometry,
	},
	"geo_attr_eq": {
		Name:       "geo_attr_eq",
		ArgTypes:   []ValueType{ValueTypeGeometry, ValueTypeString, ValueTypeString},
		ReturnType: ValueTypeGeometry,
	},
	"geo_count": {
		Name:       "geo_count",
		ArgTypes:   []ValueType{ValueTypeGeometry},
		ReturnType: ValueTypeVector,
	},
	"geo_count_over_time": {
		Name:       "geo_count_over_time",
		ArgTypes:   []ValueType{ValueTypeGeometry},
		ReturnType: ValueTypeVector,
	},
}

var (
	geoCount         = geoFunctions["geo_count"]
	geoCountOverTime = geoFunctions["geo_count_over_time"]
)

// IsGeoProjection reports whether the call uses a registered Geo count function.
func IsGeoProjection(c *Call) bool {
	return c.Func == geoCount || c.Func == geoCountOverTime
}

// ValidateNumericRoot rejects geometry and map joins at standard query and rule entry points.
func ValidateNumericRoot(expr Expr) error {
	switch expr.Type() {
	case ValueTypeGeometry:
		pos := expr.PositionRange()
		return fmt.Errorf("geometry at bytes %d..%d requires the Geo query endpoint or a numeric projection", pos.Start, pos.End)
	case ValueTypeGeoJoin:
		pos := expr.PositionRange()
		return fmt.Errorf("geo_join at bytes %d..%d requires the Geo query endpoint", pos.Start, pos.End)
	}
	return nil
}

// GeoJoinPlan keeps the two sides separate so each can be prepared by its own engine.
type GeoJoinPlan struct {
	GeometryExpr Expr
	Metric       Expr
	Keys         []string
}

// CompileGeoJoin extracts the geometry, native instant vector, and business keys from a map query.
func CompileGeoJoin(expr Expr) (*GeoJoinPlan, error) {
	join, err := compileGeoJoin(expr)
	if err != nil {
		return nil, fmt.Errorf("geo join at byte %d: %w", err.PositionRange.Start, err.Err)
	}
	return join, nil
}

func compileGeoJoin(expr Expr) (*GeoJoinPlan, *ParseErr) {
	c, ok := geoUnwrap(expr).(*Call)
	if !ok || c.Func != geoFunctions["geo_join"] || len(c.Args) < 3 {
		return nil, geoParseError(expr, "expected geo_join with at least one business label key")
	}
	q := &plan.Expr{}
	if err := compileGeometry(q, c.Args[0]); err != nil {
		return nil, err
	}
	if q.History {
		return nil, geoParseError(c.Args[0], "geo_join requires instant geometry")
	}
	metric := c.Args[1]
	if metric.Type() != ValueTypeVector {
		return nil, geoParseError(metric, "geo_join requires a native PromQL instant vector")
	}
	var metricErr *ParseErr
	Inspect(metric, func(n Node, _ []Node) error {
		if nested, ok := n.(*Call); ok && nested.Func != Functions[nested.Func.Name] {
			metricErr = geoParseError(nested, "geo_join metric expression must use only native PromQL functions")
			return metricErr
		}
		return nil
	})
	if metricErr != nil {
		return nil, metricErr
	}
	join := &GeoJoinPlan{GeometryExpr: c.Args[0], Metric: metric}
	seen := make(map[string]bool, len(c.Args)-2)
	for _, arg := range c.Args[2:] {
		key, err := geoString(arg)
		if err != nil {
			return nil, err
		}
		if !model.UTF8Validation.IsValidLabelName(key) || schema.IsMetadataLabel(key) {
			return nil, geoParseError(arg, "invalid business label key %q", key)
		}
		if seen[key] {
			return nil, geoParseError(arg, "duplicate geo_join key %q", key)
		}
		seen[key] = true
		join.Keys = append(join.Keys, key)
	}
	return join, nil
}

func (p *parser) checkGeoPlan(e Expr) {
	_, err := compileGeoPlan(e)
	if err != nil {
		p.addParseErr(err.PositionRange, err.Err)
	}
}

// CompileGeoPlan compiles a parsed geometry expression or count projection.
// For selectors with computed ranges or offsets the caller must first resolve
// their duration expressions with the standard PromQL preprocessing pass.
func CompileGeoPlan(expr Expr) (*plan.Expr, error) {
	q, err := compileGeoPlan(expr)
	if err != nil {
		return nil, fmt.Errorf("geo expression at byte %d: %w", err.PositionRange.Start, err.Err)
	}
	return q, nil
}

func compileGeoPlan(expr Expr) (*plan.Expr, *ParseErr) {
	q := &plan.Expr{}
	root, ok := geoUnwrap(expr).(*Call)
	if !ok || root.Func == nil {
		return nil, geoParseError(expr, "expected a Geo function call")
	}
	geometry := expr
	if IsGeoProjection(root) {
		if len(root.Args) != 1 {
			return nil, geoParseError(root, "%s expects one geometry argument", root.Func.Name)
		}
		geometry = root.Args[0]
	}
	if err := compileGeometry(q, geometry); err != nil {
		return nil, err
	}
	switch root.Func.Name {
	case "geo_count":
		if q.History {
			return nil, geoParseError(geometry, "geo_count requires instant geometry")
		}
	case "geo_count_over_time":
		if !q.History {
			return nil, geoParseError(geometry, "geo_count_over_time requires a raw observation window")
		}
	}
	return q, nil
}

func compileGeometry(q *plan.Expr, expr Expr) *ParseErr {
	c, ok := geoUnwrap(expr).(*Call)
	if !ok || c.Func == nil {
		return geoParseError(expr, "expected geometry from geo_latest or geo_raw")
	}
	name := c.Func.Name
	signature := geoFunctions[name]
	if signature == nil || signature.ReturnType != ValueTypeGeometry || len(c.Args) != len(signature.ArgTypes) {
		return geoParseError(expr, "invalid geometry call to %q", name)
	}
	var selector *VectorSelector
	switch name {
	case "geo_latest":
		selector, ok = geoUnwrap(c.Args[0]).(*VectorSelector)
		if !ok {
			return geoParseError(c.Args[0], "geo_latest requires a direct instant selector")
		}
		age, err := geoNumber(c.Args[1])
		if err != nil {
			return err
		}
		// Convert at native duration precision before rounding the inclusive
		// freshness window down to whole milliseconds.
		ms := math.Floor(math.Round(age*float64(time.Second)) / float64(time.Millisecond))
		if age < 0 || ms >= float64(math.MaxInt64) {
			return geoParseError(c.Args[1], "geo_latest freshness must be a nonnegative duration within the millisecond timestamp range")
		}
		q.Window = int64(ms)
	case "geo_raw":
		matrix, ok := geoUnwrap(c.Args[0]).(*MatrixSelector)
		if !ok {
			return geoParseError(c.Args[0], "geo_raw requires a direct range selector")
		}
		selector, ok = geoUnwrap(matrix.VectorSelector).(*VectorSelector)
		if !ok {
			return geoParseError(c.Args[0], "geo_raw requires a direct range selector")
		}
		q.History, q.Window = true, matrix.Range.Milliseconds()
		// The left endpoint is exclusive. For an interval of 1.5ms, the
		// observation 1ms before T still belongs to the window.
		if matrix.Range%time.Millisecond > 0 {
			q.Window++
		}
	default:
		if err := compileGeometry(q, c.Args[0]); err != nil {
			return err
		}
		filter, err := compileGeoFilter(c)
		if err != nil {
			return err
		}
		q.Filters = append(q.Filters, filter)
		return nil
	}
	if selector.Anchored || selector.Smoothed {
		return geoParseError(selector, "anchored and smoothed modifiers do not apply to Geo observations")
	}
	q.Matchers = selector.LabelMatchers
	q.Offset = selector.OriginalOffset.Milliseconds()
	q.Timestamp = selector.Timestamp
	q.AtStart, q.AtEnd = selector.StartOrEnd == START, selector.StartOrEnd == END
	return nil
}

func compileGeoFilter(c *Call) (plan.Filter, *ParseErr) {
	f := plan.Filter{Op: c.Func.Name}
	var err *ParseErr
	switch f.Op {
	case "geo_bbox":
		for i := range f.Bounds {
			f.Bounds[i], err = geoNumber(c.Args[i+1])
			if err != nil {
				return f, err
			}
		}
		if f.Bounds[0] > f.Bounds[2] || f.Bounds[1] > f.Bounds[3] {
			return f, geoParseError(c, "geo_bbox requires minX <= maxX and minY <= maxY")
		}
		f.CRS, err = geoString(c.Args[5])
	case "geo_attr_ge", "geo_attr_eq":
		f.Field, err = geoString(c.Args[1])
		if err != nil {
			return f, err
		}
		if f.Field == "" {
			return f, geoParseError(c.Args[1], "Geo attribute name must not be empty")
		}
		if f.Op == "geo_attr_ge" {
			f.Number, err = geoNumber(c.Args[2])
		} else {
			f.Text, err = geoString(c.Args[2])
		}
	}
	return f, err
}

func geoUnwrap(expr Expr) Expr {
	for {
		switch n := expr.(type) {
		case *ParenExpr:
			expr = n.Expr
		case *StepInvariantExpr:
			expr = n.Expr
		default:
			return expr
		}
	}
}

func geoNumber(expr Expr) (float64, *ParseErr) {
	n, ok := geoUnwrap(expr).(*NumberLiteral)
	if !ok || math.IsNaN(n.Val) || math.IsInf(n.Val, 0) {
		return 0, geoParseError(expr, "expected a finite numeric literal")
	}
	return n.Val, nil
}

func geoString(expr Expr) (string, *ParseErr) {
	s, ok := geoUnwrap(expr).(*StringLiteral)
	if !ok {
		return "", geoParseError(expr, "expected a string literal")
	}
	return s.Val, nil
}

func geoParseError(expr Expr, format string, args ...any) *ParseErr {
	return &ParseErr{PositionRange: expr.PositionRange(), Err: fmt.Errorf(format, args...)}
}
