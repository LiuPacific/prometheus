// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package expr

import (
	"fmt"
	"maps"

	"github.com/prometheus/prometheus/promql/parser"
)

type spatialParser struct {
	parser.Parser
	rules bool
}

// NewParser extends this instance's native function set with the Geo signatures.
func NewParser(opts parser.Options) parser.Parser {
	return newParser(opts, false)
}

// NewRuleParser additionally requires expressions using spatial functions to
// return a scalar or an instant vector, as expected by the rule manager.
func NewRuleParser(opts parser.Options) parser.Parser {
	return newParser(opts, true)
}

func newParser(opts parser.Options, rules bool) parser.Parser {
	functions := opts.Functions
	if functions == nil {
		functions = parser.Functions
	}
	opts.Functions = maps.Clone(functions)
	maps.Copy(opts.Functions, geoFunctions)
	return &spatialParser{Parser: parser.NewParser(opts), rules: rules}
}

func (p *spatialParser) ParseExpr(input string) (parser.Expr, error) {
	e, err := p.Parser.ParseExpr(input)
	if err != nil {
		return e, err
	}
	var invalid *parser.ParseErr
	switch e.Type() {
	case ValueTypeGeometry:
		_, invalid = compileGeoPlan(e)
	case ValueTypeGeoJoin:
		_, invalid = compileGeoJoin(e)
	default:
		parser.Inspect(e, func(n parser.Node, _ []parser.Node) error {
			if invalid != nil {
				return invalid
			}
			if c, ok := n.(*parser.Call); ok && IsGeoProjection(c) {
				_, invalid = compileGeoPlan(c)
				if invalid != nil {
					return invalid
				}
			}
			return nil
		})
	}
	if invalid == nil && p.rules && e.Type() != parser.ValueTypeVector && e.Type() != parser.ValueTypeScalar && HasGeo(e) {
		err := ValidateNumericRoot(e)
		if err == nil {
			err = fmt.Errorf("rule expression at bytes %d..%d must return a scalar or instant vector, got %s", e.PositionRange().Start, e.PositionRange().End, e.Type())
		}
		invalid = &parser.ParseErr{PositionRange: e.PositionRange(), Err: err}
	}
	if invalid != nil {
		invalid.Query = input
		return e, parser.ParseErrors{*invalid}
	}
	return e, nil
}

// HasGeo recognizes registered function signatures, including calls nested in
// native PromQL. Metric names and string literals are never treated as functions.
func HasGeo(e parser.Expr) bool {
	found := false
	parser.Inspect(e, func(n parser.Node, _ []parser.Node) error {
		if c, ok := n.(*parser.Call); ok && geoFunctions[c.Func.Name] == c.Func {
			found = true
		}
		return nil
	})
	return found
}
