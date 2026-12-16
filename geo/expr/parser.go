// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package expr

import (
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"

	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/promql/parser/posrange"
)

var geoFunctions = func() map[string]*parser.Function {
	const (
		g = ValueTypeGeometry
		v = parser.ValueTypeVector
		s = parser.ValueTypeScalar
		t = parser.ValueTypeString
	)
	funcs := []parser.Function{
		{Name: "geo_tsdb", ArgTypes: []parser.ValueType{v, s}, Variadic: 1, ReturnType: g},
		{Name: "geo_static", ArgTypes: []parser.ValueType{v}, ReturnType: g},
		{Name: "static", ArgTypes: []parser.ValueType{v}, ReturnType: ValueTypeTable},
		{Name: "static_value", ArgTypes: []parser.ValueType{ValueTypeTable, t, t}, ReturnType: v},
		{Name: "static_info", ArgTypes: []parser.ValueType{ValueTypeTable, t, t}, Variadic: -1, ReturnType: v},
		{Name: "geo_locate", ArgTypes: []parser.ValueType{v, g, t}, ReturnType: g},
		{Name: "geo_length", ArgTypes: []parser.ValueType{g}, ReturnType: v},
		{Name: "geo_area", ArgTypes: []parser.ValueType{g}, ReturnType: v},
		{Name: "geo_intersects", ArgTypes: []parser.ValueType{g, g}, ReturnType: v},
		{Name: "geo_count_by", ArgTypes: []parser.ValueType{g, g, t}, ReturnType: v},
		{Name: "geo_contain", ArgTypes: []parser.ValueType{g, s}, Variadic: -1, ReturnType: g},
		{Name: "geo_attr_eq", ArgTypes: []parser.ValueType{g, t, t}, ReturnType: g},
		{Name: "geo_attr_ge", ArgTypes: []parser.ValueType{g, t, s}, ReturnType: g},
		{Name: "geo_count", ArgTypes: []parser.ValueType{g}, ReturnType: v},
		{Name: "geo_point_value", ArgTypes: []parser.ValueType{g, t}, ReturnType: v},
		// The final variadic argument is optional. Repeat the key type to
		// require at least one explicit key.
		{Name: "geo_select_by", ArgTypes: []parser.ValueType{g, v, t, t}, Variadic: -1, ReturnType: g},
	}
	out := make(map[string]*parser.Function, len(funcs))
	for i := range funcs {
		out[funcs[i].Name] = &funcs[i]
	}
	return out
}()

type spatialParser struct {
	parser.Parser
	rules        bool
	areaParser   parser.Parser
	unquotedUTF8 bool
}

// NewParser extends this instance's native function set with the Geo signatures.
func NewParser(opts parser.Options) parser.Parser {
	return newParser(opts, false)
}

// NewRuleParser additionally requires numeric roots for spatial rule expressions.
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
	p := &spatialParser{Parser: parser.NewParser(opts), rules: rules, unquotedUTF8: opts.EnableUnquotedUTF8Names}
	opts.Functions[areaCall] = areaSignature
	p.areaParser = parser.NewParser(opts)
	return p
}

func (p *spatialParser) ParseExpr(input string) (parser.Expr, error) {
	ast, _, err := Prepare(p, input, false)
	return ast, err
}

// Prepare returns the parsed AST and, for a spatial expression, its checked
// execution plan. A nil plan delegates the original text to the native engine.
// Custom parsers and parser decorators are called through their own ParseExpr.
func Prepare(p parser.Parser, text string, ranged bool) (parser.Expr, *Node, error) {
	spatial, ok := p.(*spatialParser)
	input := text
	if ok {
		p = spatial.Parser
		input = containCalls(text, spatial.unquotedUTF8)
		if input != text {
			p = spatial.areaParser
		}
	}
	ast, err := p.ParseExpr(input)
	if err != nil {
		if input != text {
			parser.EnrichParseError(err, func(pe *parser.ParseErr) { pe.Query = text })
		}
		addGeometryHints(err, ast, text)
		return ast, nil, err
	}
	root, err := Compile(text, ast, ranged)
	if err != nil {
		return ast, nil, err
	}
	if root.Op == "native" && len(root.Sources) == 0 {
		return ast, nil, nil
	}
	if ok && spatial.rules && ast.Type() != parser.ValueTypeVector && ast.Type() != parser.ValueTypeScalar {
		err = parser.ParseErrors{{Query: text, PositionRange: ast.PositionRange(), Err: fmt.Errorf("a spatial rule must return an instant vector or scalar, got %s", ast.Type())}}
		return ast, nil, err
	}
	return ast, root, nil
}

// The native type checker retains the AST on type errors. Only annotate the
// diagnosed argument of a registered Geo call. Index ranges before traversing
// so a query containing many type errors still requires only one AST walk.
func addGeometryHints(err error, ast parser.Expr, text string) {
	if ast == nil {
		return
	}
	bare := bareGeometryArgs{}
	parser.EnrichParseError(err, func(pe *parser.ParseErr) {
		pos := pe.PositionRange
		if pos.Start >= 0 && pos.Start < pos.End && int(pos.End) <= len(text) && wantsGeometryHint(pe.Err) {
			bare[pos] = false
		}
	})
	if len(bare) == 0 {
		return
	}
	_ = parser.Walk(bare, ast, nil)

	parser.EnrichParseError(err, func(pe *parser.ParseErr) {
		pos := pe.PositionRange
		if bare[pos] && wantsGeometryHint(pe.Err) {
			pe.Err = fmt.Errorf("%w; use geo_tsdb(%s) to read geometry from GeoStore", pe.Err, text[pos.Start:pos.End])
		}
	})
}

func wantsGeometryHint(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.HasPrefix(msg, "expected type geometry in call to function ") && !strings.Contains(msg, "; use geo_tsdb(")
}

// Walk only known, non-nil expression containers on a failed parse. In
// particular, the upstream ChildrenIter cannot descend into a DurationExpr
// or an unknown node supplied by a parser decorator.
type bareGeometryArgs map[posrange.PositionRange]bool

func (h bareGeometryArgs) Visit(node parser.Node, path []parser.Node) (parser.Visitor, error) {
	switch n := node.(type) {
	case *parser.VectorSelector:
		if n == nil {
			break
		}
		// Use positions of complete leaf/parenthesis nodes. A partially built
		// expression may have no usable PositionRange method yet.
		var arg parser.Expr = n
		pos := n.PosRange
		for _, parent := range slices.Backward(path) {
			switch p := parent.(type) {
			case *parser.ParenExpr:
				arg, pos = p, p.PosRange
			case *parser.StepInvariantExpr:
				arg = p
			case *parser.Call:
				if _, diagnosed := h[pos]; diagnosed && registered(p) && p.Func.ArgTypes[0] == ValueTypeGeometry && len(p.Args) > 0 && p.Args[0] == arg {
					h[pos] = true
				}
				return nil, nil
			default:
				return nil, nil
			}
		}
	case *parser.AggregateExpr, *parser.BinaryExpr, *parser.Call, *parser.MatrixSelector, *parser.ParenExpr, *parser.StepInvariantExpr, *parser.SubqueryExpr, *parser.UnaryExpr:
		if !reflect.ValueOf(n).IsNil() {
			return h, nil
		}
	}
	return nil, nil
}

func registered(c *parser.Call) bool {
	return c.Func == areaSignature || (c.Func != nil && geoFunctions[c.Func.Name] == c.Func)
}
