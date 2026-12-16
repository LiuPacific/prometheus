// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

// Package expr compiles GeoPromQL expressions into a request-local graph.
package expr

import (
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/prometheus/common/model"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/schema"
)

// ValueTypeGeometry is the static type of observations and static features.
const ValueTypeGeometry parser.ValueType = "geometry"

// ValueTypeTable represents a static row set, never a PromQL vector.
const ValueTypeTable parser.ValueType = "table"

// Node represents either a maximal native subtree or one operation on typed Geo
// operands. Equal deterministic Geo inputs within a request share a node.
type Node struct {
	Op      string
	AST     parser.Expr
	Inputs  []*Node
	Sources []Source

	// Features distinguishes static features (also after geo_locate or
	// containment) from timestamped observations of the same geometry type.
	Features bool
	// KeepValues tells a native vector stage to retain values for geo_locate.
	KeepValues  bool
	Matchers    []*labels.Matcher
	MaxAgeMS    *int64
	Coordinates []float64
	Field, Text string
	Number      *float64
	Keys        []string

	query string
}

// Source binds one occurrence of a Geo projection in a native subtree to its
// producing node. Two occurrences can have different positions and one input.
type Source struct {
	AST   parser.Expr
	Input *Node
}

type compiler struct {
	query  string
	ranged bool
	shared map[geoKey]*Node
}

// Geo operations are shared by their typed inputs and literal arguments.
// Native stages retain distinct identities, including independent storage reads.
type geoKey struct {
	op, field, text, sequence string
	left, right               *Node
	number                    uint64
}

// Compile partitions a validated AST and checks the supported time domains.
// The caller keeps its original AST unmodified throughout execution.
func Compile(text string, root parser.Expr, ranged bool) (*Node, error) {
	c := compiler{query: text, ranged: ranged}
	return c.build(root)
}

func (c *compiler) invalid(e parser.Expr, format string, args ...any) error {
	return parser.ParseErrors{{PositionRange: e.PositionRange(), Query: c.query, Err: fmt.Errorf(format, args...)}}
}

func (c *compiler) build(e parser.Expr) (*Node, error) {
	if call, ok := unwrap(e).(*parser.Call); ok && registered(call) {
		return c.geo(call)
	}
	out := &Node{Op: "native", AST: e, query: c.query}
	// Stop at each Geo boundary: its arguments belong to another stage.
	seen := map[*Node]bool{}
	var visit func(parser.Expr, parser.Expr) error
	visit = func(child, unsupported parser.Expr) error {
		switch n := child.(type) {
		case *parser.SubqueryExpr:
			unsupported = n
		case *parser.Call:
			if registered(n) {
				if unsupported != nil {
					return c.invalid(unsupported, "unsupported mixed expression: Geo results cannot be used inside a subquery or info()")
				}
				input, err := c.geo(n)
				if err != nil {
					return err
				}
				out.Sources = append(out.Sources, Source{AST: n, Input: input})
				if !seen[input] {
					seen[input] = true
					out.Inputs = append(out.Inputs, input)
				}
				return nil
			}
			if n.Func.Name == "info" {
				unsupported = n
			}
		case *parser.DurationExpr:
			// Duration expressions have no Geo operands.
			return nil
		}
		for n := range parser.ChildrenIter(child) {
			if err := visit(n.(parser.Expr), unsupported); err != nil {
				return err
			}
		}
		return nil
	}
	if err := visit(e, nil); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *compiler) geo(call *parser.Call) (*Node, error) {
	n := &Node{Op: call.Func.Name, AST: call, query: c.query}
	if c.ranged {
		return nil, c.invalid(call, "mixed range queries are not supported")
	}
	switch n.Op {
	case "geo_tsdb", "static", "geo_static":
		vs, ok := unwrap(call.Args[0]).(*parser.VectorSelector)
		if !ok {
			return nil, c.invalid(call.Args[0], "%s requires a direct instant selector", n.Op)
		}
		if vs.Timestamp != nil || vs.StartOrEnd != 0 || vs.OriginalOffset != 0 || vs.OriginalOffsetExpr != nil || vs.Anchored || vs.Smoothed {
			return nil, c.invalid(vs, "time modifiers on Geo selectors are not supported")
		}
		n.Matchers = vs.LabelMatchers
		if n.Op != "geo_tsdb" {
			if vs.Name == "" {
				return nil, c.invalid(vs, "static requires a named table or layer selector")
			}
			n.Text = vs.Name
			n.Features = n.Op == "geo_static"
		} else if len(call.Args) == 2 {
			age, ok := number(call.Args[1])
			ms := math.Floor(math.Round(age*float64(time.Second)) / float64(time.Millisecond))
			if !ok || !(age >= 0 && ms < float64(math.MaxInt64)) {
				return nil, c.invalid(call.Args[1], "geo_tsdb freshness requires a finite nonnegative duration literal within the millisecond range")
			}
			t := int64(ms)
			n.MaxAgeMS = &t
		}
	default:
		arg, err := c.build(call.Args[0])
		if err != nil {
			return nil, err
		}
		n.Inputs = []*Node{arg}
		switch n.Op {
		case "static_value", "static_info":
			start := 1
			if n.Op == "static_value" {
				field, ok := stringLiteral(call.Args[1])
				if !ok || field == "" {
					return nil, c.invalid(call.Args[1], "static_value requires a numeric field name")
				}
				n.Field = field
				start++
			}
			if err := c.keys(n, call.Args[start:]); err != nil {
				return nil, err
			}
		case "geo_length", "geo_area", "geo_intersects":
			if arg.Op != "geo_tsdb" && arg.Op != "geo_select_by" {
				return nil, c.invalid(call.Args[0], "%s requires dynamic lines or areas from geo_tsdb or geo_select_by", n.Op)
			}
			if n.Op == "geo_intersects" {
				layer, err := c.build(call.Args[1])
				if err != nil {
					return nil, err
				}
				if layer.Op != "geo_static" {
					return nil, c.invalid(call.Args[1], "geo_intersects requires a static area layer")
				}
				n.Inputs = append(n.Inputs, layer)
			}
		case "geo_locate", "geo_count_by":
			layer, err := c.build(call.Args[1])
			if err != nil {
				return nil, err
			}
			if layer.Op != "geo_static" {
				return nil, c.invalid(call.Args[1], "%s requires a static layer", n.Op)
			}
			n.Inputs = append(n.Inputs, layer)
			if err := c.keys(n, call.Args[2:]); err != nil {
				return nil, err
			}
			n.Features = n.Op == "geo_locate"
			if n.Features && arg.Op == "native" {
				arg.KeepValues = true
			}
		case "geo_contain":
			n.Features = arg.Features
			if call.Func == areaSignature {
				// Never accept the private dispatch token as a public function.
				if pos := int(call.PositionRange().Start); pos < 0 || pos > len(c.query) || !strings.HasPrefix(c.query[pos:], n.Op) {
					return nil, c.invalid(call, "unknown function %q", areaCall)
				}
				layer, err := c.build(call.Args[1])
				if err != nil {
					return nil, err
				}
				if layer.Op != "geo_static" {
					return nil, c.invalid(call.Args[1], "geo_contain requires a static area layer")
				}
				n.Inputs = append(n.Inputs, layer)
				break
			}
			if arg.Features {
				return nil, c.invalid(call.Args[0], "static points require a static area layer")
			}
			if (len(call.Args)-1)%2 != 0 || len(call.Args) < 9 {
				return nil, c.invalid(call, "geo_contain requires at least four coordinate pairs defining a closed polygon")
			}
			for _, item := range call.Args[1:] {
				val, ok := number(item)
				if !ok || math.IsNaN(val) || math.IsInf(val, 0) {
					return nil, c.invalid(item, "polygon coordinates must be finite numeric literals")
				}
				n.Coordinates = append(n.Coordinates, val)
			}
			last := len(n.Coordinates) - 2
			if !slices.Equal(n.Coordinates[:2], n.Coordinates[last:]) {
				return nil, c.invalid(call.Args[len(call.Args)-2], "geo_contain requires a closed polygon")
			}
		case "geo_select_by":
			keys, err := c.build(call.Args[1])
			if err != nil {
				return nil, err
			}
			n.Inputs = append(n.Inputs, keys)
			if arg.Features {
				return nil, c.invalid(call.Args[0], "geo_select_by requires observations")
			}
			if err := c.keys(n, call.Args[2:]); err != nil {
				return nil, err
			}
		case "geo_point_value", "geo_attr_ge", "geo_attr_eq":
			if arg.Features && n.Op != "geo_point_value" {
				return nil, c.invalid(call.Args[0], "use field matchers in the static selector")
			}
			field, ok := stringLiteral(call.Args[1])
			if !ok || field == "" {
				return nil, c.invalid(call.Args[1], "Geo attribute name must be a nonempty string literal")
			}
			n.Field = field
			switch n.Op {
			case "geo_attr_eq":
				n.Text, ok = stringLiteral(call.Args[2])
				if !ok {
					return nil, c.invalid(call.Args[2], "geo_attr_eq requires a string literal")
				}
			case "geo_attr_ge":
				threshold := call.Args[2]
				if val, ok := number(threshold); ok {
					if math.IsNaN(val) || math.IsInf(val, 0) {
						return nil, c.invalid(threshold, "geo_attr_ge threshold must be finite")
					}
					n.Number = &val
				} else {
					scalar, err := c.build(threshold)
					if err != nil {
						return nil, err
					}
					n.Inputs = append(n.Inputs, scalar)
				}
			}
		}
	}
	key := n.shareKey()
	if previous := c.shared[key]; previous != nil {
		return previous, nil
	}
	if c.shared == nil {
		c.shared = make(map[geoKey]*Node)
	}
	c.shared[key] = n
	return n, nil
}

func (c *compiler) keys(n *Node, args parser.Expressions) error {
	seen := make(map[string]bool)
	for _, a := range args {
		key, ok := stringLiteral(a)
		if !ok || !model.UTF8Validation.IsValidLabelName(key) || schema.IsMetadataLabel(key) {
			return c.invalid(a, "invalid business label key")
		}
		if seen[key] {
			return c.invalid(a, "duplicate business label key %q", key)
		}
		seen[key] = true
		n.Keys = append(n.Keys, key)
	}
	return nil
}

// Keys describe the evaluated operators, independent of source spelling or
// selector matcher order. Length-prefixed strings also handle arbitrary UTF-8
// names, including NULs and delimiter characters inside a label value.
func (n *Node) shareKey() geoKey {
	k := geoKey{op: n.Op, field: n.Field, text: n.Text}
	if len(n.Inputs) > 0 {
		k.left = n.Inputs[0]
	}
	if len(n.Inputs) > 1 {
		k.right = n.Inputs[1]
	}
	if n.MaxAgeMS != nil {
		// Reserve zero for the configured age. An explicit zero is distinct.
		k.number = uint64(*n.MaxAgeMS) + 1
	}
	if n.Number != nil {
		k.number = math.Float64bits(*n.Number)
	}
	var b []byte
	put := func(s string) { b = binary.AppendUvarint(b, uint64(len(s))); b = append(b, s...) }
	if len(n.Matchers) > 0 {
		parts := make([]string, len(n.Matchers))
		for i, m := range n.Matchers {
			parts[i] = m.String()
		}
		slices.Sort(parts)
		for _, part := range parts {
			put(part)
		}
	}
	for _, x := range n.Coordinates {
		b = binary.LittleEndian.AppendUint64(b, math.Float64bits(x))
	}
	for _, key := range n.Keys {
		put(key)
	}
	k.sequence = string(b)
	return k
}

func unwrap(e parser.Expr) parser.Expr {
	for {
		switch n := e.(type) {
		case *parser.ParenExpr:
			e = n.Expr
		case *parser.StepInvariantExpr:
			e = n.Expr
		default:
			return e
		}
	}
}

func number(e parser.Expr) (float64, bool) {
	switch n := unwrap(e).(type) {
	case *parser.NumberLiteral:
		return n.Val, true
	case *parser.UnaryExpr:
		v, ok := number(n.Expr)
		if n.Op == parser.SUB {
			v = -v
		}
		return v, ok
	default:
		return 0, false
	}
}

func stringLiteral(e parser.Expr) (string, bool) {
	s, ok := unwrap(e).(*parser.StringLiteral)
	if !ok {
		return "", false
	}
	return s.Val, true
}
