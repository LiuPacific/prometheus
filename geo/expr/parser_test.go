// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package expr_test

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/prometheus/prometheus/geo"
	"github.com/prometheus/prometheus/geo/expr"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/promql/parser/posrange"
	"github.com/prometheus/prometheus/util/features"
)

func TestGeoParserIsolation(t *testing.T) {
	off := parser.NewParser(parser.Options{})
	on := expr.NewParser(parser.Options{})
	for enabled, p := range map[bool]parser.Parser{false: off, true: on} {
		reg := features.NewRegistry()
		p.RegisterFeatures(reg)
		for _, name := range []string{"geo_tsdb", "geo_static", "static", "geo_count_by", "geo_locate", "geo_length", "geo_area", "geo_intersects", "static_value", "static_info", "geo_contain", "geo_count", "geo_point_value", "geo_select_by"} {
			value, present := reg.Get()[features.PromQLFunctions][name]
			require.Equal(t, enabled, present, name)
			require.Equal(t, enabled, value, name)
		}
	}
	subset := map[string]*parser.Function{"abs": parser.Functions["abs"]}
	restricted := expr.NewParser(parser.Options{Functions: subset})
	_, err := restricted.ParseExpr("abs(geo_count(geo_tsdb(v)))")
	require.NoError(t, err)
	require.Len(t, subset, 1)
	_, err = restricted.ParseExpr("rate(up[5m])")
	require.ErrorContains(t, err, "unknown function")
	_, err = off.ParseExpr("geo_tsdb(m)")
	require.ErrorContains(t, err, "unknown function")
	for _, q := range []string{"geo_join(geo_tsdb(x),up,\"id\")", "geo_raw(x[5m])", "geo_bbox(geo_tsdb(x),0,0,1,1,\"c\")", "geo_count_over_time(geo_tsdb(m))"} {
		_, err = on.ParseExpr(q)
		require.ErrorContains(t, err, "unknown function", q)
	}
	for _, q := range []string{"geo_temperature_celsius", "up{source=\"geo_count\"}", "\"geo_latest\"", "sum by (geo)(up)"} {
		_, plan, err := expr.Prepare(on, q, false)
		require.NoError(t, err)
		require.Nil(t, plan, q)
	}
}

func TestGeoCompile(t *testing.T) {
	p := expr.NewParser(parser.Options{})
	const q = "sum by (region)(geo_count(geo_attr_ge(geo_tsdb(fire{region=~\"forest.*\"}, 10m), \"confidence\", scalar(avg(rate(threshold[5m] offset 1m)))))) + on(region) temp"
	ast, err := p.ParseExpr(q)
	require.NoError(t, err)
	r, err := expr.Compile(q, ast, false)
	require.NoError(t, err)
	require.Equal(t, "native", r.Op)
	require.Len(t, r.Inputs, 1)
	require.Len(t, r.Sources, 1)
	count := r.Inputs[0]
	require.Same(t, count, r.Sources[0].Input)
	pos := r.Sources[0].AST.PositionRange()
	require.Equal(t, "geo_count(geo_attr_ge(geo_tsdb(fire{region=~\"forest.*\"}, 10m), \"confidence\", scalar(avg(rate(threshold[5m] offset 1m)))))", q[pos.Start:pos.End])
	require.Equal(t, "geo_count", count.Op)
	filter := count.Inputs[0]
	require.Equal(t, "geo_attr_ge", filter.Op)
	require.Equal(t, "confidence", filter.Field)
	read := filter.Inputs[0]
	require.Len(t, read.Matchers, 2)
	require.EqualValues(t, 600000, *read.MaxAgeMS)
	limit := filter.Inputs[1]
	require.Equal(t, "native", limit.Op)
	pos = limit.AST.PositionRange()
	require.Equal(t, "scalar(avg(rate(threshold[5m] offset 1m)))", q[pos.Start:pos.End])
	require.Empty(t, limit.Inputs)

	_, err = expr.Compile(q, ast, true)
	require.ErrorContains(t, err, "mixed range queries")
}

func TestGeometrySharing(t *testing.T) {
	const g = "geo_attr_eq(geo_contain(geo_tsdb(car_location), -1,-1,1,-1,1,1,-1,1,-1,-1), \"gear\", \"D\")"
	q := fmt.Sprintf("geo_select_by(%s, topk(5,geo_point_value(%s,\"speed\")),\"car_id\")", g, g)
	p := expr.NewParser(parser.Options{})
	ast, err := p.ParseExpr(q)
	require.NoError(t, err)
	r, err := expr.Compile(q, ast, false)
	require.NoError(t, err)
	require.Equal(t, "geo_select_by", r.Op)
	require.Equal(t, []string{"car_id"}, r.Keys)
	rank := r.Inputs[1]
	require.Equal(t, "native", rank.Op)
	speed := rank.Inputs[0]
	require.Equal(t, "geo_point_value", speed.Op)
	require.Same(t, r.Inputs[0], speed.Inputs[0])
	require.Equal(t, []float64{-1, -1, 1, -1, 1, 1, -1, 1, -1, -1}, r.Inputs[0].Inputs[0].Coordinates)

	q = "geo_count(geo_tsdb(a)) + geo_count(geo_tsdb(a))"
	ast, err = p.ParseExpr(q)
	require.NoError(t, err)
	r, err = expr.Compile(q, ast, false)
	require.NoError(t, err)
	require.Len(t, r.Inputs, 1)
	require.Len(t, r.Sources, 2)
	require.Same(t, r.Sources[0].Input, r.Sources[1].Input)
	require.NotEqual(t, r.Sources[0].AST.PositionRange(), r.Sources[1].AST.PositionRange())
}

func TestGeoValidation(t *testing.T) {
	p := expr.NewParser(parser.Options{EnableExperimentalFunctions: true})
	for _, tc := range []struct{ q, msg string }{
		{"geo_length(geo_static(zones))", "requires dynamic lines or areas"},
		{"geo_area(geo_contain(geo_tsdb(x),0,0,1,0,0,1,0,0))", "requires dynamic lines or areas"},
		{"geo_intersects(geo_tsdb(x),geo_tsdb(y))", "requires a static area layer"},
		{"geo_tsdb(sum(x))", "direct instant selector"},
		{"geo_tsdb(x @ end())", "time modifiers"},
		{"geo_tsdb(x offset 1m, 0)", "time modifiers"},
		{"geo_tsdb(x,-1)", "finite nonnegative duration"},
		{"geo_tsdb(x, time())", "duration literal"},
		{"sum_over_time(geo_count(geo_tsdb(x))[5m:1m])", "unsupported mixed"},
		{"info(geo_count(geo_tsdb(x)))", "unsupported mixed"},
		{"sum(geo_tsdb(x))", "expected type instant vector"},
		{"geo_contain(x, 0,0,1,0,2,0,0,0)", "use geo_tsdb(x)"},
		{"geo_contain(geo_tsdb(x),0,0,0)", "coordinate pairs"},
		{"geo_contain(geo_tsdb(x),0,0,1,0,0,1,1,1)", "closed polygon"},
		{"geo_contain(geo_tsdb(x),NaN,0,1,0,0,1,0,0)", "finite numeric literals"},
		{"geo_select_by(geo_tsdb(x),up)", "at least 3"},
		{"geo_select_by(geo_tsdb(x),up,\"__name__\")", "invalid business label"},
		{"geo_select_by(geo_tsdb(x),up,\"id\",\"id\")", "duplicate business label"},
		{"geo_attr_ge(geo_tsdb(x),\"f\",+Inf)", "threshold must be finite"},
		{"geo_point_value(geo_tsdb(x),\"\")", "nonempty string"},
	} {
		t.Run(tc.q, func(t *testing.T) {
			_, err := p.ParseExpr(tc.q)
			require.ErrorContains(t, err, tc.msg)
			var errs parser.ParseErrors
			require.ErrorAs(t, err, &errs)
			require.Equal(t, tc.q, errs[0].Query)
		})
	}
	rule := expr.NewRuleParser(parser.Options{})
	for _, q := range []string{"up[5m]", "geo_count(geo_tsdb(x)) > 3", "scalar(geo_count(geo_tsdb(x)))"} {
		_, err := rule.ParseExpr(q)
		require.NoError(t, err)
	}
	_, err := rule.ParseExpr("geo_tsdb(x)")
	require.ErrorContains(t, err, "spatial rule must return")
}

func TestShapeBinding(t *testing.T) {
	p := expr.NewParser(parser.Options{})
	for _, tc := range []struct {
		text  string
		kinds []string
		fail  string
	}{
		{"geo_length(geo_tsdb(x))", []string{"linestring", "multilinestring"}, ""},
		{"geo_area(geo_tsdb(x))", []string{"polygon", "multipolygon"}, ""},
		{"geo_intersects(geo_tsdb(x),geo_static(zones))", []string{"linestring", "polygon", "multilinestring", "multipolygon"}, ""},
		{"geo_length(geo_tsdb(x))", []string{"multilinestring", "polygon"}, "does not accept polygon"},
		{"geo_area(geo_tsdb(x))", []string{"polygon", "multilinestring"}, "does not accept multilinestring"},
		{"geo_intersects(geo_tsdb(x),geo_static(zones))", []string{"multipolygon", "multipoint"}, "requires lines or areas"},
		{"geo_count(geo_tsdb(x))", []string{"point", "linestring"}, "vertices as points"},
		{"geo_attr_eq(geo_tsdb(x),\"tag\",\"a\")", []string{"polygon"}, "vertices as points"},
		{"geo_count_by(geo_tsdb(x),geo_static(zones),\"name\")", []string{"multipolygon"}, "vertices as points"},
	} {
		t.Run(tc.text, func(t *testing.T) {
			_, root, err := expr.Prepare(p, tc.text, false)
			require.NoError(t, err)
			err = expr.Bind(root, func(_ []*labels.Matcher, _ *int64) (map[string]geo.MetricSchema, error) {
				schemas := make(map[string]geo.MetricSchema)
				for _, kind := range tc.kinds {
					schemas[kind] = geo.MetricSchema{Geometry: kind, DefaultCRS: "EPSG:5070"}
				}
				return schemas, nil
			})
			if tc.fail == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.fail)
				var errs parser.ParseErrors
				require.ErrorAs(t, err, &errs)
				require.Equal(t, tc.text, errs[0].Query)
			}
		})
	}
}

func TestBindChecksDeclarationsOncePerSource(t *testing.T) {
	p := expr.NewParser(parser.Options{})
	const q = "geo_count(geo_tsdb(x)) + geo_point_value(geo_tsdb(x),\"speed\")"
	ast, err := p.ParseExpr(q)
	require.NoError(t, err)
	r, err := expr.Compile(q, ast, false)
	require.NoError(t, err)
	reads := 0
	s := geo.MetricSchema{Geometry: "point", PointAttributes: map[string]string{"speed": "float64"}}
	bind := func(_ []*labels.Matcher, _ *int64) (map[string]geo.MetricSchema, error) {
		reads++
		return map[string]geo.MetricSchema{"x": s}, nil
	}
	require.NoError(t, expr.Bind(r, bind))
	require.Equal(t, 1, reads)
	s.Geometry = "multipoint"
	require.ErrorContains(t, expr.Bind(r, bind), "requires Point")
	s.Geometry = "point"
	s.PointAttributes = map[string]string{"speed": "string"}
	require.ErrorContains(t, expr.Bind(r, bind), "float64 point attribute")
}

type countingParser struct {
	parser.Parser
	calls int
}

func (p *countingParser) ParseExpr(text string) (parser.Expr, error) {
	p.calls++
	return p.Parser.ParseExpr(text)
}

func TestPrepareCallsTheSuppliedParser(t *testing.T) {
	p := &countingParser{Parser: expr.NewParser(parser.Options{})}
	for _, tc := range []struct {
		q           string
		ranged, geo bool
	}{
		{"avg(rate(up[1m]))", true, false},
		{"geo_count(geo_tsdb(car))", false, true},
	} {
		before := p.calls
		ast, root, err := expr.Prepare(p, tc.q, tc.ranged)
		require.NoError(t, err)
		require.Equal(t, before+1, p.calls)
		require.NotNil(t, ast)
		require.Equal(t, tc.geo, root != nil)
	}

	q := `geo_count(a{label="几何"}) + geo_count(b)`
	_, _, err := expr.Prepare(p, q, false)
	var errs parser.ParseErrors
	require.ErrorAs(t, err, &errs)
	require.Len(t, errs, 2)
	for i, arg := range []string{`a{label="几何"}`, "b"} {
		pos := errs[i].PositionRange
		require.Equal(t, arg, q[pos.Start:pos.End])
		require.Equal(t, 1, strings.Count(errs[i].Error(), "use geo_tsdb("))
		require.Contains(t, errs[i].Error(), "geo_tsdb("+arg+")")
	}
	_, _, err = expr.Prepare(p, "geo_count(sum(a))", false)
	require.Error(t, err)
	require.NotContains(t, err.Error(), "use geo_tsdb(")
}

func TestGeoStageIdentityUsesMatcherSemantics(t *testing.T) {
	p := expr.NewParser(parser.Options{})
	q := `geo_count(geo_tsdb(car{fleet="west", tag=~"a|b"})) + geo_count(geo_tsdb({tag=~"a|b", __name__="car", fleet="west"}))`
	_, r, err := expr.Prepare(p, q, false)
	require.NoError(t, err)
	require.Len(t, r.Sources, 2)
	require.Len(t, r.Inputs, 1)
	// The second source location must survive when the producing node is shared.
	require.NotEqual(t, r.Sources[0].AST.PositionRange(), r.Sources[1].AST.PositionRange())
	require.Same(t, r.Sources[0].Input, r.Sources[1].Input)

	for _, distinct := range []string{
		`geo_count(geo_tsdb(car{tag="x,y"})) + geo_count(geo_tsdb(car{tag="x",y="y"}))`,
		`geo_count(geo_tsdb(car)) + geo_count(geo_tsdb(car,0))`,
		`geo_count(geo_attr_ge(geo_tsdb(car),"confidence",1)) + geo_count(geo_attr_ge(geo_tsdb(car),"confidence",1.001))`,
	} {
		_, r, err = expr.Prepare(p, distinct, false)
		require.NoError(t, err)
		require.Len(t, r.Inputs, 2)
		require.NotSame(t, r.Inputs[0], r.Inputs[1])
	}
}

// Benchmark the planner on A8-style shared geometry inside a single native
// stage. Parsing happens outside the timed section.
func BenchmarkCompileSharedGeoBoundaries(b *testing.B) {
	const project = `geo_point_value(geo_attr_eq(geo_tsdb(car_location{fleet="west"}),"gear","D"),"speed")`
	for _, count := range []int{8, 64, 256} {
		q := strings.Repeat(project+" + ", count-1) + project
		ast, err := expr.NewParser(parser.Options{}).ParseExpr(q)
		require.NoError(b, err)
		b.Run(strconv.Itoa(count), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				n, err := expr.Compile(q, ast, false)
				if err != nil || len(n.Inputs) != 1 || len(n.Sources) != count {
					b.Fatalf("unexpected plan for %d boundaries: %v", count, err)
				}
			}
		})
	}
}

type partialParser struct {
	parser.Parser
	ast parser.Expr
	err error
}

func (p partialParser) ParseExpr(string) (parser.Expr, error) { return p.ast, p.err }

func TestGeometryHintOnPartialTree(t *testing.T) {
	const q = "geo_count(x)"
	p := expr.NewParser(parser.Options{})
	// Retain the registered function pointer from a real Geo signature.
	valid, err := p.ParseExpr("geo_count(geo_tsdb(x))")
	require.NoError(t, err)
	f := valid.(*parser.Call).Func
	type unknownExpr struct{ parser.Expr }
	pos := posrange.PositionRange{Start: 10, End: 11}
	msg := errors.New("expected type geometry in call to function \"geo_count\", got instant vector")
	tree := &parser.Call{Args: parser.Expressions{
		&parser.DurationExpr{},
		unknownExpr{},
		nil, (*parser.BinaryExpr)(nil), (*parser.ParenExpr)(nil),
		&parser.Call{Func: f, Args: parser.Expressions{&parser.BinaryExpr{}}},
		&parser.Call{Func: f, Args: parser.Expressions{(*parser.VectorSelector)(nil)}},
		&parser.Call{Func: f, Args: parser.Expressions{&parser.VectorSelector{Name: "x", PosRange: pos}}},
	}}
	out := parser.ParseErrors{
		{Query: q, PositionRange: pos, Err: msg},
		{Query: q, PositionRange: posrange.PositionRange{Start: 10, End: 100}, Err: msg},
	}
	_, plan, err := expr.Prepare(partialParser{ast: tree, err: out}, q, false)
	require.Nil(t, plan)
	require.ErrorContains(t, err, "use geo_tsdb(x)")
	require.Equal(t, msg, out[1].Err)
}

func TestPrepareNativeDurations(t *testing.T) {
	p := expr.NewParser(parser.Options{EnableExperimentalFunctions: true})
	for _, tc := range []struct {
		q      string
		ranged bool
	}{
		{"rate(up[min_of(1m,2m)])", false},
		{"avg_over_time(up[range():step()] offset -step())", true},
	} {
		_, plan, err := expr.Prepare(p, tc.q, tc.ranged)
		require.NoError(t, err)
		require.Nil(t, plan)
	}
	_, _, err := expr.Prepare(p, "sum(rate(up[min_of(1m,2m)])) + geo_count(x)", false)
	require.ErrorContains(t, err, "use geo_tsdb(x)")
}
