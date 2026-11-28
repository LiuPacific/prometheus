// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package expr

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/prometheus/prometheus/geo/plan"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/util/features"
)

func TestGeoParserIsolation(t *testing.T) {
	off := parser.NewParser(parser.Options{})
	on := NewParser(parser.Options{})
	for enabled, parserInstance := range map[bool]parser.Parser{false: off, true: on} {
		registry := features.NewRegistry()
		parserInstance.RegisterFeatures(registry)
		for name := range geoFunctions {
			value, present := registry.Get()[features.PromQLFunctions][name]
			require.Equal(t, enabled, present, name)
			require.Equal(t, enabled, value, name)
		}
	}
	for _, p := range []parser.Parser{off, on} {
		_, err := p.ParseExpr("sum(up)")
		require.NoError(t, err)
	}
	const input = "geo_count(geo_latest(vehicle_position, 2m)) > 0"
	_, err := on.ParseExpr(input)
	require.NoError(t, err)
	_, err = off.ParseExpr(input)
	require.ErrorContains(t, err, `unknown function with name "geo_latest"`)
	require.NotContains(t, parser.Functions, "geo_count")

	subset := map[string]*parser.Function{"abs": parser.Functions["abs"]}
	restricted := NewParser(parser.Options{Functions: subset})
	_, err = restricted.ParseExpr("abs(geo_count(geo_latest(v, 1m)))")
	require.NoError(t, err)
	_, err = restricted.ParseExpr("rate(up[5m])")
	require.ErrorContains(t, err, "unknown function")
	require.Len(t, subset, 1)
	custom := parser.NewParser(parser.Options{Functions: map[string]*parser.Function{
		"geo_count": {Name: "geo_count", ArgTypes: []parser.ValueType{parser.ValueTypeScalar}, ReturnType: parser.ValueTypeVector},
	}})
	expr, err := custom.ParseExpr("geo_count(1)")
	require.NoError(t, err)
	require.False(t, IsGeoProjection(expr.(*parser.Call)))
	_, err = off.ParseExpr("geo_join(up, up)")
	require.ErrorContains(t, err, "unknown function")
}

func TestGeoCompile(t *testing.T) {
	p := NewParser(parser.Options{})
	q, err := p.ParseExpr(`geo_count_over_time(geo_attr_eq(geo_attr_ge(geo_bbox(
		geo_raw(fire_hotspots{region=~"forest.*"}[5m] @ 3 offset -1m),
		-10, 1, 3.5, 4, "OGC:CRS84"), "confidence", .9), "kind", ""))`)
	require.NoError(t, err)
	require.Equal(t, parser.ValueTypeVector, q.Type())
	compiled, err := CompileGeoPlan(q)
	require.NoError(t, err)
	require.True(t, compiled.History)
	require.EqualValues(t, 300000, compiled.Window)
	require.EqualValues(t, -60000, compiled.Offset)
	require.EqualValues(t, 3000, *compiled.Timestamp)
	require.Len(t, compiled.Matchers, 2)
	require.Equal(t, labels.MatchRegexp, compiled.Matchers[0].Type)
	require.Equal(t, []plan.Filter{
		{Op: "geo_bbox", Bounds: [4]float64{-10, 1, 3.5, 4}, CRS: "OGC:CRS84"},
		{Op: "geo_attr_ge", Field: "confidence", Number: .9},
		{Op: "geo_attr_eq", Field: "kind", Text: ""},
	}, compiled.Filters)

	q, err = p.ParseExpr(`(geo_latest((v @ end() offset 1s), (1.5)))`)
	require.NoError(t, err)
	require.Equal(t, ValueTypeGeometry, q.Type())
	compiled, err = CompileGeoPlan(&parser.StepInvariantExpr{Expr: q})
	require.NoError(t, err)
	require.False(t, compiled.History)
	require.True(t, compiled.AtEnd)
	require.EqualValues(t, 1500, compiled.Window)
	require.EqualValues(t, 1000, compiled.Offset)

	for query, window := range map[string]int64{
		"geo_latest(v, 0.0019)": 1,
		"geo_latest(v, 1.001)":  1001,
		"geo_raw(v[0.0015])":    2,
	} {
		expr, err := p.ParseExpr(query)
		require.NoError(t, err)
		q, err := CompileGeoPlan(expr)
		require.NoError(t, err)
		require.Equal(t, window, q.Window, query)
	}

	for _, valid := range []string{
		"sum by (region) (geo_count(geo_latest(v,10m)))",
		"avg_over_time(geo_count(geo_latest(v,10m))[30m:5m])",
		"geo_count(geo_latest(v,0)) and on (vehicle_id) temp",
		"geo_raw(v[(5m / 2)])",
	} {
		_, err := p.ParseExpr(valid)
		require.NoError(t, err, valid)
	}
}

func TestGeoTypeErrors(t *testing.T) {
	p := NewParser(parser.Options{})
	for _, tc := range []struct{ expr, problem string }{
		{"geo_latest(sum(v), 1m)", "direct instant selector"},
		{"geo_raw(v[3m:1m])", "direct range selector"},
		{"geo_count(geo_raw(v[1m]))", "requires instant geometry"},
		{`geo_count(geo_attr_eq(geo_raw(v[1m]), "x", "y"))`, "requires instant geometry"},
		{"geo_count_over_time(geo_latest(v,1m))", "requires a raw observation window"},
		{"sum(geo_raw(v[3m]))", "expected type instant vector"},
		{"geo_latest(v,1m) + 1", "only scalar and instant vector types"},
		{"geo_latest(v,-1)", "nonnegative"},
		{"geo_latest(v,1e200)", "duration"},
		{"geo_latest(v @ 1e16,1m)", "timestamp out of bounds"},
		{"geo_raw(v[1m] @ -1e16)", "timestamp out of bounds"},
		{"geo_latest(v,time())", "finite numeric literal"},
		{`geo_bbox(geo_latest(v,1m),0,0,NaN,1,"crs")`, "finite numeric literal"},
		{`geo_bbox(geo_latest(v,1m),0,2,1,1,"crs")`, "minY"},
		{`geo_attr_eq(geo_latest(v,1m),"","value")`, "name must not be empty"},
		{`geo_attr_ge(v,"x",3)`, "expected type geometry"},
	} {
		t.Run(tc.expr, func(t *testing.T) {
			_, err := p.ParseExpr(tc.expr)
			require.ErrorContains(t, err, tc.problem)
			var errs parser.ParseErrors
			require.ErrorAs(t, err, &errs)
			require.Equal(t, tc.expr, errs[0].Query)
			require.Positive(t, errs[0].PositionRange.End-errs[0].PositionRange.Start)
		})
	}
}

func TestGeoJoinAndFormatting(t *testing.T) {
	p := NewParser(parser.Options{})
	const query = `(geo_join(geo_attr_ge(geo_latest(positions @ end(),2m),"score",0), max by(fleet,vehicle) (temp) > 90, "vehicle","fleet"))`
	expr, err := p.ParseExpr(query)
	require.NoError(t, err)
	require.Equal(t, ValueTypeGeoJoin, expr.Type())
	require.ErrorContains(t, ValidateNumericRoot(expr), "requires the Geo query endpoint")
	for _, input := range []string{query, expr.Pretty(0), expr.String()} {
		e, err := p.ParseExpr(input)
		require.NoError(t, err)
		j, err := CompileGeoJoin(e)
		require.NoError(t, err)
		require.Equal(t, []string{"vehicle", "fleet"}, j.Keys)
		geometry, err := CompileGeoPlan(j.GeometryExpr)
		require.NoError(t, err)
		require.True(t, geometry.AtEnd)
		require.False(t, geometry.History)
		require.Len(t, geometry.Filters, 1)
		require.Equal(t, parser.ValueTypeVector, j.Metric.Type())
		require.NoError(t, ValidateNumericRoot(j.Metric))
		region := j.Metric.PositionRange()
		_, err = parser.NewParser(parser.Options{}).ParseExpr(input[region.Start:region.End])
		require.NoError(t, err)
	}
	for _, tc := range []struct{ query, msg string }{
		{`geo_join(geo_latest(x, 1), up)`, "at least 3"},
		{`geo_join(geo_latest(x, 1), up, "")`, "invalid business label"},
		{`geo_join(geo_latest(x, 1), up, "__name__")`, "invalid business label"},
		{`geo_join(geo_latest(x, 1), up, "id","id")`, "duplicate"},
		{`geo_join(geo_raw(x[1m]), up, "id")`, "requires instant geometry"},
		{`geo_join(geo_latest(x, 1), 1, "id")`, "expected type instant vector"},
		{`geo_join(geo_latest(x, 1), "up", "id")`, "expected type instant vector"},
		{`geo_join(geo_latest(x, 1), up[1m], "id")`, "expected type instant vector"},
		{`geo_join(geo_latest(x, 1), sum(up + geo_count(geo_latest(x,1))), "id")`, "only native PromQL"},
		{`geo_count(geo_join(geo_latest(x, 1), up, "id"))`, "expected type geometry"},
		{`geo_join(geo_latest(x, 1), up, "id") + 2`, "only scalar and instant vector"},
	} {
		_, err := p.ParseExpr(tc.query)
		require.ErrorContains(t, err, tc.msg, tc.query)
	}
}

func TestRuleParserPreservesNativeValidation(t *testing.T) {
	p := NewRuleParser(parser.Options{})
	for _, input := range []string{"up[5m]", "geo_temperature_celsius", "geo_count(geo_latest(fire, 10m)) > 3"} {
		_, err := p.ParseExpr(input)
		require.NoError(t, err, input)
	}
	for _, input := range []string{"geo_latest(fire, 10m)", "geo_join(geo_latest(fire, 10m),up,\"region\")", "geo_count(geo_latest(fire, 10m))[5m:]"} {
		_, err := p.ParseExpr(input)
		require.Error(t, err, input)
	}
	for _, input := range []string{"geo_temperature_celsius", `up{source="geo_count"}`, `"geo_latest"`} {
		ast, err := p.ParseExpr(input)
		require.NoError(t, err)
		require.False(t, HasGeo(ast), input)
	}
}
