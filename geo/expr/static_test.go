// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package expr_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/prometheus/prometheus/geo/expr"
	"github.com/prometheus/prometheus/promql/parser"
)

func TestStaticFunctionsAndIsolation(t *testing.T) {
	p := expr.NewParser(parser.Options{})
	rules := expr.NewRuleParser(parser.Options{})
	native := parser.NewParser(parser.Options{})
	for _, q := range []string{
		`static(devices{enabled="1"})`,
		`geo_static(us_states{state_code="OK"})`,
		`geo_contain(geo_tsdb(fire_hotspots),geo_static(us_states{state_code="OK"}))`,
		`geo_contain(geo_static(stations),geo_static(us_states))`,
		`geo_locate(temperature>35,geo_static(stations),"station_id")`,
		`geo_tsdb(location,0)`,
	} {
		t.Run(q, func(t *testing.T) {
			_, root, err := expr.Prepare(p, q, false)
			require.NoError(t, err)
			require.NotNil(t, root)
			_, err = native.ParseExpr(q)
			require.Error(t, err)
			_, err = rules.ParseExpr(q)
			require.ErrorContains(t, err, "spatial rule must return")
			_, _, err = expr.Prepare(p, q, true)
			require.ErrorContains(t, err, "mixed range")
		})
	}
	for _, q := range []string{
		`geo_count_by(geo_attr_ge(geo_tsdb(fire_hotspots,10m),"confidence",scalar(avg(confidence_threshold))),geo_static(us_states),"state_code") > on(state_code) static_value(static(state_limits),"limit","state_code")`,
		`sum by (fleet)(geo_count(geo_contain(geo_tsdb(cars),geo_static(parks))) * on(car_id) group_left(fleet) static_info(static(vehicles),"car_id","fleet"))`,
		`geo_count(geo_contain(geo_contain(geo_tsdb(pos{id=~"1,2",f="geo_contain(x,y)"}),0,0,1,0,1,1,0,0),geo_static(areas)))`,
		`geo_count(geo_contain # Inline comment
    (geo_tsdb(a,0), (geo_static(b{k="é,字",j="x"}))))`,
	} {
		ast, err := rules.ParseExpr(q)
		require.NoError(t, err, q)
		require.NotContains(t, ast.String(), "__geo_areas")
		_, err = rules.ParseExpr(ast.String())
		require.NoError(t, err)
	}
	for _, q := range []string{
		"geo(a)", "geo_latest(a,1m)", "static(sum(x))", "geo_static({id=\"x\"})",
		"sum(static(vehicles))", "geo_count(static(devices))", "static_info(static(a),\"__name__\")",
		"geo_count_by(geo_tsdb(x),geo_tsdb(y),\"id\")", "geo_contain(geo_tsdb(x),geo_tsdb(y))",
		`geo_count(geo_contain(geo_tsdb(x),geo_static(a))) + geo_count(__geo_areas(geo_tsdb(x),geo_static(a)))`,
		"geo_static(x offset 1m)", "geo_tsdb(a,1m,5m)", "geo_attr_eq(geo_static(a),\"x\",\"v\")",
	} {
		_, err := p.ParseExpr(q)
		require.Error(t, err, q)
	}
}

func TestStaticAreasWithUnquotedUTF8(t *testing.T) {
	p := expr.NewParser(parser.Options{EnableUnquotedUTF8Names: true})
	const input = `geo_contain(geo_attr_ge(geo_tsdb(野火.点{来源="卫星"}), "confidence", 0.9), geo_static(us_states{state_code="OK"}))`
	ast, root, err := expr.Prepare(p, input, false)
	require.NoError(t, err)
	require.Equal(t, "geo_contain", root.Op)
	require.Len(t, root.Inputs, 2)
	require.Contains(t, ast.String(), "野火.点")
	require.Equal(t, 0.9, *root.Inputs[0].Number)
}
