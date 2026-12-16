// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package expr

import (
	"fmt"
	"maps"
	"slices"

	"github.com/prometheus/prometheus/geo"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql/parser"
)

type declarations struct {
	metrics map[string]geo.MetricSchema
	names   []string
}

// Bind validates Geo selectors and member operations against one request's
// schema snapshot, including metrics that have not produced any samples yet.
// The callback examines declarations without opening a storage reader.
func Bind(root *Node, bind func([]*labels.Matcher, *int64) (map[string]geo.MetricSchema, error)) error {
	seen := map[*Node]declarations{}
	var walk func(*Node) error
	walk = func(n *Node) error {
		if _, ok := seen[n]; ok {
			return nil
		}
		for _, input := range n.Inputs {
			if err := walk(input); err != nil {
				return err
			}
		}
		var schemas declarations
		var err error
		switch n.Op {
		case "native", "static", "geo_static", "static_value", "static_info", "geo_locate":
		case "geo_tsdb":
			schemas.metrics, err = bind(n.Matchers, n.MaxAgeMS)
			schemas.names = slices.Sorted(maps.Keys(schemas.metrics))
		default:
			schemas = seen[n.Inputs[0]]
			err = n.checkFields(schemas)
		}
		if err != nil {
			pos := n.AST.PositionRange()
			if call, ok := n.AST.(*parser.Call); ok && n.Field != "" {
				pos = call.Args[1].PositionRange()
			}
			return parser.ParseErrors{{Query: n.query, PositionRange: pos, Err: err}}
		}
		seen[n] = schemas
		return nil
	}
	return walk(root)
}

func (n *Node) checkFields(schemas declarations) error {
	var crs string
	for _, name := range schemas.names {
		s := schemas.metrics[name]
		if err := s.CheckGeometryOperation(n.Op); err != nil {
			return fmt.Errorf("metric %q: %w", name, err)
		}
		switch n.Op {
		case "geo_contain", "geo_count_by":
			if s.DefaultCRS == "" {
				return fmt.Errorf("geo_contain requires a declared CRS for metric %q", name)
			}
			if crs != "" && crs != s.DefaultCRS {
				return fmt.Errorf("geo_contain cannot use metric %q with CRS %q together with %q", name, s.DefaultCRS, crs)
			}
			crs = s.DefaultCRS
		case "geo_point_value", "geo_attr_eq", "geo_attr_ge":
			if n.Op == "geo_point_value" && s.Geometry != "point" {
				return fmt.Errorf("geo_point_value requires Point geometry, metric %q declares %s", name, s.Geometry)
			}
			want := "float64"
			if n.Op == "geo_attr_eq" {
				want = "string"
			}
			if s.PointAttributes[n.Field] != want {
				return fmt.Errorf("%s requires a %s point attribute %q on metric %q", n.Op, want, n.Field, name)
			}
		}
	}
	return nil
}
