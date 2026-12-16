// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package queryservice

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"slices"

	"github.com/prometheus/prometheus/geo"
	"github.com/prometheus/prometheus/geo/catalog"
	"github.com/prometheus/prometheus/geo/expr"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
)

// StaticResult describes a table or feature collection. Its rows borrow the
// immutable catalog held by this query. Static data has no observation time.
type StaticResult struct {
	ResultType string            `json:"resultType"`
	Dataset    string            `json:"dataset"`
	Version    string            `json:"version"`
	Key        string            `json:"key"`
	Fields     map[string]string `json:"fields"`
	CRS        string            `json:"crs,omitempty"`
	Result     []StaticRow       `json:"result"`

	source  *catalog.Dataset
	areas   *catalog.Areas
	located bool
}

// StaticRow retains the table fields and, for a located sample, its value.
type StaticRow struct {
	*catalog.Row
	Value *float64 `json:"value,omitempty"`
	index int
}

func staticStage(n *expr.Node) bool {
	switch n.Op {
	case "static", "static_value", "static_info":
		return true
	case "geo_count", "geo_point_value", "geo_count_by":
		return n.Inputs[0].Features
	default:
		return n.Features
	}
}

func (e *execution) static(ctx context.Context, n *expr.Node) (*stageValue, error) {
	switch n.Op {
	case "static", "geo_static":
		return e.selectStatic(ctx, n)
	case "geo_locate":
		return e.locate(ctx, n)
	case "geo_contain", "geo_count_by":
		return e.staticPoints(ctx, n)
	default:
		return e.staticVector(ctx, n)
	}
}

func (e *execution) newRows(name string, d *catalog.Dataset, located bool) *stageValue {
	kind := "table"
	if d.Geometry != "" {
		kind = "features"
	}
	return &stageValue{static: &StaticResult{
		ResultType: kind, Dataset: name, Version: e.staticVersion, Fields: d.Fields, Key: d.Key, CRS: d.CRS,
		source: d, located: located, Result: []StaticRow{},
	}}
}

// addRow accounts for the growing reference slice. Charge serialization only
// for a final collection, never for a polygon used as a filter.
func (e *execution) addRow(n *expr.Node, v *stageValue, r StaticRow) error {
	size := 80
	if n == e.root {
		if err := e.query.StaticRows(1, true); err != nil {
			return err
		}
		size += r.Size()
	}
	if err := e.query.ReserveBytes(size); err != nil {
		return err
	}
	v.bytes += size
	v.static.Result = append(v.static.Result, r)
	return nil
}

func (e *execution) selectStatic(ctx context.Context, n *expr.Node) (_ *stageValue, retErr error) {
	snap := e.query.Catalog()
	d, err := snap.Lookup(n.Text, n.Features)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrBadData, err)
	}
	e.staticVersion = snap.Version
	begin, end := 0, len(d.Rows)
	for _, m := range n.Matchers {
		if m.Name == labels.MetricName {
			continue
		}
		if _, ok := d.Fields[m.Name]; !ok {
			return nil, fmt.Errorf("%w: undeclared field %q in %q", ErrBadData, m.Name, n.Text)
		}
		if m.Name == d.Key && m.Type == labels.MatchEqual {
			i, ok := d.Index(m.Value)
			if !ok {
				begin, end = 0, 0
			} else {
				begin, end = i, i+1
			}
		}
	}
	if err := e.query.StaticRows(end-begin, false); err != nil {
		return nil, err
	}
	work := e.query.StaticWork(ctx)
	out := e.newRows(n.Text, d, false)
	defer func() {
		if retErr != nil {
			e.release(out)
		}
	}()
rows:
	for i := begin; i < end; i++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		row := &d.Rows[i]
		for _, m := range n.Matchers {
			if m.Name == labels.MetricName {
				continue
			}
			if err := work(1); err != nil {
				return nil, err
			}
			val := row.Fields[m.Name]
			// SQL NULL is distinct from the empty string for all matcher forms.
			if val == nil || !m.Matches(catalog.Text(val)) {
				continue rows
			}
		}
		if err := e.addRow(n, out, StaticRow{Row: row, index: i}); err != nil {
			return nil, err
		}
	}
	if d.Type == "area" && n != e.root && len(out.static.Result) > 0 {
		var ids []int
		if len(out.static.Result) != len(d.Rows) {
			size := 48 * len(out.static.Result)
			if err := e.query.ReserveBytes(size); err != nil {
				return nil, err
			}
			out.bytes += size
			ids = make([]int, len(out.static.Result))
			for i, r := range out.static.Result {
				ids[i] = r.index
			}
		}
		out.static.areas, err = d.SelectAreas(ids)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", geo.ErrQuery, err)
		}
	}
	return out, nil
}

func (r *StaticResult) areaFilter() (*catalog.Areas, error) {
	if r.source.Type != "area" {
		return nil, fmt.Errorf("%w: %q must be an area layer", ErrBadData, r.Dataset)
	}
	if len(r.Result) == 0 {
		return nil, fmt.Errorf("%w: no areas selected from %q", geo.ErrQuery, r.Dataset)
	}
	return r.areas, nil
}

func (e *execution) locate(ctx context.Context, n *expr.Node) (_ *stageValue, retErr error) {
	points := e.values[n.Inputs[1]].static
	key := n.Keys[0]
	if points.source.Type != "point" || key != points.Key {
		return nil, fmt.Errorf("%w: geo_locate needs a point layer and its declared key %q", ErrBadData, points.Key)
	}
	vec := e.values[n.Inputs[0]].number.(promql.Vector)
	if err := e.query.StaticRows(len(vec), false); err != nil {
		return nil, err
	}
	size := len(vec) * 32
	if err := e.query.ReserveBytes(size); err != nil {
		return nil, err
	}
	defer e.query.ReleaseBytes(size)
	out := e.newRows(points.Dataset, points.source, true)
	defer func() {
		if retErr != nil {
			e.release(out)
		}
	}()
	seen := make(map[int]bool, len(vec))
	for _, s := range vec {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if math.IsInf(s.F, 0) || math.IsNaN(s.F) {
			return nil, fmt.Errorf("%w: geo_locate requires a finite float at %s", geo.ErrQuery, s.Metric)
		}
		k := s.Metric.Get(key)
		if k == "" {
			return nil, fmt.Errorf("%w: missing key %q at %s", geo.ErrQuery, key, s.Metric)
		}
		// A direct selector is in source order even after applying matchers.
		i, ok := points.source.Index(k)
		j, selected := slices.BinarySearchFunc(points.Result, i, func(r StaticRow, id int) int { return cmp.Compare(r.index, id) })
		if !ok || !selected {
			return nil, fmt.Errorf("%w: no selected point for %s=%q in %q", geo.ErrQuery, key, k, points.Dataset)
		}
		if seen[i] {
			return nil, fmt.Errorf("%w: multiple samples for %s=%q", geo.ErrQuery, key, k)
		}
		seen[i] = true
		row := points.Result[j]
		value := s.F
		row.Value = &value
		if err := e.addRow(n, out, row); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (e *execution) staticPoints(ctx context.Context, n *expr.Node) (_ *stageValue, retErr error) {
	points := e.values[n.Inputs[0]].static
	areas, err := e.values[n.Inputs[1]].static.areaFilter()
	if err != nil {
		return nil, err
	}
	if points.source.Type != "point" || points.CRS != areas.Layer.CRS {
		return nil, fmt.Errorf("%w: expected a point layer in CRS %q, got %s in %q", ErrBadData, areas.Layer.CRS, points.source.Type, points.CRS)
	}
	if n.Op == "geo_count_by" {
		c, err := e.query.NewRegionCounts(ctx, areas, n.Keys[0])
		if err != nil {
			return nil, err
		}
		defer c.Close()
		for _, r := range points.Result {
			p := r.Geometry.Coordinates.(catalog.XY)
			if err := c.Point(p[0], p[1]); err != nil {
				return nil, err
			}
		}
		return e.regions(c, false)
	}
	work := e.query.StaticWork(ctx)
	out := e.newRows(points.Dataset, points.source, points.located)
	defer func() {
		if retErr != nil {
			e.release(out)
		}
	}()
	for _, r := range points.Result {
		match, err := areas.Contains(r.Geometry.Coordinates.(catalog.XY), work)
		if err != nil {
			return nil, err
		}
		if match {
			if err := e.addRow(n, out, r); err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}

func (e *execution) staticVector(ctx context.Context, n *expr.Node) (_ *stageValue, retErr error) {
	rows := e.values[n.Inputs[0]].static
	keys := n.Keys
	if n.Inputs[0].Features {
		keys = []string{rows.Key}
		if n.Op == "geo_point_value" && rows.source.Type != "point" {
			return nil, fmt.Errorf("%w: geo_point_value requires a point layer", ErrBadData)
		}
	}
	if keys[0] != rows.Key {
		return nil, fmt.Errorf("%w: first label must be the declared key %q", ErrBadData, rows.Key)
	}
	for _, key := range keys {
		if typ := rows.Fields[key]; typ != "string" && typ != "int64" {
			return nil, fmt.Errorf("%w: label %q must be a declared string or int64", ErrBadData, key)
		}
	}
	locatedValue := rows.located && n.Field == "value"
	if n.Field != "" && !locatedValue {
		if typ := rows.Fields[n.Field]; typ != "float64" && typ != "int64" {
			return nil, fmt.Errorf("%w: field %q must be a declared number", ErrBadData, n.Field)
		}
	}
	count := len(rows.Result)
	if err := e.query.StaticRows(count, true); err != nil {
		return nil, err
	}
	size := count * (80 + len(keys)*48)
	if err := e.reserve(count, size); err != nil {
		return nil, err
	}
	out := &stageValue{bytes: size, samples: count}
	defer func() {
		if retErr != nil {
			e.release(out)
		}
	}()
	vec := make(promql.Vector, count)
	pairs := make([]string, 2*len(keys))
	for i, r := range rows.Result {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		bytes := 0
		for j, key := range keys {
			val := catalog.Text(r.Fields[key])
			if val == "" {
				return nil, fmt.Errorf("%w: missing or empty label %q for %s=%q", geo.ErrQuery, key, rows.Key, catalog.Text(r.Fields[rows.Key]))
			}
			pairs[j*2], pairs[j*2+1] = key, val
			bytes += len(key) + len(val)
		}
		if err := e.query.ReserveBytes(bytes); err != nil {
			return nil, err
		}
		out.bytes += bytes
		x := 1.0
		if locatedValue {
			x = *r.Value
		} else if n.Field != "" {
			switch v := r.Fields[n.Field].(type) {
			case float64:
				x = v
			case int64:
				x = float64(v)
			default:
				return nil, fmt.Errorf("%w: NULL field %q for %s=%q", geo.ErrQuery, n.Field, rows.Key, pairs[1])
			}
		}
		vec[i] = promql.Sample{Metric: labels.FromStrings(pairs...), F: x, T: e.at.UnixMilli()}
	}
	out.number = vec
	return out, nil
}
