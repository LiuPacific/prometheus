// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"fmt"
	"strings"

	"github.com/prometheus/prometheus/geo/catalog"
	"github.com/prometheus/prometheus/model/labels"
)

// RegionCounts accumulates one detection per distinct group per input point.
// It borrows the selected areas until Close. The region list is in layer order.
type RegionCounts struct {
	q        *Query
	ctx      context.Context
	areas    *catalog.Areas
	field    string
	work     catalog.Work
	byRow    []*region
	covered  []bool
	groups   []*region
	sequence int
	full     bool
	bytes    int
	// Fresh, Stale and Missing count observations seen before area matching.
	Fresh, Stale, Missing int
}

type region struct {
	name                        string
	last, count, parts, covered int
}

// NewRegionCounts validates group labels even for selected regions that
// contain no detections. A repeated region label can span several features.
func (q *Query) NewRegionCounts(ctx context.Context, areas *catalog.Areas, field string) (*RegionCounts, error) {
	d := areas.Layer
	if typ := d.Fields[field]; typ != "string" && typ != "int64" {
		return nil, fmt.Errorf("%w: group %q must be a string or int64 field", ErrInvalidArgument, field)
	}
	n := areas.Len()
	size := n * 160
	if err := q.ReserveBytes(size); err != nil {
		return nil, err
	}
	c := &RegionCounts{
		q: q, ctx: ctx, areas: areas, field: field, work: q.StaticWork(ctx), bytes: size,
		byRow: make([]*region, n), covered: make([]bool, n),
	}
	groups := map[string]*region{}
	for i := range n {
		if err := c.work(1); err != nil {
			c.Close()
			return nil, err
		}
		key := catalog.Text(areas.Row(i).Fields[field])
		if key == "" {
			c.Close()
			return nil, fmt.Errorf("%w: missing or empty group %q", ErrQuery, field)
		}
		group := groups[key]
		if group == nil {
			group = &region{name: key}
			groups[key] = group
			c.groups = append(c.groups, group)
		}
		group.parts++
		c.byRow[i] = group
	}
	return c, nil
}

// Close returns the grouping workspace to its query.
func (c *RegionCounts) Close() {
	c.q.ReleaseBytes(c.bytes)
	c.bytes = 0
}

// Point consumes a single matched detection or station. The sequence number
// is per member, so duplicate points at the same coordinates stay distinct.
func (c *RegionCounts) Point(x, y float64) error {
	c.sequence++
	_, err := c.areas.Visit(catalog.XY{x, y}, c.work, func(i int) bool {
		group := c.byRow[i]
		if group.last != c.sequence {
			group.last = c.sequence
			group.count++
		}
		return false
	})
	return err
}

func (c *RegionCounts) observe(ls labels.Labels, crs string, text func(string) (string, bool)) error {
	d := c.areas.Layer
	if crs != d.CRS {
		return fmt.Errorf("%w: incompatible CRS %q at %s, expected %q", ErrQuery, crs, ls, d.CRS)
	}
	c.Fresh++
	evidence := d.Coverage[ls.Get(labels.MetricName)]
	if evidence == "" {
		return nil
	}
	keys := "*"
	if evidence != "*" {
		var ok bool
		keys, ok = text(evidence)
		if !ok || keys == "" {
			return nil
		}
	}
	if keys == "*" {
		c.full = true
		return nil
	}
	// An area key identifies one physical feature. Only emit a zero for a
	// multipart group when evidence covers every selected feature in it.
	for key := range strings.SplitSeq(keys, ",") {
		if err := c.work(1); err != nil {
			return err
		}
		i, ok := d.Index(strings.TrimSpace(key))
		if !ok {
			return fmt.Errorf("%w: unknown coverage key %s=%q at %s", ErrQuery, d.Key, key, ls)
		}
		if pos, selected := c.areas.Position(i); selected && !c.covered[pos] {
			c.covered[pos] = true
			c.byRow[pos].covered++
		}
	}
	return nil
}

// CountBy filters and groups directly from the projection cursor, including
// observation-level coverage on fresh scans with no qualifying members.
func (p *PreparedSelection) CountBy(c *RegionCounts) (retErr error) {
	if p.iterator == nil {
		return fmt.Errorf("%w: selection already closed", ErrQuery)
	}
	defer func() { p.finish(retErr) }()
	if err := requirePoints(p.schemas); err != nil {
		return err
	}
	if err := checkAreaCRS(c.areas, p.schemas); err != nil {
		return err
	}
	if len(p.schemas) > 0 && !p.iterator.spatial {
		p.iterator.bindSpatial(areaBounds(c.areas))
	}
	p.projectColumns(nil)
	p.columns.xy = true
	for name := range p.schemas {
		if key := c.areas.Layer.Coverage[name]; key != "" && key != "*" {
			if p.columns.observations == nil {
				p.columns.observations = make(map[string]bool)
			}
			p.columns.observations[key] = true
		}
	}
	for p.iterator.Next() {
		v := p.iterator.At()
		switch v.Status {
		case "stale":
			c.Stale++
			continue
		case "missing":
			c.Missing++
			continue
		}
		if err := c.observe(v.Labels, v.CRS, v.Text); err != nil {
			return err
		}
		row := Observation{Labels: v.Labels, Time: v.Time, CRS: v.CRS, Type: v.Type}
		if err := p.visitMatches(v, &row, func(pt PointView) error { return c.Point(pt.X, pt.Y) }); err != nil {
			return err
		}
	}
	if err := p.iterator.Err(); err != nil {
		return err
	}
	return p.ctx.Err()
}

// Geometry consumes a materialized operand, for example a shared selection.
func (c *RegionCounts) Geometry(g *GeometryResult) error {
	if err := requirePoints(g.schemas); err != nil {
		return err
	}
	if err := checkAreaCRS(c.areas, g.schemas); err != nil {
		return err
	}
	for _, d := range g.Diagnostics {
		if d.Code == "stale" {
			c.Stale++
		} else {
			c.Missing++
		}
	}
	for _, row := range g.Observations {
		if err := c.ctx.Err(); err != nil {
			return err
		}
		if err := c.observe(row.Labels, row.CRS, func(key string) (string, bool) {
			a, ok := row.Attrs[key]
			return a.Text, ok && a.IsText
		}); err != nil {
			return err
		}
		for _, pt := range row.Points {
			if err := c.Point(pt.X, pt.Y); err != nil {
				return err
			}
		}
	}
	return nil
}

// Samples emits detections and known zeros, never zeros inferred from missing
// observations. The caller releases the result with Query.ReleaseSamples.
func (c *RegionCounts) Samples(maxSamples int) (_ []Sample, retErr error) {
	out, err := c.q.newProjectionSamples(maxSamples, 0)
	if err != nil {
		return nil, err
	}
	defer func() { out.release(retErr) }()
	for _, g := range c.groups {
		if g.count > 0 || c.full || g.covered == g.parts {
			if err := out.add(c.ctx, labels.FromStrings(c.field, g.name), float64(g.count)); err != nil {
				return nil, err
			}
		}
	}
	return out.values, nil
}
