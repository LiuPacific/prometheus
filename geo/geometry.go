// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"fmt"
	"math"
	"slices"

	"github.com/prometheus/common/model"

	"github.com/prometheus/prometheus/geo/writepb"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/schema"
)

func checkField(schemas map[string]MetricSchema, field, kind string, pointOnly bool) error {
	if field == "" {
		return fmt.Errorf("%w: missing point attribute name", ErrInvalidArgument)
	}
	for name, s := range schemas {
		if pointOnly && s.Geometry != "point" {
			return fmt.Errorf("%w: %s is %s, geo_point_value requires Point", ErrInvalidArgument, name, s.Geometry)
		}
		if s.PointAttributes[field] != kind {
			return fmt.Errorf("%w: %s requires point attribute %q of type %s", ErrInvalidArgument, name, field, kind)
		}
	}
	return nil
}

// CountValues projects the matched member count of every known observation.
func (q *Query) CountValues(ctx context.Context, g *GeometryResult, maxSamples int) ([]Sample, error) {
	return q.project(ctx, g, "", maxSamples)
}

// PointValues projects a numeric Point attribute. Missing attributes produce no sample.
func (q *Query) PointValues(ctx context.Context, g *GeometryResult, field string, maxSamples int) ([]Sample, error) {
	if err := checkField(g.schemas, field, "float64", true); err != nil {
		return nil, err
	}
	return q.project(ctx, g, field, maxSamples)
}

const sampleBytes = 64

// ReleaseSamples releases the reservation associated with an entire projected slice.
func (q *Query) ReleaseSamples(v []Sample) {
	n := cap(v) * sampleBytes
	for _, s := range v {
		n += labelContentBytes(s.Labels)
	}
	q.ReleaseBytes(n)
}

func (q *Query) project(ctx context.Context, g *GeometryResult, field string, maxSamples int) (_ []Sample, retErr error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	capacity := len(g.Observations) + len(g.zeroPoints)
	if field != "" {
		capacity = 0
		for _, row := range g.Observations {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if len(row.Points) != 1 || row.Type != "Point" {
				return nil, fmt.Errorf("%w: expected one Point in %s", ErrQuery, row.Labels)
			}
			if row.hasNumber || row.Points[0].Attrs[field] != nil {
				capacity++
			}
			if capacity > maxSamples {
				return nil, fmt.Errorf("%w: live samples", ErrQueryLimit)
			}
		}
	}
	if capacity > maxSamples {
		return nil, fmt.Errorf("%w: live samples", ErrQueryLimit)
	}
	if err := q.ReserveBytes(sampleBytes * capacity); err != nil {
		return nil, err
	}
	out := make([]Sample, 0, capacity)
	defer func() {
		if retErr != nil {
			q.ReleaseSamples(out)
		}
	}()
	var indexBytes int
	defer func() { q.ReleaseBytes(indexBytes) }()
	seen := map[string]bool{}
	add := func(ls labels.Labels, v float64) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := spend(&q.left.MaxResults, 1, "projection samples"); err != nil {
			return err
		}
		// Reserve the source size first, then refund metadata removed from the projection.
		sourceSize := labelContentBytes(ls)
		if err := q.ReserveBytes(sourceSize); err != nil {
			return err
		}
		business := ls.DropReserved(schema.IsMetadataLabel)
		size := labelContentBytes(business)
		q.ReleaseBytes(sourceSize - size)
		if err := q.ReserveBytes(64 + size*2); err != nil {
			q.ReleaseBytes(size)
			return err
		}
		indexBytes += 64 + size*2
		key := string(business.Bytes(nil))
		if seen[key] {
			q.ReleaseBytes(size)
			return fmt.Errorf("%w: duplicate projected labels %s", ErrQuery, business)
		}
		seen[key] = true
		out = append(out, Sample{Labels: business, Value: v})
		return nil
	}
	for _, o := range g.Observations {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		value := float64(len(o.Points))
		if g.projection.count {
			value = o.projectedNumber
		}
		if field != "" {
			if g.projection.field != "" {
				if !o.hasNumber {
					continue
				}
				value = o.projectedNumber
			} else {
				a := o.Points[0].Attrs[field]
				if a == nil {
					continue
				}
				number, ok := a.GetValue().(*writepb.Attribute_Number)
				if !ok {
					return nil, fmt.Errorf("%w: %s.%s is not numeric", ErrQuery, o.Labels, field)
				}
				value = number.Number
			}
			if math.IsNaN(value) {
				value = math.NaN()
			}
		}
		if err := add(o.Labels, value); err != nil {
			return nil, err
		}
	}
	if field == "" {
		for _, ls := range g.zeroPoints {
			if err := add(ls, 0); err != nil {
				return nil, err
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// SelectBy selects original geometry rows by unique business keys in a native vector.
func (q *Query) SelectBy(ctx context.Context, g *GeometryResult, candidates []labels.Labels, keys []string) (_ *GeometryResult, retErr error) {
	keys = slices.Clone(keys)
	slices.Sort(keys)
	if len(keys) == 0 {
		return nil, fmt.Errorf("%w: geo_select_by needs a business key", ErrInvalidArgument)
	}
	for i, k := range keys {
		if !model.UTF8Validation.IsValidLabelName(k) || schema.IsMetadataLabel(k) || (i > 0 && k == keys[i-1]) {
			return nil, fmt.Errorf("%w: invalid or duplicate business key %q", ErrInvalidArgument, k)
		}
	}
	memory := 0
	defer func() { q.ReleaseBytes(memory) }()
	tuple := func(ls labels.Labels) (string, error) {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		for _, k := range keys {
			if ls.Get(k) == "" {
				return "", fmt.Errorf("%w: missing or empty business key %q in %s", ErrQuery, k, ls)
			}
		}
		n := 64 + 2*labelContentBytes(ls)
		if err := q.ReserveBytes(n); err != nil {
			return "", err
		}
		memory += n
		return string(ls.BytesWithLabels(nil, keys...)), nil
	}
	want := map[string]bool{}
	for _, ls := range candidates {
		key, err := tuple(ls)
		if err != nil {
			return nil, err
		}
		if want[key] {
			return nil, fmt.Errorf("%w: duplicate native business key in %s", ErrQuery, ls)
		}
		want[key] = true
	}
	out := q.geometry(g.schemas, g)
	defer func() {
		if retErr != nil {
			out.Release()
		}
	}()
	seen := map[string]bool{}
	for _, row := range g.Observations {
		key, err := tuple(row.Labels)
		if err != nil {
			return nil, err
		}
		if seen[key] {
			return nil, fmt.Errorf("%w: duplicate geometry business key in %s", ErrQuery, row.Labels)
		}
		seen[key] = true
		if want[key] {
			if err := out.reserve(192); err != nil {
				return nil, err
			}
			out.Observations = append(out.Observations, row)
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return out, nil
}
