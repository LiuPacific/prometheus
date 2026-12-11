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
			if row.Points[0].Attrs[field] != nil {
				capacity++
			}
			if capacity > maxSamples {
				return nil, fmt.Errorf("%w: live samples", ErrQueryLimit)
			}
		}
	}
	out, err := q.newProjectionSamples(maxSamples, capacity)
	if err != nil {
		return nil, err
	}
	defer func() { out.release(retErr) }()
	for _, o := range g.Observations {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		value := float64(len(o.Points))
		if field != "" {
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
		if err := out.add(ctx, o.Labels, value); err != nil {
			return nil, err
		}
	}
	if field == "" {
		for _, ls := range g.zeroPoints {
			if err := out.add(ctx, ls, 0); err != nil {
				return nil, err
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return out.values, nil
}

// Projection samples carry only business labels. Direct and materialized
// geometry projections share duplicate detection and request-wide accounting.
type projectionSamples struct {
	query      *Query
	maxSamples int
	values     []Sample
	seen       map[string]bool
	indexBytes int
}

func (q *Query) newProjectionSamples(maxSamples, capacity int) (*projectionSamples, error) {
	if capacity > maxSamples || capacity > math.MaxInt/sampleBytes {
		return nil, fmt.Errorf("%w: live samples", ErrQueryLimit)
	}
	if err := q.ReserveBytes(sampleBytes * capacity); err != nil {
		return nil, err
	}
	return &projectionSamples{
		query: q, maxSamples: min(maxSamples, math.MaxInt/sampleBytes),
		values: make([]Sample, 0, capacity), seen: map[string]bool{},
	}, nil
}

func (out *projectionSamples) release(err error) {
	out.query.ReleaseBytes(out.indexBytes)
	if err != nil {
		out.query.ReleaseSamples(out.values)
	}
}

func (out *projectionSamples) add(ctx context.Context, ls labels.Labels, value float64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(out.values) >= out.maxSamples {
		return fmt.Errorf("%w: live samples", ErrQueryLimit)
	}
	if len(out.values) == cap(out.values) {
		// A streaming projection learns the number of eligible rows as it goes.
		// Both backing arrays are live while copying into the new one.
		capacity := min(max(1, 2*cap(out.values)), out.maxSamples)
		if err := out.query.ReserveBytes(sampleBytes * capacity); err != nil {
			return err
		}
		values := make([]Sample, len(out.values), capacity)
		copy(values, out.values)
		out.query.ReleaseBytes(cap(out.values) * sampleBytes)
		out.values = values
	}
	if err := spend(&out.query.left.MaxResults, 1, "projection samples"); err != nil {
		return err
	}
	sourceSize := labelContentBytes(ls)
	if err := out.query.ReserveBytes(sourceSize); err != nil {
		return err
	}
	business := ls.DropReserved(schema.IsMetadataLabel)
	size := labelContentBytes(business)
	out.query.ReleaseBytes(sourceSize - size)
	if err := out.query.ReserveBytes(64 + size*2); err != nil {
		out.query.ReleaseBytes(size)
		return err
	}
	out.indexBytes += 64 + size*2
	key := string(business.Bytes(nil))
	if out.seen[key] {
		out.query.ReleaseBytes(size)
		return fmt.Errorf("%w: duplicate projected labels %s", ErrQuery, business)
	}
	out.seen[key] = true
	if math.IsNaN(value) {
		value = math.NaN()
	}
	out.values = append(out.values, Sample{Labels: business.Copy(), Value: value})
	return nil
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
