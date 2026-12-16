// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"fmt"

	"github.com/prometheus/prometheus/geo/catalog"
)

// Catalog returns the immutable static generation captured with the schemas.
// A nil snapshot is a service without static data.
func (q *Query) Catalog() *catalog.Snapshot { return q.catalog }

// StaticWork charges index comparisons in blocks of 64 against the common
// member budget. Credits are shared across all stages of this query.
func (q *Query) StaticWork(ctx context.Context) catalog.Work {
	return func(n int) error {
		if q.indexCredit < n {
			if err := ctx.Err(); err != nil {
				return err
			}
			blocks := (n - q.indexCredit + 63) / 64
			if err := spend(&q.left.MaxMembers, uint64(blocks), "static index operations"); err != nil {
				return err
			}
			q.indexCredit += 64 * blocks
		}
		q.indexCredit -= n
		return nil
	}
}

// StaticRows accounts for static row reads or output samples.
func (q *Query) StaticRows(n int, output bool) error {
	if output {
		return spend(&q.left.MaxResults, uint64(n), "static results")
	}
	return spend(&q.left.MaxMembers, uint64(n), "static rows")
}

func checkAreaCRS(areas *catalog.Areas, schemas map[string]MetricSchema) error {
	for name, s := range schemas {
		if s.DefaultCRS != areas.Layer.CRS {
			return fmt.Errorf("%w: metric %q CRS %q differs from layer CRS %q", ErrInvalidArgument, name, s.DefaultCRS, areas.Layer.CRS)
		}
	}
	return nil
}
