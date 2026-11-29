// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package promql

import (
	"fmt"
	"strconv"
)

// QuerySampleLimitOpts is an optional QueryOpts extension for lowering the
// engine's in-memory sample ceiling for an individual query.
type QuerySampleLimitOpts interface {
	MaxSamples() int
}

type sampleLimitOpts struct {
	QueryOpts
	QueryCostOpts
	limit int
}

func (o sampleLimitOpts) MaxSamples() int { return o.limit }

// WithMaxSamples augments the supplied options with a positive in-memory sample
// limit. Query construction rejects a limit above the engine's ceiling. The
// override applies independently of the query-cost feature.
func WithMaxSamples(opts QueryOpts, limit int) QueryOpts {
	defaults := NewPrometheusQueryOpts(false, 0, nil)
	if opts == nil {
		opts = defaults
	}
	cost, ok := opts.(QueryCostOpts)
	if !ok {
		cost = defaults.(QueryCostOpts)
	}
	return sampleLimitOpts{QueryOpts: opts, QueryCostOpts: cost, limit: limit}
}

func querySampleLimit(opts QueryOpts, ceiling int) (int, error) {
	o, ok := opts.(QuerySampleLimitOpts)
	if !ok {
		return ceiling, nil
	}
	limit := o.MaxSamples()
	if limit <= 0 {
		return 0, fmt.Errorf("max_samples must be positive, got %d", limit)
	}
	if limit > ceiling {
		return 0, ErrLimitAboveCeiling{Limit: "max_samples", Requested: strconv.Itoa(limit), Ceiling: strconv.Itoa(ceiling)}
	}
	return limit, nil
}
