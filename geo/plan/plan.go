// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

// Package plan describes a compiled Geo selector and its ordered filters.
package plan

import (
	"errors"
	"math"

	"github.com/prometheus/prometheus/model/labels"
)

// Expr reads either the latest observation per series or an original time
// window. Window, Offset, and Timestamp use Unix millisecond units.
type Expr struct {
	Matchers       []*labels.Matcher
	History        bool
	Window         int64
	Filters        []Filter
	Offset         int64
	Timestamp      *int64
	AtStart, AtEnd bool
}

// Filter represents a closed bounding box or a typed member attribute test.
type Filter struct {
	Op          string
	Field, Text string
	Number      float64
	Bounds      [4]float64
	CRS         string
}

// ReferenceTime applies the selector's @ modifier followed by its offset.
func (p *Expr) ReferenceTime(t, start, end int64) (int64, error) {
	switch {
	case p.Timestamp != nil:
		t = *p.Timestamp
	case p.AtStart:
		t = start
	case p.AtEnd:
		t = end
	}
	if (p.Offset > 0 && t < math.MinInt64+p.Offset) || (p.Offset < 0 && t > math.MaxInt64+p.Offset) {
		return 0, errors.New("geo selector time overflows Unix milliseconds")
	}
	return t - p.Offset, nil
}
