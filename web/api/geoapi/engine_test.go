// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geoapi

import (
	"context"
	"time"

	"github.com/prometheus/prometheus/geo/queryservice"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/storage"
)

type nativeQueryProbe struct {
	promql.Query
	r            *promql.Result
	ctx          context.Context
	runs, closes int
}

func (p *nativeQueryProbe) Exec(ctx context.Context) *promql.Result {
	p.runs++
	p.ctx = ctx
	return p.r
}
func (p *nativeQueryProbe) Close() { p.closes++ }

type nativeEngineProbe struct {
	promql.QueryEngine
	timeout   time.Duration
	calls     int
	queryable storage.Queryable
	query     string
	at        time.Time
	newErr    error
	result    *nativeQueryProbe
}

func (p *nativeEngineProbe) limits() queryservice.Limits {
	if p.timeout == 0 {
		return queryservice.Limits{Timeout: time.Second, MaxSamples: 10000}
	}
	return queryservice.Limits{Timeout: p.timeout, MaxSamples: 10000}
}

func (p *nativeEngineProbe) NewInstantQuery(_ context.Context, q storage.Queryable, _ promql.QueryOpts, qs string, t time.Time) (promql.Query, error) {
	p.calls++
	p.queryable, p.query, p.at = q, qs, t
	if p.newErr != nil {
		return nil, p.newErr
	}
	return p.result, nil
}
