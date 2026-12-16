// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package queryservice

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/prometheus/prometheus/geo"
	"github.com/prometheus/prometheus/geo/expr"
	"github.com/prometheus/prometheus/promql/parser"
)

func TestHTTPSelectorPlanScope(t *testing.T) {
	store, err := geo.Open(t.TempDir(), geo.DefaultStoreOptions())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	schemas := map[string]geo.MetricSchema{"front": {Geometry: "multilinestring", IdentityLabels: []string{"id"}}}
	limits := geo.DefaultQueryLimits()
	s := NewService(expr.NewParser(parser.Options{}), nil, nil, func() *geo.Query {
		return geo.NewQuery(store.Snapshot(), schemas, limits)
	}, nil)
	const selector = `geo_tsdb(front{id="F1"},0)`
	ctx := t.Context()
	_, first, err := s.prepareHTTP(ctx, selector)
	require.NoError(t, err)
	_, second, err := s.prepareHTTP(ctx, selector)
	require.NoError(t, err)
	require.Same(t, first, second)
	for _, text := range []string{`geo_tsdb(front{id=~"F.+"},0)`, `geo_length(geo_tsdb(front))`, selector + strings.Repeat(" ", 512)} {
		_, a, err := s.prepareHTTP(ctx, text)
		require.NoError(t, err)
		_, b, err := s.prepareHTTP(ctx, text)
		require.NoError(t, err)
		require.NotSame(t, a, b)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, _, err = s.prepareHTTP(canceled, selector)
	require.ErrorIs(t, err, context.Canceled)
	var buf geo.LookupBuffer
	eval := func(ms int64) (string, error) {
		at := time.UnixMilli(ms)
		res, err := s.EvaluateHTTP(ctx, selector, at, at, 0, Limits{}, HTTPOptions{Buffer: &buf, WithOrigin: func(ctx context.Context) context.Context {
			t.Error("bare geometry query requested native logging context")
			return ctx
		}})
		if err != nil {
			return "", err
		}
		defer res.Close()
		var body bytes.Buffer
		_, err = res.JSON.WriteTo(&body)
		return body.String(), err
	}
	body, err := eval(101)
	require.NoError(t, err)
	require.Contains(t, body, `"evaluation_ms":101`)
	saved := schemas
	schemas = nil
	_, err = eval(102)
	require.ErrorIs(t, err, ErrBadData)
	require.ErrorContains(t, err, "undeclared Geo metric")
	schemas = saved
	limits.MaxBytes = 1
	_, err = eval(103)
	require.ErrorIs(t, err, geo.ErrQueryLimit)
	limits = geo.DefaultQueryLimits()
	body, err = eval(104)
	require.NoError(t, err)
	require.Contains(t, body, `"evaluation_ms":104`)

	// Concurrently reuse identical syntax and replace colliding plans.
	// Every response must still contain the requested ID and evaluation time.
	var group sync.WaitGroup
	for worker := range 8 {
		group.Go(func() {
			for i := range 250 {
				id := fmt.Sprintf("F%d", i*worker)
				text := fmt.Sprintf(`geo_tsdb(front{id=%q},0)`, id)
				_, n, err := s.prepareHTTP(ctx, text)
				if err != nil || n == nil || n.AST.String() != fmt.Sprintf(`geo_tsdb(front{id=%q}, 0)`, id) {
					t.Errorf("mismatched plan for %s: %v %v", text, n, err)
					return
				}
				if i%20 == 0 {
					at := time.UnixMilli(int64(1000*worker + i))
					res, err := s.EvaluateHTTP(ctx, selector, at, at, 0, Limits{}, HTTPOptions{})
					if err != nil {
						t.Error(err)
						return
					}
					var payload bytes.Buffer
					_, err = res.JSON.WriteTo(&payload)
					res.Close()
					if err != nil || !strings.Contains(payload.String(), fmt.Sprintf(`"evaluation_ms":%d}`, at.UnixMilli())) {
						t.Errorf("wrong result %s: %v", payload.String(), err)
						return
					}
				}
			}
		})
	}
	group.Wait()
}
