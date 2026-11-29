// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package queryservice

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/promql/parser/posrange"
	"github.com/prometheus/prometheus/promql/promqltest"
	"github.com/prometheus/prometheus/storage"
)

func TestNativeStageDiagnosticPositions(t *testing.T) {
	// The native stage starts part-way through the original text. A subsequent
	// native warning follows a bridge whose replacement is a different length.
	original := "scalar(\n  abs(ignored{k=\"车\"}) +\n   quantile(2, vector(1))\n)"
	p := parser.NewParser(parser.Options{})
	ast, err := p.ParseExpr(original)
	require.NoError(t, err)
	native := ast.(*parser.Call).Args[0].(*parser.BinaryExpr)
	geo := native.LHS
	store := newHybridQueryable(nil, ast, 10)
	slot, err := store.register(t.Context(), promql.Vector{{F: 4}})
	require.NoError(t, err)
	stage, pos, err := rewriteNative(original, native, map[parser.Expr]string{geo: slot})
	require.NoError(t, err)
	require.Contains(t, stage, "quantile(2, vector(1))")
	engine := promqltest.NewTestEngine(t, false, time.Minute, 1000)
	q, err := engine.NewInstantQuery(t.Context(), store, nil, stage, time.UnixMilli(10))
	require.NoError(t, err)
	defer q.Close()
	pos.relocate(q.Statement())
	reparsed := q.Statement().(*parser.EvalStmt).Expr
	parser.Inspect(reparsed, func(n parser.Node, _ []parser.Node) error {
		if vs, ok := n.(*parser.VectorSelector); ok {
			require.Equal(t, geo.PositionRange(), vs.PositionRange())
		}
		return nil
	})
	result := q.Exec(t.Context())
	require.NoError(t, result.Err)
	warnings, infos := result.Warnings.AsStrings(original, 0, 0)
	require.Empty(t, infos)
	require.Len(t, warnings, 1)
	qpos := native.RHS.(*parser.AggregateExpr).Param.PositionRange().StartPosInput(original, 0)
	require.Contains(t, warnings[0], "("+qpos+")")
	require.NotContains(t, warnings[0], slot)

	// Unrelated client text is preserved even if it happens to contain a slot name.
	at := posrange.Pos(strings.Index(stage, "quantile"))
	failure := parser.ParseErrors{{PositionRange: posrange.PositionRange{Start: at, End: at + 8}, Err: errors.New("native failure mentioning " + slot)}}
	var mappedErrors parser.ParseErrors
	require.ErrorAs(t, pos.parseError(failure, original), &mappedErrors)
	mapped := mappedErrors[0]
	require.Equal(t, original, mapped.Query)
	require.Equal(t, "quantile", original[mapped.PositionRange.Start:mapped.PositionRange.End])
	require.Contains(t, mapped.Error(), slot)
	syntheticAt := posrange.Pos(strings.Index(stage, slot))
	generated := &parser.ParseErr{PositionRange: posrange.PositionRange{Start: syntheticAt, End: syntheticAt + 1}, Err: errors.New("internal " + slot)}
	var mappedGenerated *parser.ParseErr
	require.ErrorAs(t, pos.parseError(generated, original), &mappedGenerated)
	require.Equal(t, geo.PositionRange(), mappedGenerated.PositionRange)
	require.NotContains(t, mappedGenerated.Error(), slot)
}

func TestNativeStagePlainSubtreeAndModifiers(t *testing.T) {
	source := "scalar(\n    sum_over_time(rate(counter[1m] offset 30s)[3m:1m])\n)"
	ast, err := parser.NewParser(parser.Options{}).ParseExpr(source)
	require.NoError(t, err)
	part := ast.(*parser.Call).Args[0]
	stage, spans, err := rewriteNative(source, part, nil)
	require.NoError(t, err)
	engine := promqltest.NewTestEngine(t, false, time.Minute, 1000)
	empty := storage.QueryableFunc(func(int64, int64) (storage.Querier, error) { return storage.NoopQuerier(), nil })
	q, err := engine.NewInstantQuery(t.Context(), empty, nil, stage, time.Unix(0, 0))
	require.NoError(t, err)
	defer q.Close()
	spans.relocate(q.Statement())
	relocated := q.Statement().(*parser.EvalStmt).Expr
	require.Equal(t, part.PositionRange(), relocated.PositionRange())
	parser.Inspect(relocated, func(n parser.Node, _ []parser.Node) error {
		if sel, ok := n.(*parser.VectorSelector); ok {
			span := sel.PositionRange()
			require.Contains(t, source[span.Start:span.End], "counter")
		}
		return nil
	})
	require.NoError(t, q.Exec(t.Context()).Err)
}
