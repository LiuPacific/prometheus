// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package queryservice

import (
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/promql/parser/posrange"
)

type sourceSegment struct {
	stage, original posrange.PositionRange
	synthetic       bool
}

type sourceMap []sourceSegment

func rewriteNative(source string, root parser.Expr, slots map[parser.Expr]string) (string, sourceMap, error) {
	region := root.PositionRange()
	if region.Start < 0 || region.End < region.Start || int(region.End) > len(source) {
		return "", nil, errors.New("invalid native expression source range")
	}
	type replacement struct {
		span posrange.PositionRange
		slot string
	}
	replacements := make([]replacement, 0, len(slots))
	for node, slot := range slots {
		replacements = append(replacements, replacement{node.PositionRange(), slot})
	}
	slices.SortFunc(replacements, func(a, b replacement) int { return int(a.span.Start - b.span.Start) })

	var rewritten strings.Builder
	var positions sourceMap
	write := func(text string, span posrange.PositionRange, synthetic bool) {
		if text == "" {
			return
		}
		start := posrange.Pos(rewritten.Len())
		rewritten.WriteString(text)
		stage := posrange.PositionRange{Start: start, End: posrange.Pos(rewritten.Len())}
		positions = append(positions, sourceSegment{stage, span, synthetic})
	}
	start := region.Start
	for _, r := range replacements {
		if r.span.Start < start || r.span.End <= r.span.Start || r.span.End > region.End {
			return "", nil, errors.New("invalid or overlapping spatial expression source range")
		}
		write(source[start:r.span.Start], posrange.PositionRange{Start: start, End: r.span.Start}, false)
		bridge := fmt.Sprintf(`(label_replace({__name__=%q}, "__name__", "", "__name__", ".*"))`, r.slot)
		write(bridge, r.span, true)
		start = r.span.End
	}
	write(source[start:region.End], posrange.PositionRange{Start: start, End: region.End}, false)
	return rewritten.String(), positions, nil
}

// Position ranges are half open. At a join, a start belongs to the next
// segment and an end to the previous segment.
func (m sourceMap) segment(p posrange.Pos, end bool) int {
	return sort.Search(len(m), func(i int) bool {
		return m[i].stage.End > p || (end && m[i].stage.End == p)
	})
}

func (m sourceMap) mapPos(p posrange.Pos, end bool) posrange.Pos {
	if p < 0 || len(m) == 0 {
		return p
	}
	i := m.segment(p, end)
	if i == len(m) {
		return m[i-1].original.End
	}
	s := m[i]
	if !s.synthetic {
		return s.original.Start + p - s.stage.Start
	}
	if end {
		return s.original.End
	}
	return s.original.Start
}

func (m sourceMap) mapRange(p posrange.PositionRange) posrange.PositionRange {
	return posrange.PositionRange{Start: m.mapPos(p.Start, false), End: m.mapPos(p.End, true)}
}

func (m sourceMap) parseError(err error, original string) error {
	if err == nil {
		return nil
	}
	parser.EnrichParseError(err, func(e *parser.ParseErr) {
		i := m.segment(e.PositionRange.Start, false)
		if i < len(m) && m[i].synthetic && e.PositionRange.End <= m[i].stage.End {
			e.Err = errors.New("invalid numeric bridge for spatial expression")
		}
		e.PositionRange = m.mapRange(e.PositionRange)
		e.Query = original
	})
	return err
}

// Relocate the preprocessed, request-owned tree before evaluation. Errors and
// annotations produced later then carry byte offsets in the user's expression.
func (m sourceMap) relocate(statement parser.Statement) {
	s, ok := statement.(*parser.EvalStmt)
	if !ok {
		return
	}
	seen := make(map[parser.Expr]bool)
	var visit func(parser.Expr)
	visit = func(expr parser.Expr) {
		if expr == nil || seen[expr] {
			return
		}
		seen[expr] = true
		switch n := expr.(type) {
		case *parser.AggregateExpr:
			n.PosRange = m.mapRange(n.PosRange)
		case *parser.Call:
			n.PosRange = m.mapRange(n.PosRange)
		case *parser.NumberLiteral:
			n.PosRange = m.mapRange(n.PosRange)
		case *parser.StringLiteral:
			n.PosRange = m.mapRange(n.PosRange)
		case *parser.ParenExpr:
			n.PosRange = m.mapRange(n.PosRange)
		case *parser.UnaryExpr:
			n.StartPos = m.mapPos(n.StartPos, false)
		case *parser.VectorSelector:
			n.PosRange = m.mapRange(n.PosRange)
			if n.OriginalOffsetExpr != nil {
				visit(n.OriginalOffsetExpr)
			}
		case *parser.SubqueryExpr:
			n.EndPos = m.mapPos(n.EndPos, true)
			for _, d := range []*parser.DurationExpr{n.RangeExpr, n.StepExpr, n.OriginalOffsetExpr} {
				if d != nil {
					visit(d)
				}
			}
		case *parser.MatrixSelector:
			n.EndPos = m.mapPos(n.EndPos, true)
			if n.RangeExpr != nil {
				visit(n.RangeExpr)
			}
		case *parser.DurationExpr:
			n.StartPos = m.mapPos(n.StartPos, false)
			n.EndPos = m.mapPos(n.EndPos, true)
			visit(n.LHS)
			visit(n.RHS)
			return
		}
		for child := range parser.ChildrenIter(expr) {
			if e, ok := child.(parser.Expr); ok {
				visit(e)
			}
		}
	}
	visit(s.Expr)
}
