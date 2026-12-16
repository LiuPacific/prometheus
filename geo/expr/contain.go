// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package expr

import (
	"strings"

	"github.com/prometheus/prometheus/promql/parser"
)

// PromQL has one signature per name. The Geo parser alone dispatches the
// two-argument form to a same-width private key, so the native parser still
// checks every argument and reports byte positions in the original query.
// Both signatures print as geo_contain, including when rules reparse an AST.
const areaCall = "__geo_areas"

var areaSignature = &parser.Function{
	Name:       "geo_contain",
	ArgTypes:   []parser.ValueType{ValueTypeGeometry, ValueTypeGeometry},
	ReturnType: ValueTypeGeometry,
}

func containCalls(text string, unquotedUTF8 bool) string {
	if !strings.Contains(text, "geo_contain") || !strings.Contains(text, "geo_static") {
		return text
	}
	type scope struct{ start, commas int }
	var stack []scope
	scan := text
	if unquotedUTF8 {
		scan = asciiNames(text)
	}
	lexer := parser.Lex(scan)
	var token, prev parser.Item
	var out []byte
	for {
		lexer.NextItem(&token)
		switch token.Typ {
		case parser.ERROR, parser.EOF:
			if out == nil {
				return text
			}
			return string(out)
		case parser.COMMENT:
			continue
		case parser.LEFT_BRACE, parser.LEFT_PAREN, parser.LEFT_BRACKET:
			start := -1
			if token.Typ == parser.LEFT_PAREN && prev.Typ == parser.IDENTIFIER && prev.Val == "geo_contain" {
				start = int(prev.Pos)
			}
			stack = append(stack, scope{start: start})
		case parser.COMMA:
			if len(stack) > 0 {
				stack[len(stack)-1].commas++
			}
		case parser.RIGHT_BRACE, parser.RIGHT_PAREN, parser.RIGHT_BRACKET:
			if len(stack) == 0 {
				return text
			}
			top := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			if top.start >= 0 && top.commas == 1 {
				if out == nil {
					out = []byte(text)
				}
				copy(out[top.start:], areaCall)
			}
		}
		prev = token
	}
}

// parser.Lex does not expose the parser's experimental name option. For
// delimiter counting only, replace Unicode bytes and dots in identifiers with
// ASCII name bytes. This preserves offsets, quoted strings' delimiters and
// decimal literals. The real parser always validates the original names.
func asciiNames(text string) string {
	var masked []byte
	inName := false
	for i := 0; i < len(text); i++ {
		c := text[i]
		switch {
		case c >= 0x80 || c == '.' && inName:
			if masked == nil {
				masked = []byte(text)
			}
			masked[i] = '_'
			inName = true
		case c >= '0' && c <= '9':
			continue
		default:
			inName = c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z'
		}
	}
	if masked != nil {
		return string(masked)
	}
	return text
}
