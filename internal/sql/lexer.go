// Package sql implements the SQL layer (Phase 2.4): a recursive-descent
// parser producing an AST, a logical-to-physical planner with a few
// heuristic rules, and a Volcano (iterator-model) executor, following
// Graefe, "Volcano — An Extensible and Parallel Query Evaluation System"
// (1994) and Selinger et al. (1979) for the access-path shape.
package sql

import (
	"fmt"
	"strings"
)

type tokKind int

const (
	tokIdent tokKind = iota
	tokNumber
	tokString
	tokSym
	tokEOF
)

type token struct {
	kind tokKind
	val  string
	pos  int
}

var symbols = []string{"<=", ">=", "!=", "<>", "=", "<", ">", "(", ")", ",", ";", ".", "*", "+", "-", "/"}

func tokenize(src string) ([]token, error) {
	var toks []token
	i := 0
	for i < len(src) {
		c := src[i]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			i++
		case c == '-' && i+1 < len(src) && src[i+1] == '-':
			for i < len(src) && src[i] != '\n' {
				i++
			}
		case c >= '0' && c <= '9':
			j := i
			for j < len(src) && src[j] >= '0' && src[j] <= '9' {
				j++
			}
			toks = append(toks, token{tokNumber, src[i:j], i})
			i = j
		case isIdentStart(c):
			j := i
			for j < len(src) && isIdentPart(src[j]) {
				j++
			}
			toks = append(toks, token{tokIdent, src[i:j], i})
			i = j
		case c == '\'':
			j := i + 1
			var sb strings.Builder
			closed := false
			for j < len(src) {
				if src[j] == '\'' {
					if j+1 < len(src) && src[j+1] == '\'' {
						sb.WriteByte('\'')
						j += 2
						continue
					}
					closed = true
					j++
					break
				}
				sb.WriteByte(src[j])
				j++
			}
			if !closed {
				return nil, fmt.Errorf("sql: unterminated string at %d", i)
			}
			toks = append(toks, token{tokString, sb.String(), i})
			i = j
		default:
			matched := false
			for _, s := range symbols {
				if strings.HasPrefix(src[i:], s) {
					toks = append(toks, token{tokSym, s, i})
					i += len(s)
					matched = true
					break
				}
			}
			if !matched {
				return nil, fmt.Errorf("sql: unexpected character %q at %d", string(c), i)
			}
		}
	}
	return append(toks, token{kind: tokEOF, pos: i}), nil
}

func isIdentStart(c byte) bool {
	return c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

func isIdentPart(c byte) bool { return isIdentStart(c) || (c >= '0' && c <= '9') }
