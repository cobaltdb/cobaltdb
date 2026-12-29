package query

import (
	"sort"
	"strings"
)

// EngineDialectText rewrites statement text parsed with opts into text
// that query.Parse reads the same way: a "double-quoted" string becomes a
// single-quoted one (DoubleQuotedStrings), || becomes OR (PipesAsOr), a
// string with backslashes is escaped again (NoBackslashEscapes), and
// GROUP_CONCAT(a, b) gets SEPARATOR ',' (MySQLGroupConcat), and the type
// REAL is FLOAT (RealAsFloat). The stored
// text of views, triggers, stored programs and event bodies is parsed
// again with query.Parse when a database opens or an event runs, so text
// a MySQL session wrote ("abc", 1 || 0) failed or changed meaning after a
// restart. Text that needs no change, or does not tokenize, is returned
// as given.
func EngineDialectText(sql string, opts ParseOptions) string {
	if !opts.DoubleQuotedStrings && !opts.PipesAsOr && !opts.NoBackslashEscapes && !opts.MySQLGroupConcat && !opts.RealAsFloat {
		return sql
	}
	tokens, err := tokenize(sql, opts.NoBackslashEscapes)
	if err != nil {
		return sql
	}
	type edit struct {
		pos, end int
		text     string
	}
	var edits []edit
	replace := func(t Token, text string) {
		if t.End > len(sql) || t.End <= t.Pos {
			return
		}
		edits = append(edits, edit{t.Pos, t.End, text})
	}
	for i, t := range tokens {
		switch {
		case t.DoubleQuoted && opts.DoubleQuotedStrings && t.Type == TokenIdentifier:
			if t.End > t.Pos && sql[t.Pos] == '"' {
				replace(t, engineStringLiteral(t.Literal))
			}
		case t.Type == TokenConcat && t.Literal == "||" && opts.PipesAsOr:
			or := "OR"
			if t.Pos > 0 && !isDialectSpace(sql[t.Pos-1]) {
				or = " " + or
			}
			if t.End < len(sql) && !isDialectSpace(sql[t.End]) {
				or += " "
			}
			replace(t, or)
		case t.Type == TokenString && opts.NoBackslashEscapes && !t.Hex && strings.Contains(t.Literal, `\`):
			if t.End > t.Pos {
				text := sql[t.Pos:t.End]
				if q := strings.IndexAny(text, `'"`); q >= 0 {
					replace(t, text[:q]+engineStringLiteral(t.Literal))
				}
			}
		case opts.RealAsFloat && t.Type == TokenReal && strings.EqualFold(t.Literal, "REAL"):
			replace(t, "FLOAT")
		case opts.MySQLGroupConcat && t.Type == TokenIdentifier && !t.Quoted && strings.EqualFold(t.Literal, "GROUP_CONCAT"):
			if pos, ok := twoArgumentGroupConcat(tokens, i); ok {
				edits = append(edits, edit{pos, pos, " SEPARATOR ','"})
			}
		}
	}
	if len(edits) == 0 {
		return sql
	}
	sort.SliceStable(edits, func(a, b int) bool { return edits[a].pos < edits[b].pos })
	var b strings.Builder
	last := 0
	for _, e := range edits {
		if e.pos < last {
			continue
		}
		b.WriteString(sql[last:e.pos])
		b.WriteString(e.text)
		last = e.end
	}
	b.WriteString(sql[last:])
	return b.String()
}

// twoArgumentGroupConcat finds the closing parenthesis of the call at
// tokens[i] when it is GROUP_CONCAT(a, b) without DISTINCT, ORDER BY or
// SEPARATOR, the form MySQL and SQLite read differently.
func twoArgumentGroupConcat(tokens []Token, i int) (int, bool) {
	if i+1 >= len(tokens) || tokens[i+1].Type != TokenLParen {
		return 0, false
	}
	depth, commas := 0, 0
	for j := i + 1; j < len(tokens); j++ {
		t := tokens[j]
		switch t.Type {
		case TokenLParen:
			depth++
		case TokenRParen:
			depth--
			if depth == 0 {
				return t.Pos, commas == 1 && t.End > t.Pos
			}
		case TokenComma:
			if depth == 1 {
				commas++
			}
		case TokenDistinct, TokenOrder, TokenEOF:
			if depth == 1 || t.Type == TokenEOF {
				return 0, false
			}
		default:
			if depth == 1 && t.Type == TokenIdentifier && !t.Quoted && strings.EqualFold(t.Literal, "SEPARATOR") {
				return 0, false
			}
		}
	}
	return 0, false
}

// engineStringLiteral quotes s as a single-quoted literal the default
// lexer reads back as s.
func engineStringLiteral(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

func isDialectSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r'
}
