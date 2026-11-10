package catalog

import (
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// mysqlExprText writes a stored CHECK or generated-column expression the
// way MySQL shows it (SHOW CREATE TABLE, information_schema CHECK_CLAUSE
// and GENERATION_EXPRESSION): every column name in backticks, the rest as
// stored. Schema tools compare these texts (Atlas showed
// `(balance >= 0)` where MySQL has "(`balance` >= 0)"). A text that does
// not parse is returned unchanged.
func mysqlExprText(text string) string {
	expr, err := query.ParseExpression(text)
	if err != nil {
		return text
	}
	names := map[string]bool{}
	for _, n := range unqualifiedColumnNames(expr) {
		names[strings.ToLower(n)] = true
	}
	if len(names) == 0 {
		return text
	}
	tokens, err := query.Tokenize(text)
	if err != nil {
		return text
	}
	var b strings.Builder
	last := 0
	for i, tok := range tokens {
		if tok.End <= tok.Pos || tok.Quoted || !names[strings.ToLower(tok.Literal)] {
			continue
		}
		if tok.Type == query.TokenString {
			continue
		}
		if i+1 < len(tokens) && tokens[i+1].Type == query.TokenLParen {
			continue // a function call
		}
		if i > 0 && tokens[i-1].Type == query.TokenDot {
			continue
		}
		b.WriteString(text[last:tok.Pos])
		b.WriteString("`" + strings.ReplaceAll(tok.Literal, "`", "``") + "`")
		last = tok.End
	}
	b.WriteString(text[last:])
	return b.String()
}

// mysqlBitDefault writes a BIT column's default as MySQL shows it,
// b'101', when it was stored as a hex or number literal; ok is false for
// other columns and defaults.
func mysqlBitDefault(col *ColumnDef) (string, bool) {
	if !strings.HasPrefix(strings.ToUpper(strings.TrimSpace(col.SQLType)), "BIT") || col.Default == "" {
		return "", false
	}
	text := strings.TrimSpace(col.Default)
	for strings.HasPrefix(text, "(") && strings.HasSuffix(text, ")") {
		text = strings.TrimSpace(text[1 : len(text)-1])
	}
	var v uint64
	switch {
	case len(text) > 3 && (text[0] == 'X' || text[0] == 'x') && text[1] == '\'' && text[len(text)-1] == '\'':
		n, err := strconv.ParseUint(text[2:len(text)-1], 16, 64)
		if err != nil {
			return "", false
		}
		v = n
	case len(text) > 3 && (text[0] == 'B' || text[0] == 'b') && text[1] == '\'' && text[len(text)-1] == '\'':
		n, err := strconv.ParseUint(text[2:len(text)-1], 2, 64)
		if err != nil {
			return "", false
		}
		v = n
	default:
		n, err := strconv.ParseUint(text, 10, 64)
		if err != nil {
			return "", false
		}
		v = n
	}
	return "b'" + strconv.FormatUint(v, 2) + "'", true
}
