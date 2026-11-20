package engine

import (
	"fmt"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// MySQL expands a view's `*` and `t.*` when the view is created: a column
// added to the table later is not a column of the view, and one dropped
// makes the view invalid (1356). CobaltDB stored `SELECT *` and expanded it
// at every read, so the view grew columns. freezeViewStars expands them in
// the view's query and its stored text, for a plain SELECT over base tables
// (no WITH, set operation or NATURAL/USING join, whose star rules differ);
// other views keep their text.

// freezeViewStars returns viewQuery and the CREATE VIEW text with the
// select list's stars expanded; ok is false when the view is left as it
// is. A duplicate column name after expansion is MySQL's 1060.
func (db *DB) freezeViewStars(stmt *query.CreateViewStmt, viewQuery *query.SelectStmt) (*query.SelectStmt, string, bool, error) {
	if viewQuery == nil || len(stmt.Columns) > 0 || !db.readsBaseTablesOnly(viewQuery) {
		return nil, "", false, nil
	}
	stars := 0
	for _, c := range viewQuery.Columns {
		if _, ok := c.(*query.StarExpr); ok {
			stars++
		}
	}
	if stars == 0 {
		return nil, "", false, nil
	}
	type source struct{ ref, table string }
	sources := []source{{viewRefName(viewQuery.From), viewQuery.From.Name}}
	for _, j := range viewQuery.Joins {
		if j.Natural || len(j.Using) > 0 {
			return nil, "", false, nil
		}
		sources = append(sources, source{viewRefName(j.Table), j.Table.Name})
	}
	columnsOf := func(s source) ([]string, bool) {
		t, err := db.catalog.GetTable(s.table)
		if err != nil {
			return nil, false
		}
		var out []string
		for _, c := range t.Columns {
			if !c.Hidden && !c.Invisible {
				out = append(out, c.Name)
			}
		}
		return out, true
	}
	// The expansion of each star, in select-list order.
	var expansions [][]*query.QualifiedIdentifier
	frozen := *viewQuery
	frozen.Columns = nil
	frozen.ColumnText = nil
	for _, c := range viewQuery.Columns {
		star, ok := c.(*query.StarExpr)
		if !ok {
			frozen.Columns = append(frozen.Columns, c)
			continue
		}
		var items []*query.QualifiedIdentifier
		matched := false
		for _, s := range sources {
			if star.Table != "" && !strings.EqualFold(star.Table, s.ref) {
				continue
			}
			cols, ok := columnsOf(s)
			if !ok {
				return nil, "", false, nil
			}
			matched = true
			for _, col := range cols {
				items = append(items, &query.QualifiedIdentifier{Table: s.ref, Column: col})
			}
		}
		if !matched {
			return nil, "", false, nil
		}
		expansions = append(expansions, items)
		for _, it := range items {
			frozen.Columns = append(frozen.Columns, it)
		}
	}
	seen := map[string]bool{}
	for _, c := range frozen.Columns {
		name := viewItemName(c)
		if name == "" {
			continue
		}
		if seen[strings.ToLower(name)] {
			return nil, "", false, fmt.Errorf("Duplicate column name '%s'", name) //nolint:staticcheck // MySQL's message (1060)
		}
		seen[strings.ToLower(name)] = true
	}
	text, ok := spliceViewStars(stmt.RawSQL, expansions)
	if !ok {
		return nil, "", false, nil
	}
	return &frozen, text, true, nil
}

// viewRefName is the name a view's query refers to a table by.
func viewRefName(ref *query.TableRef) string {
	if ref.Alias != "" {
		return ref.Alias
	}
	return ref.Name
}

// viewItemName is the column name a select item gives the view ("" when
// it depends on the expression text).
func viewItemName(e query.Expression) string {
	switch x := e.(type) {
	case *query.AliasExpr:
		return x.Alias
	case *query.Identifier:
		return x.Name
	case *query.QualifiedIdentifier:
		return x.Column
	}
	return ""
}

// spliceViewStars replaces the stars of the main SELECT's select list in
// the CREATE VIEW text by their expansions; ok is false when the text's
// stars do not line up with them (the text is then kept).
func spliceViewStars(raw string, expansions [][]*query.QualifiedIdentifier) (string, bool) {
	if strings.TrimSpace(raw) == "" {
		return "", false
	}
	toks, err := query.Tokenize(raw)
	if err != nil {
		return "", false
	}
	// The view's query: the first SELECT after AS, which must follow it
	// directly (a WITH or parenthesized body is left alone).
	start := -1
	for i := 0; i+1 < len(toks); i++ {
		if toks[i].Type == query.TokenAs && toks[i+1].Type == query.TokenSelect {
			start = i + 1
			break
		}
		if toks[i].Type == query.TokenSelect {
			return "", false
		}
	}
	if start < 0 {
		return "", false
	}
	type span struct{ from, to int }
	var spans []span
	depth := 0
	for i := start + 1; i < len(toks); i++ {
		t := toks[i]
		switch t.Type {
		case query.TokenLParen:
			depth++
			continue
		case query.TokenRParen:
			depth--
			continue
		}
		if depth != 0 {
			continue
		}
		if t.Type == query.TokenFrom || t.Type == query.TokenEOF {
			break
		}
		if t.Type != query.TokenStar {
			continue
		}
		prev := toks[i-1]
		switch {
		case prev.Type == query.TokenDot && i >= 3:
			spans = append(spans, span{toks[i-2].Pos, t.End})
		case prev.Type == query.TokenSelect || prev.Type == query.TokenComma || prev.Type == query.TokenDistinct ||
			strings.EqualFold(prev.Literal, "ALL") || strings.EqualFold(prev.Literal, "DISTINCTROW"):
			spans = append(spans, span{t.Pos, t.End})
		}
	}
	if len(spans) != len(expansions) {
		return "", false
	}
	var b strings.Builder
	last := 0
	for i, s := range spans {
		if s.from < last || s.to > len(raw) || s.from >= s.to {
			return "", false
		}
		b.WriteString(raw[last:s.from])
		for k, it := range expansions[i] {
			if k > 0 {
				b.WriteByte(',')
			}
			b.WriteString(query.QuoteIdentifier(it.Table) + "." + query.QuoteIdentifier(it.Column))
		}
		last = s.to
	}
	b.WriteString(raw[last:])
	return b.String(), true
}

// invalidViewMessage is MySQL's 1356 text for view name (schema.view).
func invalidViewMessage(name string) string {
	return "View '" + name + "' references invalid table(s) or column(s) or function(s) or definer/invoker of view lack rights to use them"
}

// viewIsValid reports whether view name's query still resolves: its
// tables and columns exist (it runs with LIMIT 0, reading no rows).
func (db *DB) viewIsValid(name string) bool {
	v, err := db.catalog.GetView(name)
	if err != nil || v == nil {
		return false
	}
	probe := *v
	probe.Limit = &query.NumberLiteral{Value: 0, Raw: "0"}
	probe.Offset = nil
	_, _, err = db.catalog.Select(&probe, nil)
	return err == nil
}

// invalidViewError turns an unknown table or column error of a statement
// reading a view whose definition no longer resolves into MySQL's 1356
// naming the view: a column dropped from a view's table failed as
// "Unknown column" of the statement.
func (db *DB) invalidViewError(stmt query.Statement, err error) error {
	msg := strings.ToLower(err.Error())
	if !strings.Contains(msg, "column") && !strings.Contains(msg, "table") {
		return nil
	}
	if !strings.Contains(msg, "not found") && !strings.Contains(msg, "unknown") && !strings.Contains(msg, "doesn't exist") {
		return nil
	}
	for _, name := range query.TablesReadBy(stmt) {
		if _, verr := db.catalog.GetView(name); verr != nil {
			continue
		}
		if !db.viewIsValid(name) {
			return &invalidViewErr{view: name}
		}
	}
	return nil
}

// invalidViewErr is MySQL's 1356; the protocol adds the schema.
type invalidViewErr struct{ view string }

func (e *invalidViewErr) Error() string { return invalidViewMessage(e.view) }
