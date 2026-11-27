package catalog

import (
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// MySQL stores a view's query in a canonical form, which SHOW CREATE VIEW
// and information_schema.VIEWS.VIEW_DEFINITION print: every column
// qualified by its table (`db`.`t`.`c` in VIEWS, `t`.`c` in SHOW CREATE
// VIEW, `alias`.`c` for an aliased table), every select item named (`expr
// AS `name``), joins parenthesized with on((cond)), keywords and functions
// in lower case, COUNT(*) as count(0). Schema tools (Liquibase's
// generate-changelog, Atlas) compare these texts; CobaltDB printed the
// text as written, and VIEWS printed a subquery as a Go pointer
// (&{0x...}). mysqlViewDefinition writes the canonical form for the shapes
// it knows (single SELECTs over base tables and views, joins with ON,
// scalar/EXISTS/IN subqueries) and reports false for others, which keep
// the stored text.

type viewScopeTable struct {
	qual    string          // `alias`, or `db`.`table` / `table`
	names   []string        // lower-case names a qualifier may use
	columns map[string]bool // lower-case column names
	order   []string        // column names in table order (for *)
}

type viewScope struct {
	tables  []viewScopeTable
	aliases map[string]bool // select item names (HAVING, ORDER BY)
	outer   *viewScope
}

type viewWriter struct {
	c        *Catalog
	schema   string // "" leaves tables unqualified
	scope    *viewScope
	byAlias  bool // HAVING / ORDER BY: a select item name wins over columns
	depth    int
	viewName string
}

// mysqlViewDefinitionLocked is view name's canonical query text (with
// table names qualified by schema when it is not ""); ok is false for a
// shape it does not write. Callers hold c.mu.
func (c *Catalog) mysqlViewDefinitionLocked(name, schema string) (string, bool) {
	sel := c.views[name]
	if sel == nil {
		return "", false
	}
	w := &viewWriter{c: c, schema: schema, viewName: name}
	return w.selectText(sel, nil)
}

func (w *viewWriter) tableQual(name string) string {
	if w.schema != "" {
		return mysqlQuote(w.schema) + "." + mysqlQuote(name)
	}
	return mysqlQuote(name)
}

// scopeTable describes a FROM table: a base table or another view.
func (w *viewWriter) scopeTable(ref *query.TableRef) (viewScopeTable, bool) {
	if ref == nil || ref.Subquery != nil || ref.SubqueryStmt != nil || ref.JoinGroup != nil || ref.JSONTable != nil || ref.Lateral || len(ref.Partitions) > 0 {
		return viewScopeTable{}, false
	}
	st := viewScopeTable{columns: map[string]bool{}}
	if t := w.c.tables[ref.Name]; t != nil {
		for _, col := range t.Columns {
			if col.Hidden {
				continue
			}
			st.columns[strings.ToLower(col.Name)] = true
			st.order = append(st.order, col.Name)
		}
	} else if v := w.c.views[ref.Name]; v != nil && !strings.EqualFold(ref.Name, w.viewName) {
		names, ok := viewOutputNames(v)
		if !ok {
			return viewScopeTable{}, false
		}
		for _, n := range names {
			st.columns[strings.ToLower(n)] = true
			st.order = append(st.order, n)
		}
	} else {
		return viewScopeTable{}, false
	}
	if ref.Alias != "" {
		st.qual = mysqlQuote(ref.Alias)
		st.names = []string{strings.ToLower(ref.Alias)}
	} else {
		st.qual = w.tableQual(ref.Name)
		st.names = []string{strings.ToLower(ref.Name)}
	}
	return st, true
}

// viewOutputNames are the column names a view's query gives.
func viewOutputNames(sel *query.SelectStmt) ([]string, bool) {
	var names []string
	for i, col := range sel.Columns {
		switch e := col.(type) {
		case *query.AliasExpr:
			names = append(names, e.Alias)
		case *query.Identifier:
			names = append(names, e.Name)
		case *query.QualifiedIdentifier:
			names = append(names, e.Column)
		default:
			if i < len(sel.ColumnText) && sel.ColumnText[i] != "" {
				names = append(names, sel.ColumnText[i])
			} else {
				return nil, false
			}
		}
	}
	return names, true
}

func (w *viewWriter) tableText(ref *query.TableRef) string {
	text := w.tableQual(ref.Name)
	if ref.Alias != "" {
		text += " " + mysqlQuote(ref.Alias)
	}
	return text
}

// selectText writes sel in MySQL's canonical form within outer.
func (w *viewWriter) selectText(sel *query.SelectStmt, outer *viewScope) (string, bool) {
	if sel == nil || w.depth > 16 || sel.AsOf != nil || sel.Locking != nil || len(sel.Into) > 0 || sel.Outfile != nil || sel.Rollup || sel.CalcFoundRows {
		return "", false
	}
	w.depth++
	defer func() { w.depth-- }()
	scope := &viewScope{outer: outer, aliases: map[string]bool{}}
	var from string
	if sel.From != nil {
		st, ok := w.scopeTable(sel.From)
		if !ok {
			return "", false
		}
		scope.tables = append(scope.tables, st)
		from = w.tableText(sel.From)
	}
	for _, j := range sel.Joins {
		if j == nil || j.Natural || len(j.Using) > 0 {
			return "", false
		}
		st, ok := w.scopeTable(j.Table)
		if !ok {
			return "", false
		}
		scope.tables = append(scope.tables, st)
	}
	saved := w.scope
	w.scope = scope
	defer func() { w.scope = saved }()
	for _, j := range sel.Joins {
		kind := "join"
		switch j.Type {
		case query.TokenLeft:
			kind = "left join"
		case query.TokenRight:
			kind = "right join"
		case query.TokenCross, query.TokenInner, query.TokenJoin, 0:
		default:
			return "", false
		}
		from = "(" + from + " " + kind + " " + w.tableText(j.Table)
		if j.Condition != nil {
			cond, ok := w.exprText(j.Condition)
			if !ok {
				return "", false
			}
			from += " on(" + cond + ")"
		}
		from += ")"
	}

	var items []string
	for i, col := range sel.Columns {
		if star, ok := col.(*query.StarExpr); ok {
			for _, st := range scope.tables {
				if star.Table != "" && !containsFold(st.names, star.Table) {
					continue
				}
				for _, c := range st.order {
					items = append(items, st.qual+"."+mysqlQuote(c)+" AS "+mysqlQuote(c))
					scope.aliases[strings.ToLower(c)] = true
				}
			}
			continue
		}
		expr, name := col, ""
		if a, ok := col.(*query.AliasExpr); ok {
			expr, name = a.Expr, a.Alias
		}
		if name == "" {
			switch e := expr.(type) {
			case *query.Identifier:
				name = e.Name
			case *query.QualifiedIdentifier:
				name = e.Column
			default:
				if i < len(sel.ColumnText) && sel.ColumnText[i] != "" {
					name = sel.ColumnText[i]
				} else {
					return "", false
				}
			}
		}
		text, ok := w.exprText(expr)
		if !ok {
			return "", false
		}
		if w.depth == 1 {
			text += " AS " + mysqlQuote(name) // a subquery's items keep no names
		}
		items = append(items, text)
		scope.aliases[strings.ToLower(name)] = true
	}
	if len(items) == 0 {
		return "", false
	}
	out := "select "
	if sel.Distinct {
		out += "distinct "
	}
	out += strings.Join(items, ",")
	if from != "" {
		out += " from " + from
	}
	if sel.Where != nil {
		text, ok := w.exprText(sel.Where)
		if !ok {
			return "", false
		}
		out += " where " + text
	}
	if len(sel.GroupBy) > 0 {
		parts := make([]string, len(sel.GroupBy))
		for i, g := range sel.GroupBy {
			text, ok := w.exprText(g)
			if !ok {
				return "", false
			}
			parts[i] = text
		}
		out += " group by " + strings.Join(parts, ",")
	}
	w.byAlias = true
	defer func() { w.byAlias = false }()
	if sel.Having != nil {
		text, ok := w.exprText(sel.Having)
		if !ok {
			return "", false
		}
		out += " having " + text
	}
	if len(sel.OrderBy) > 0 {
		parts := make([]string, len(sel.OrderBy))
		for i, o := range sel.OrderBy {
			if o == nil || o.NullsSpecified {
				return "", false
			}
			expr := o.Expr
			if n, ok := expr.(*query.NumberLiteral); ok && n.Raw != "" && !strings.ContainsAny(n.Raw, ".eE") {
				// ORDER BY 2 is the second item's expression.
				k := int(n.Value)
				if k < 1 || k > len(sel.Columns) {
					return "", false
				}
				expr = sel.Columns[k-1]
				if a, ok := expr.(*query.AliasExpr); ok {
					expr = a.Expr
				}
				w.byAlias = false
			}
			text, ok := w.exprText(expr)
			w.byAlias = true
			if !ok {
				return "", false
			}
			if o.Desc {
				text += " desc"
			}
			parts[i] = text
		}
		out += " order by " + strings.Join(parts, ",")
	}
	if sel.Limit != nil {
		limit, ok := w.exprText(sel.Limit)
		if !ok {
			return "", false
		}
		if sel.Offset != nil {
			off, ok := w.exprText(sel.Offset)
			if !ok {
				return "", false
			}
			limit = off + "," + limit
		}
		out += " limit " + limit
	}
	return out, true
}

func (w *viewWriter) exprText(expr query.Expression) (string, bool) {
	var b strings.Builder
	if !writeCanonicalExprCtx(&b, w, expr) {
		return "", false
	}
	return b.String(), true
}

// writeExpr writes what a view's text needs beyond a generated column's:
// qualified columns, select item names and subqueries. done is false for
// other expressions, which the canonical writer handles.
func (w *viewWriter) writeExpr(b *strings.Builder, expr query.Expression) (done, ok bool) {
	switch e := expr.(type) {
	case *query.Identifier:
		name := e.Name
		if strings.HasPrefix(name, "@") || strings.Contains(name, ".") {
			return true, false
		}
		lower := strings.ToLower(name)
		if w.byAlias && w.scope != nil && w.scope.aliases[lower] {
			b.WriteString(mysqlQuote(name))
			return true, true
		}
		for s := w.scope; s != nil; s = s.outer {
			for _, st := range s.tables {
				if st.columns[lower] {
					b.WriteString(st.qual + "." + mysqlQuote(name))
					return true, true
				}
			}
		}
		if w.scope != nil && w.scope.aliases[lower] {
			b.WriteString(mysqlQuote(name))
			return true, true
		}
		return true, false
	case *query.QualifiedIdentifier:
		lower := strings.ToLower(e.Table)
		for s := w.scope; s != nil; s = s.outer {
			for _, st := range s.tables {
				if containsFold(st.names, lower) {
					b.WriteString(st.qual + "." + mysqlQuote(e.Column))
					return true, true
				}
			}
		}
		return true, false
	case *query.SubqueryExpr:
		text, ok := w.subquery(e.Query)
		if !ok {
			return true, false
		}
		b.WriteString("(" + text + ")")
		return true, true
	case *query.ExistsExpr:
		text, ok := w.subquery(e.Subquery)
		if !ok {
			return true, false
		}
		if e.Not {
			b.WriteString("exists(" + text + ") is false") // MySQL's NOT EXISTS
		} else {
			b.WriteString("exists(" + text + ")")
		}
		return true, true
	case *query.InExpr:
		if e.Subquery == nil {
			return false, false
		}
		if e.Compare != 0 || e.All {
			return true, false
		}
		left, ok := w.exprText(e.Expr)
		if !ok {
			return true, false
		}
		text, ok := w.subquery(e.Subquery)
		if !ok {
			return true, false
		}
		op := " in "
		if e.Not {
			op = " not in "
		}
		b.WriteString(left + op + "(" + text + ")") // no parentheses around a subquery IN
		return true, true
	case *query.BinaryExpr:
		if e.Operator != query.TokenAnd && e.Operator != query.TokenOr {
			return false, false
		}
		// AND/OR chains are one condition: (a and b and c).
		var parts []query.Expression
		var flatten func(x query.Expression)
		flatten = func(x query.Expression) {
			if be, ok := x.(*query.BinaryExpr); ok && be.Operator == e.Operator {
				flatten(be.Left)
				flatten(be.Right)
				return
			}
			parts = append(parts, x)
		}
		flatten(e)
		op := " and "
		if e.Operator == query.TokenOr {
			op = " or "
		}
		b.WriteByte('(')
		for i, part := range parts {
			if i > 0 {
				b.WriteString(op)
			}
			text, ok := w.exprText(part)
			if !ok {
				return true, false
			}
			b.WriteString(text)
		}
		b.WriteByte(')')
		return true, true
	case *query.AliasExpr, *query.StarExpr:
		return true, false
	}
	return false, false
}

func (w *viewWriter) subquery(sel *query.SelectStmt) (string, bool) {
	saved := w.byAlias
	w.byAlias = false
	defer func() { w.byAlias = saved }()
	return w.selectText(sel, w.scope)
}

// viewDefinitionLocked is VIEWS.VIEW_DEFINITION: the canonical text with
// tables qualified by schema, else the query as stored.
func (c *Catalog) viewDefinitionLocked(name, schema string) string {
	if text, ok := c.mysqlViewDefinitionLocked(name, schema); ok {
		return text
	}
	if m := viewBodyPattern.FindStringSubmatch(c.viewSQL[name]); m != nil {
		return m[2]
	}
	return selectStmtToSQL(c.views[name])
}
