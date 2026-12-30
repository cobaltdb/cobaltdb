package catalog

import (
	"strconv"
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
	aliases map[string]query.Expression // select item names and expressions (HAVING, ORDER BY)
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
	if body, ok := viewBodyBeforeColumnList(c.viewSQL[name]); ok {
		sel = body
	}
	w := &viewWriter{c: c, schema: schema, viewName: name}
	if u := wrappedSetOp(sel); u != nil {
		return w.setOpText(u)
	}
	return w.selectText(sel, nil, true)
}

// viewBodyBeforeColumnList is the query of a view created with a column
// list, CREATE VIEW v (a, b) AS ..., parsed again from its stored text:
// MySQL writes the query's own item names, which the parse of the whole
// statement replaced by the list's.
func viewBodyBeforeColumnList(sql string) (*query.SelectStmt, bool) {
	m := viewBodyPattern.FindStringSubmatch(sql)
	if m == nil || m[1] == "" {
		return nil, false
	}
	body := viewCheckOptionRe.ReplaceAllString(m[2], "")
	stmt, err := query.Parse(body)
	if err != nil {
		return nil, false
	}
	sel, ok := stmt.(*query.SelectStmt)
	return sel, ok
}

// viewColumnListSQL writes a view's column list, (a, `b c`), as MySQL
// does: `a`,`b c`.
func viewColumnListSQL(list string) string {
	inner := strings.TrimSpace(list)
	inner = strings.TrimSuffix(strings.TrimPrefix(inner, "("), ")")
	var names []string
	var cur strings.Builder
	var quote byte
	for i := 0; i < len(inner); i++ {
		ch := inner[i]
		switch {
		case quote != 0:
			if ch == quote {
				if i+1 < len(inner) && inner[i+1] == quote {
					cur.WriteByte(ch)
					i++
					continue
				}
				quote = 0
				continue
			}
			cur.WriteByte(ch)
		case ch == '`' || ch == '"':
			quote = ch
		case ch == ',':
			names = append(names, strings.TrimSpace(cur.String()))
			cur.Reset()
		default:
			cur.WriteByte(ch)
		}
	}
	names = append(names, strings.TrimSpace(cur.String()))
	for i, n := range names {
		names[i] = mysqlQuote(n)
	}
	return "(" + strings.Join(names, ",") + ")"
}

// wrappedSetOp is the set operation a view over one is stored as
// (SELECT * FROM (set operation) AS __derived_n), or nil.
func wrappedSetOp(sel *query.SelectStmt) *query.UnionStmt {
	if sel == nil || sel.From == nil || len(sel.Joins) > 0 || sel.Where != nil || len(sel.Columns) != 1 ||
		!strings.HasPrefix(sel.From.Alias, "__derived") {
		return nil
	}
	if star, ok := sel.Columns[0].(*query.StarExpr); !ok || star.Table != "" {
		return nil
	}
	u, _ := sel.From.SubqueryStmt.(*query.UnionStmt)
	return u
}

// setOpText writes a UNION (MySQL's: each branch with named items).
func (w *viewWriter) setOpText(u *query.UnionStmt) (string, bool) {
	if u.Op != query.SetOpUnion || len(u.OrderBy) > 0 || u.Limit != nil || u.Offset != nil {
		return "", false
	}
	side := func(st query.Statement) (string, bool) {
		switch x := st.(type) {
		case *query.SelectStmt:
			return w.selectText(x, nil, true)
		case *query.UnionStmt:
			return w.setOpText(x)
		}
		return "", false
	}
	left, ok := side(u.Left)
	if !ok {
		return "", false
	}
	right, ok := side(u.Right)
	if !ok {
		return "", false
	}
	op := " union "
	if u.All {
		op = " union all "
	}
	return left + op + right, true
}

func (w *viewWriter) tableQual(name string) string {
	if w.schema != "" {
		return mysqlQuote(w.schema) + "." + mysqlQuote(name)
	}
	return mysqlQuote(name)
}

// scopeTable describes a FROM table: a base table or another view.
func (w *viewWriter) scopeTable(ref *query.TableRef) (viewScopeTable, bool) {
	if ref == nil || ref.SubqueryStmt != nil || ref.JoinGroup != nil || ref.JSONTable != nil || ref.Lateral || len(ref.Partitions) > 0 {
		return viewScopeTable{}, false
	}
	st := viewScopeTable{columns: map[string]bool{}}
	if ref.Subquery != nil {
		// A derived table: its columns are its query's item names.
		if ref.Alias == "" {
			return viewScopeTable{}, false
		}
		names, ok := viewOutputNames(ref.Subquery)
		if !ok {
			return viewScopeTable{}, false
		}
		for _, n := range names {
			st.columns[strings.ToLower(n)] = true
			st.order = append(st.order, n)
		}
		st.qual = mysqlQuote(ref.Alias)
		st.names = []string{strings.ToLower(ref.Alias)}
		return st, true
	}
	if t := w.c.tables[ref.Name]; t != nil {
		for _, col := range t.Columns {
			if col.Hidden {
				continue
			}
			st.columns[strings.ToLower(col.Name)] = true
			st.order = append(st.order, col.Name)
		}
	} else if v := w.c.viewOf(ref.Name); v != nil && !strings.EqualFold(ref.Name, w.viewName) {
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

func (w *viewWriter) tableText(ref *query.TableRef) (string, bool) {
	if ref.Subquery != nil {
		saved := w.scope
		w.scope = nil // a derived table sees no outer columns
		text, ok := w.selectText(ref.Subquery, nil, true)
		w.scope = saved
		if !ok {
			return "", false
		}
		return "(" + text + ") " + mysqlQuote(ref.Alias), true
	}
	text := w.tableQual(ref.Name)
	if ref.Alias != "" {
		text += " " + mysqlQuote(ref.Alias)
	}
	return text, true
}

// selectText writes sel in MySQL's canonical form within outer; named
// gives its items AS names (not in expression subqueries).
func (w *viewWriter) selectText(sel *query.SelectStmt, outer *viewScope, named bool) (string, bool) {
	if sel == nil || w.depth > 16 || sel.AsOf != nil || sel.Locking != nil || len(sel.Into) > 0 || sel.Outfile != nil || sel.Rollup || sel.CalcFoundRows {
		return "", false
	}
	w.depth++
	defer func() { w.depth-- }()
	scope := &viewScope{outer: outer, aliases: map[string]query.Expression{}}
	var from string
	if sel.From != nil {
		st, ok := w.scopeTable(sel.From)
		if !ok {
			return "", false
		}
		scope.tables = append(scope.tables, st)
		if from, ok = w.tableText(sel.From); !ok {
			return "", false
		}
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
		jt, ok := w.tableText(j.Table)
		if !ok {
			return "", false
		}
		from = "(" + from + " " + kind + " " + jt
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
					item := st.qual + "." + mysqlQuote(c)
					if named {
						item += " AS " + mysqlQuote(c)
					}
					items = append(items, item)
					scope.aliases[strings.ToLower(c)] = &query.QualifiedIdentifier{Table: st.names[0], Column: c}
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
		if named {
			text += " AS " + mysqlQuote(name) // a subquery's items keep no names
		}
		items = append(items, text)
		scope.aliases[strings.ToLower(name)] = expr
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
				// ORDER BY 2 is the second item's expression; a position
				// past 2147483647 is its low 32 bits (query.OrdinalPosition:
				// 4294967298 is the second item).
				k, _ := query.OrdinalPosition(n)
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
		if w.byAlias && w.scope != nil {
			if item, ok := w.scope.aliases[lower]; ok {
				switch item.(type) {
				case *query.Identifier, *query.QualifiedIdentifier:
					// A column item: MySQL writes the column itself.
					if item != expr {
						w.byAlias = false
						text, ok := w.exprText(item)
						w.byAlias = true
						if ok {
							b.WriteString(text)
							return true, true
						}
					}
				default:
					b.WriteString(mysqlQuote(name))
					return true, true
				}
			}
		}
		for s := w.scope; s != nil; s = s.outer {
			for _, st := range s.tables {
				if st.columns[lower] {
					b.WriteString(st.qual + "." + mysqlQuote(name))
					return true, true
				}
			}
		}
		if w.scope != nil {
			if _, ok := w.scope.aliases[lower]; ok {
				b.WriteString(mysqlQuote(name))
				return true, true
			}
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
	case *query.WindowExpr:
		text, ok := w.windowText(e)
		if !ok {
			return true, false
		}
		b.WriteString(text)
		return true, true
	case *query.AliasExpr, *query.StarExpr:
		return true, false
	}
	return false, false
}

// windowText is MySQL's printing of a window function: upper-case clause
// keywords, each clause followed by a space, a frame always as BETWEEN,
// and a space after the closing parenthesis (`rank() OVER () `).
func (w *viewWriter) windowText(e *query.WindowExpr) (string, bool) {
	if e.Filter != nil {
		return "", false
	}
	saved := w.byAlias
	w.byAlias = false
	defer func() { w.byAlias = saved }()
	fn, ok := w.exprText(&query.FunctionCall{Name: e.Function, Args: e.Args})
	if !ok {
		return "", false
	}
	var b strings.Builder
	b.WriteString(fn + " OVER (")
	if len(e.PartitionBy) > 0 {
		parts := make([]string, len(e.PartitionBy))
		for i, p := range e.PartitionBy {
			if parts[i], ok = w.exprText(p); !ok {
				return "", false
			}
		}
		b.WriteString("PARTITION BY " + strings.Join(parts, ",") + " ")
	}
	if len(e.OrderBy) > 0 {
		parts := make([]string, len(e.OrderBy))
		for i, o := range e.OrderBy {
			if o.NullsSpecified {
				return "", false
			}
			if parts[i], ok = w.exprText(o.Expr); !ok {
				return "", false
			}
			if o.Desc {
				parts[i] += " desc"
			}
		}
		b.WriteString("ORDER BY " + strings.Join(parts, ",") + " ")
	}
	if f := e.Frame; f != nil {
		start, ok := windowBoundText(f.Start)
		if !ok {
			return "", false
		}
		end := "CURRENT ROW"
		if f.End != nil {
			if end, ok = windowBoundText(f.End); !ok {
				return "", false
			}
		}
		// MySQL's frame ends the clause list without a trailing space.
		text := strings.TrimSuffix(b.String(), " ")
		b.Reset()
		b.WriteString(text + " " + strings.ToUpper(f.Mode) + " BETWEEN " + start + " AND " + end)
	}
	b.WriteString(") ")
	return b.String(), true
}

func windowBoundText(bound *query.WindowFrameBound) (string, bool) {
	if bound == nil || bound.Unit != "" || bound.Fraction != 0 || bound.Param != nil {
		return "", false
	}
	switch bound.Type {
	case "UNBOUNDED_PRECEDING":
		return "UNBOUNDED PRECEDING", true
	case "UNBOUNDED_FOLLOWING":
		return "UNBOUNDED FOLLOWING", true
	case "CURRENT_ROW":
		return "CURRENT ROW", true
	case "PRECEDING", "FOLLOWING":
		return strconv.Itoa(bound.Offset) + " " + bound.Type, true
	}
	return "", false
}

func (w *viewWriter) subquery(sel *query.SelectStmt) (string, bool) {
	saved := w.byAlias
	w.byAlias = false
	defer func() { w.byAlias = saved }()
	return w.selectText(sel, w.scope, false)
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
