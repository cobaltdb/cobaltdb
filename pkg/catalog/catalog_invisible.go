package catalog

import (
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Invisible columns (MySQL 8.0.23): a column declared INVISIBLE is left
// out of SELECT * and of an INSERT without a column list, and is read and
// written when named. Hidden columns (functional index parts) are
// invisible too and absent from metadata. The rewrites run only once some
// table has such a column (Catalog.invisibleColumns).

func (t *TableDef) hasInvisibleColumns() bool {
	for i := range t.Columns {
		if t.Columns[i].Invisible {
			return true
		}
	}
	return false
}

// visibleColumnNames lists the columns SELECT * and positional INSERT use.
func (t *TableDef) visibleColumnNames() []string {
	out := make([]string, 0, len(t.Columns))
	for i := range t.Columns {
		if !t.Columns[i].Invisible {
			out = append(out, t.Columns[i].Name)
		}
	}
	return out
}

// insertWithVisibleColumns gives an INSERT without a column list the
// table's visible columns.
func (c *Catalog) insertWithVisibleColumns(stmt *query.InsertStmt, table *TableDef) *query.InsertStmt {
	if len(stmt.Columns) > 0 || !c.invisibleColumns.Load() || !table.hasInvisibleColumns() {
		return stmt
	}
	cp := *stmt
	cp.Columns = table.visibleColumnNames()
	return &cp
}

// expandInvisibleStars replaces the * of a SELECT reading a table with
// invisible columns by its visible columns. A query with USING or NATURAL
// joins is left alone (their * merges columns).
func (c *Catalog) expandInvisibleStars(stmt *query.SelectStmt) *query.SelectStmt {
	if !c.invisibleColumns.Load() || stmt.From == nil {
		return stmt
	}
	hasStar := false
	for _, col := range stmt.Columns {
		if _, ok := col.(*query.StarExpr); ok {
			hasStar = true
			break
		}
	}
	if !hasStar {
		return stmt
	}
	type source struct {
		ref   string
		table *TableDef // nil: not a base table with invisible columns
	}
	var sources []source
	add := func(r *query.TableRef) {
		if r == nil {
			return
		}
		name := r.Alias
		if name == "" {
			name = r.Name
		}
		var t *TableDef
		if r.Subquery == nil && r.SubqueryStmt == nil && r.JoinGroup == nil && r.JSONTable == nil {
			if _, isCTE := c.lookupCTEResult(r.Name); !isCTE {
				if def, err := c.getTableLocked(r.Name); err == nil && def.hasInvisibleColumns() {
					t = def
				}
			}
		}
		sources = append(sources, source{ref: name, table: t})
	}
	add(stmt.From)
	for _, j := range stmt.Joins {
		if j == nil {
			continue
		}
		if len(j.Using) > 0 || j.Natural {
			return stmt
		}
		add(j.Table)
	}
	found := false
	for _, s := range sources {
		if s.table != nil {
			found = true
		}
	}
	if !found {
		return stmt
	}
	expand := func(s source) []query.Expression {
		if s.table == nil {
			return []query.Expression{&query.StarExpr{Table: s.ref}}
		}
		var out []query.Expression
		for _, name := range s.table.visibleColumnNames() {
			out = append(out, &query.QualifiedIdentifier{Table: s.ref, Column: name})
		}
		return out
	}
	cp := *stmt
	cp.Columns = nil
	var texts []string
	for i, col := range stmt.Columns {
		star, ok := col.(*query.StarExpr)
		var items []query.Expression
		switch {
		case !ok:
			items = []query.Expression{col}
		case star.Table == "":
			if len(sources) == 1 {
				items = expand(sources[0])
				if sources[0].table == nil {
					items = []query.Expression{col}
				}
			} else {
				for _, s := range sources {
					items = append(items, expand(s)...)
				}
			}
		default:
			items = []query.Expression{col}
			for _, s := range sources {
				if strings.EqualFold(s.ref, star.Table) {
					items = expand(s)
					break
				}
			}
		}
		cp.Columns = append(cp.Columns, items...)
		if stmt.ColumnText != nil {
			for k := range items {
				text := ""
				if k == 0 && i < len(stmt.ColumnText) && len(items) == 1 && items[0] == col {
					text = stmt.ColumnText[i]
				}
				texts = append(texts, text)
			}
		}
	}
	if stmt.ColumnText != nil {
		cp.ColumnText = texts
	}
	return &cp
}

// hiddenColumnType is the storage class of a functional index part: its
// values are stored as the expression computes them, so the index keys of
// a lookup (functionalIndexWhere) match them.
const hiddenColumnType = "ANY"

// keyPartsSQL prints an index's columns for SHOW CREATE TABLE: a hidden
// column as its expression in parentheses, as MySQL prints a functional
// key part.
func keyPartsSQL(t *TableDef, cols, options []string) string {
	parts := make([]string, len(cols))
	for i, name := range cols {
		parts[i] = mysqlQuote(name)
		if idx := t.GetColumnIndex(name); idx >= 0 && t.Columns[idx].Hidden {
			parts[i] = "(" + mysqlGeneratedText(t.Columns[idx].Generated) + ")"
		}
		if i < len(options) {
			parts[i] += options[i] // "(10)", " DESC"
		}
	}
	return strings.Join(parts, ",")
}

// functionalIndexWhere rewrites, for index selection only, each part of a
// WHERE that is the expression of one of table's functional index parts
// into a reference to its hidden column, so LOWER(email) = ? finds the
// index on (LOWER(email)). Rows are still checked against the original
// WHERE.
func functionalIndexWhere(table *TableDef, where query.Expression, qualifiers []string) query.Expression {
	if table == nil || where == nil {
		return where
	}
	exprs := map[string]string{}
	for i := range table.Columns {
		if table.Columns[i].Hidden && table.Columns[i].Generated != "" {
			exprs[table.Columns[i].Generated] = table.Columns[i].Name
		}
	}
	if len(exprs) == 0 {
		return where
	}
	// The expression as the index stores it: references qualified by the
	// table or an alias read unqualified.
	lookup := func(e query.Expression) (string, bool) {
		text := exprToSQL(e)
		if name, ok := exprs[text]; ok {
			return name, true
		}
		for _, q := range qualifiers {
			if q != "" {
				text = strings.ReplaceAll(text, q+".", "")
			}
		}
		name, ok := exprs[text]
		return name, ok
	}
	var rewrite func(e query.Expression) query.Expression
	rewrite = func(e query.Expression) query.Expression {
		switch x := e.(type) {
		case *query.FunctionCall, *query.JSONPathExpr, *query.CastExpr:
			if name, ok := lookup(e); ok {
				return &query.Identifier{Name: name}
			}
		case *query.BinaryExpr:
			if name, ok := lookup(e); ok {
				return &query.Identifier{Name: name}
			}
			l, r := rewrite(x.Left), rewrite(x.Right)
			if l != x.Left || r != x.Right {
				return &query.BinaryExpr{Left: l, Operator: x.Operator, Right: r}
			}
		case *query.InExpr:
			if inner := rewrite(x.Expr); inner != x.Expr {
				cp := *x
				cp.Expr = inner
				return &cp
			}
		case *query.BetweenExpr:
			if inner := rewrite(x.Expr); inner != x.Expr {
				cp := *x
				cp.Expr = inner
				return &cp
			}
		case *query.LikeExpr:
			if inner := rewrite(x.Expr); inner != x.Expr {
				cp := *x
				cp.Expr = inner
				return &cp
			}
		}
		return e
	}
	return rewrite(where)
}
