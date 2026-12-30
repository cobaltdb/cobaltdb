package catalog

import (
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Window references and select aliases (#62). MySQL 8.4 and 8.0 resolve a
// window function's arguments, and its qualified PARTITION BY / ORDER BY
// names, to the source's columns: SELECT w AS v, SUM(v) OVER () sums v,
// not w (evalWindowExprOnRow passes over aliases, selectColInfo.aliasesOther).
// A bare PARTITION BY / window ORDER BY name over a base table (or a join
// of base tables) is the source column too, but over a derived table, a
// view or a CTE it is the select item of that alias:
//
//	SELECT w AS v, ROW_NUMBER() OVER (ORDER BY v) FROM dwa           -- by dwa.v
//	SELECT w AS v, ROW_NUMBER() OVER (ORDER BY v) FROM (...) d       -- by w
//
// windowKeysReadAliases writes those aliases' expressions into the keys of
// a statement over such a source, so that the evaluation reads source
// columns everywhere.

// windowKeysReadAliases returns stmt with every bare PARTITION BY and
// window ORDER BY name that is both a select alias of another expression
// and a column of the source (sourceHas) replaced by the alias's
// expression. Aliases of windows or aggregates are left alone, and so are
// names inside larger key expressions (MySQL reads only a bare name as a
// select item). stmt is not changed: the items rewritten are copies.
func windowKeysReadAliases(stmt *query.SelectStmt, sourceHas func(string) bool) *query.SelectStmt {
	if stmt == nil || sourceHas == nil {
		return stmt
	}
	var aliases map[string]query.Expression
	for _, col := range stmt.Columns {
		ae, ok := col.(*query.AliasExpr)
		if !ok || ae.Alias == "" || !sourceHas(ae.Alias) {
			continue
		}
		switch e := ae.Expr.(type) {
		case *query.Identifier:
			if strings.EqualFold(e.Name, ae.Alias) {
				continue
			}
		case *query.QualifiedIdentifier:
			if strings.EqualFold(e.Column, ae.Alias) {
				continue
			}
		}
		if query.ExprContainsWindow(ae.Expr) {
			continue
		}
		var aggs []*query.FunctionCall
		collectAggregatesFromExpr(ae.Expr, &aggs)
		if len(aggs) > 0 {
			continue
		}
		key := strings.ToLower(ae.Alias)
		if aliases == nil {
			aliases = make(map[string]query.Expression)
		}
		if _, seen := aliases[key]; !seen {
			aliases[key] = ae.Expr
		}
	}
	if aliases == nil {
		return stmt
	}
	aliasFor := func(e query.Expression) (query.Expression, bool) {
		id, ok := e.(*query.Identifier)
		if !ok {
			return nil, false
		}
		ex, ok := aliases[strings.ToLower(id.Name)]
		return ex, ok
	}
	needs := func(e query.Expression) bool {
		var ws []*query.WindowExpr
		query.CollectWindowExprs(e, &ws)
		for _, w := range ws {
			for _, p := range w.PartitionBy {
				if _, ok := aliasFor(p); ok {
					return true
				}
			}
			for _, ob := range w.OrderBy {
				if ob != nil {
					if _, ok := aliasFor(ob.Expr); ok {
						return true
					}
				}
			}
		}
		return false
	}
	rewrite := func(e query.Expression) query.Expression {
		cp := query.CloneExpression(e)
		var ws []*query.WindowExpr
		query.CollectWindowExprs(cp, &ws)
		for _, w := range ws {
			for i, p := range w.PartitionBy {
				if ex, ok := aliasFor(p); ok {
					w.PartitionBy[i] = query.CloneExpression(ex)
				}
			}
			for _, ob := range w.OrderBy {
				if ob == nil {
					continue
				}
				if ex, ok := aliasFor(ob.Expr); ok {
					ob.Expr = query.CloneExpression(ex)
				}
			}
		}
		return cp
	}
	var out *query.SelectStmt
	orderCopied := false
	for i, col := range stmt.Columns {
		if !needs(col) {
			continue
		}
		if out == nil {
			cp := *stmt
			cp.Columns = append([]query.Expression(nil), stmt.Columns...)
			out = &cp
		}
		out.Columns[i] = rewrite(col)
	}
	for i, ob := range stmt.OrderBy {
		if ob == nil || !needs(ob.Expr) {
			continue
		}
		if out == nil {
			cp := *stmt
			out = &cp
		}
		if !orderCopied {
			out.OrderBy = append([]*query.OrderByExpr(nil), stmt.OrderBy...)
			orderCopied = true
		}
		item := *ob
		item.Expr = rewrite(ob.Expr)
		out.OrderBy[i] = &item
	}
	if out == nil {
		return stmt
	}
	return out
}

// baseTableRef reports whether the FROM table named name (its alias, else
// its name) of stmt is a base table: not a derived table, a view, a CTE or
// another per-query result set.
func (c *Catalog) baseTableRef(stmt *query.SelectStmt, name string) bool {
	if stmt == nil || name == "" {
		return false
	}
	var ref *query.TableRef
	if stmt.From != nil && strings.EqualFold(refAlias(stmt.From), name) {
		ref = stmt.From
	}
	for _, j := range stmt.Joins {
		if ref == nil && j != nil && j.Table != nil && strings.EqualFold(refAlias(j.Table), name) {
			ref = j.Table
		}
	}
	if ref == nil || ref.Subquery != nil || ref.SubqueryStmt != nil || ref.JoinGroup != nil {
		return false
	}
	if _, ok := c.lookupCTEResult(ref.Name); ok {
		return false
	}
	if _, ok := c.viewNamed(ref.Name); ok {
		return false
	}
	_, ok := c.tables[ref.Name]
	return ok
}

// viewColumnNamed returns whether a name is a column of an inlined view
// (plain column references and stars over its tables). A star over
// something else counts every name as a column: the substitution then
// gives the alias's value, which an unresolved key read anyway.
func (c *Catalog) viewColumnNamed(view *query.SelectStmt) func(string) bool {
	names := make(map[string]bool)
	all := false
	refs := []*query.TableRef{view.From}
	for _, j := range view.Joins {
		if j != nil {
			refs = append(refs, j.Table)
		}
	}
	for _, col := range view.Columns {
		switch e := col.(type) {
		case *query.Identifier:
			names[strings.ToLower(e.Name)] = true
		case *query.QualifiedIdentifier:
			names[strings.ToLower(e.Column)] = true
		case *query.StarExpr:
			for _, ref := range refs {
				if ref == nil || (e.Table != "" && !strings.EqualFold(e.Table, refAlias(ref))) {
					continue
				}
				def, err := c.getTableLocked(ref.Name)
				if err != nil || ref.Subquery != nil || ref.SubqueryStmt != nil {
					all = true
					continue
				}
				for _, cd := range def.Columns {
					names[strings.ToLower(cd.Name)] = true
				}
			}
		default:
			all = true
		}
	}
	return func(name string) bool {
		return all || names[strings.ToLower(name)]
	}
}
