package catalog

import (
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// groupByJoinAliases replaces a GROUP BY name of a join that is a select
// alias, and no column of the joined tables, by the aliased expression:
// MySQL looks a GROUP BY name up among the FROM tables' columns first, then
// among the select aliases. `SELECT b.pk AS f ... FROM a JOIN b ... GROUP BY
// f` used to group by a column f resolved to (the first table's pk, or no
// grouping), returning a row per joined row. Statements over derived
// tables, views or CTEs are left alone: their columns are not known here.
func (c *Catalog) groupByJoinAliases(stmt *query.SelectStmt) *query.SelectStmt {
	if stmt == nil || len(stmt.Joins) == 0 || len(stmt.GroupBy) == 0 {
		return stmt
	}
	aliases := map[string]query.Expression{}
	for _, col := range stmt.Columns {
		if ae, ok := col.(*query.AliasExpr); ok && ae.Alias != "" {
			if _, star := ae.Expr.(*query.StarExpr); !star {
				aliases[strings.ToLower(ae.Alias)] = ae.Expr
			}
		}
	}
	if len(aliases) == 0 {
		return stmt
	}
	refs := []*query.TableRef{stmt.From}
	for _, j := range stmt.Joins {
		refs = append(refs, j.Table)
	}
	var defs []*TableDef
	for _, r := range refs {
		if r == nil || r.Subquery != nil || r.SubqueryStmt != nil || r.JoinGroup != nil || r.JSONTable != nil || r.Name == "" {
			return stmt
		}
		if _, isCTE := c.lookupCTEResult(r.Name); isCTE {
			return stmt
		}
		def, err := c.getTableLocked(r.Name)
		if err != nil {
			return stmt // a view or a missing table
		}
		defs = append(defs, def)
	}
	tableHas := func(name string) bool {
		for _, d := range defs {
			if d.GetColumnIndex(name) >= 0 {
				return true
			}
		}
		return false
	}
	var groupBy []query.Expression
	for i, gb := range stmt.GroupBy {
		id, ok := gb.(*query.Identifier)
		if !ok || strings.ContainsAny(id.Name, ".@") {
			continue
		}
		expr, isAlias := aliases[strings.ToLower(id.Name)]
		if !isAlias || tableHas(id.Name) || exprHasAggregate(expr) {
			continue
		}
		if groupBy == nil {
			groupBy = append([]query.Expression(nil), stmt.GroupBy...)
		}
		groupBy[i] = expr
	}
	if groupBy == nil {
		return stmt
	}
	out := *stmt
	out.GroupBy = groupBy
	return &out
}
