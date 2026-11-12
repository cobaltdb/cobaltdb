package catalog

import (
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// orderedVariableAssignments makes select items that assign user
// variables see the rows in ORDER BY order, as MySQL 8.4 evaluates them:
// `SET @r = 0; SELECT id, @r := @r + 1 AS rnk FROM t ORDER BY score DESC`
// numbers the rows as returned (the ranking idiom). The select list was
// evaluated while scanning and the rows sorted afterwards, so the numbers
// followed the table order. The statement is rewritten to
// SELECT <items> FROM (SELECT * FROM t WHERE ... ORDER BY ... LIMIT ...)
// AS t, whose outer projection runs over the sorted rows. Only a single
// base table without grouping, DISTINCT, aggregates, windows or locking,
// and an ORDER BY naming no select alias or position, is rewritten.
func (c *Catalog) orderedVariableAssignments(stmt *query.SelectStmt) (*query.SelectStmt, bool) {
	if len(stmt.OrderBy) == 0 || stmt.From == nil || stmt.From.Name == "" || stmt.From.Subquery != nil ||
		stmt.From.SubqueryStmt != nil || stmt.From.JoinGroup != nil || stmt.From.JSONTable != nil || len(stmt.Joins) > 0 ||
		len(stmt.GroupBy) > 0 || stmt.Having != nil || stmt.Distinct || stmt.Rollup || stmt.Locking != nil || len(stmt.Into) > 0 {
		return stmt, false
	}
	assigns := false
	aliases := map[string]bool{}
	for _, col := range stmt.Columns {
		if ae, ok := col.(*query.AliasExpr); ok {
			aliases[strings.ToLower(ae.Alias)] = true
		}
		var aggs []*query.FunctionCall
		collectAggregatesFromExpr(col, &aggs)
		var wins []*query.WindowExpr
		query.CollectWindowExprs(col, &wins)
		if len(aggs) > 0 || len(wins) > 0 {
			return stmt, false
		}
		if query.ExprAssignsUserVariables(col) {
			assigns = true
		}
	}
	if !assigns {
		return stmt, false
	}
	for _, ob := range stmt.OrderBy {
		switch e := ob.Expr.(type) {
		case *query.NumberLiteral:
			return stmt, false // a select list position
		case *query.Identifier:
			if aliases[strings.ToLower(e.Name)] {
				return stmt, false
			}
		}
		if query.ExprAssignsUserVariables(ob.Expr) {
			return stmt, false
		}
	}
	table, err := c.getTableLocked(stmt.From.Name)
	if err != nil {
		return stmt, false // views and CTEs keep their path
	}
	for _, col := range table.Columns {
		if col.Invisible || col.Hidden {
			return stmt, false
		}
	}
	name := stmt.From.Alias
	if name == "" {
		name = stmt.From.Name
	}
	from := *stmt.From
	inner := &query.SelectStmt{
		Columns: []query.Expression{&query.StarExpr{}},
		From:    &from,
		Where:   stmt.Where,
		OrderBy: stmt.OrderBy,
		Limit:   stmt.Limit,
		Offset:  stmt.Offset,
	}
	outer := *stmt
	outer.From = &query.TableRef{Name: name, Alias: name, Subquery: inner}
	outer.Where, outer.OrderBy, outer.Limit, outer.Offset = nil, nil, nil, nil
	return &outer, true
}
