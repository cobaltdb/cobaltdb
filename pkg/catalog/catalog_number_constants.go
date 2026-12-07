package catalog

import "github.com/cobaltdb/cobaltdb/pkg/query"

// numberConstantsNotOrdinals returns stmt with each GROUP BY and ORDER BY
// item that is a number literal but no column position (a decimal or
// exponent literal such as 1.0 or 1e0, a negative number:
// query.ConstantNumberItem) wrapped as n + 0 (notAnOrdinal), so that no
// later step reads it as a position: MySQL sorts and groups by it as the
// constant it is. stmt itself is not changed; it is returned as it is when
// it has no such item.
func numberConstantsNotOrdinals(stmt *query.SelectStmt) *query.SelectStmt {
	if stmt == nil {
		return stmt
	}
	var groupBy []query.Expression
	for i, g := range stmt.GroupBy {
		if query.ConstantNumberItem(g) {
			if groupBy == nil {
				groupBy = append([]query.Expression(nil), stmt.GroupBy...)
			}
			groupBy[i] = notAnOrdinal(g)
		}
	}
	var orderBy []*query.OrderByExpr
	for i, ob := range stmt.OrderBy {
		if ob != nil && query.ConstantNumberItem(ob.Expr) {
			if orderBy == nil {
				orderBy = append([]*query.OrderByExpr(nil), stmt.OrderBy...)
			}
			o := *ob
			o.Expr = notAnOrdinal(ob.Expr)
			orderBy[i] = &o
		}
	}
	if groupBy == nil && orderBy == nil {
		return stmt
	}
	cp := *stmt
	if groupBy != nil {
		cp.GroupBy = groupBy
	}
	if orderBy != nil {
		cp.OrderBy = orderBy
	}
	return &cp
}
