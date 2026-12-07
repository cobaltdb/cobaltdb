package catalog

import "github.com/cobaltdb/cobaltdb/pkg/query"

// numberConstantsNotOrdinals returns stmt with each GROUP BY and ORDER BY
// item that is a number literal but no column position (a decimal or
// exponent literal such as 1.0 or 1e0, a negative number:
// query.ConstantNumberItem) wrapped as n + 0 (notAnOrdinal), so that no
// later step reads it as a position: MySQL sorts and groups by it as the
// constant it is. A position written past 2147483647 that names a column
// by its low 32 bits (query.OrdinalPosition: 4294967297 is 1) is replaced
// by a literal of that position keeping the written text, so the steps
// reading the literal's value see the position and a 1054 still names it
// as written. stmt itself is not changed; it is returned as it is when it
// has no such item.
func numberConstantsNotOrdinals(stmt *query.SelectStmt) *query.SelectStmt {
	if stmt == nil {
		return stmt
	}
	var groupBy []query.Expression
	for i, g := range stmt.GroupBy {
		if r, changed := ordinalItem(g); changed {
			if groupBy == nil {
				groupBy = append([]query.Expression(nil), stmt.GroupBy...)
			}
			groupBy[i] = r
		}
	}
	var orderBy []*query.OrderByExpr
	for i, ob := range stmt.OrderBy {
		if ob == nil {
			continue
		}
		if r, changed := ordinalItem(ob.Expr); changed {
			if orderBy == nil {
				orderBy = append([]*query.OrderByExpr(nil), stmt.OrderBy...)
			}
			o := *ob
			o.Expr = r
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

// ordinalItem returns the replacement of a GROUP BY or ORDER BY item that
// numberConstantsNotOrdinals rewrites, and whether it rewrites it.
func ordinalItem(e query.Expression) (query.Expression, bool) {
	if query.ConstantNumberItem(e) {
		return notAnOrdinal(e), true
	}
	n, ok := e.(*query.NumberLiteral)
	if !ok {
		return e, false
	}
	pos, ok := query.OrdinalPosition(n)
	if !ok || pos == 0 || float64(pos) == n.Value {
		return e, false
	}
	return &query.NumberLiteral{Value: float64(pos), Raw: n.Raw}, true
}
