package catalog

import (
	"sync"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// MySQL merges a derived table (or view, or CTE reference) into the
// query reading it when it can, and then keeps the derived query's ORDER
// BY only where the outer query block takes it over: a block that is not
// grouped or aggregated, has no DISTINCT, HAVING or ORDER BY of its own
// and reads the derived table alone. Otherwise the ORDER BY is ignored
// and the rows come in the order the tables are read, so SELECT
// GROUP_CONCAT(c) FROM (SELECT c FROM t ORDER BY c DESC) d lists c in
// table order. A derived query MySQL materializes instead (GROUP BY,
// DISTINCT, LIMIT, aggregates, ...) keeps its order.

// ignoredDerivedOrders holds derived queries whose ORDER BY their outer
// query block ignores (markIgnoredDerivedOrders); selectBlock runs them
// without it.
var ignoredDerivedOrders sync.Map

// markIgnoredDerivedOrders marks the derived queries of stmt's FROM
// clause whose ORDER BY MySQL ignores, until the returned function runs.
// The choice depends on the statement's shape only, so goroutines running
// one statement mark alike.
func markIgnoredDerivedOrders(stmt *query.SelectStmt) func() {
	if stmt == nil || stmt.From == nil {
		return func() {}
	}
	refs := make([]*query.TableRef, 0, 1+len(stmt.Joins))
	refs = append(refs, stmt.From)
	for _, j := range stmt.Joins {
		if j != nil {
			refs = append(refs, j.Table)
		}
	}
	takesOrder := len(refs) == 1 && outerTakesDerivedOrder(stmt)
	var marked []*query.SelectStmt
	for _, ref := range refs {
		if takesOrder {
			continue
		}
		for sel := orderedDerivedSelect(ref); sel != nil; sel = inheritedOrderSource(sel) {
			if len(sel.OrderBy) > 0 {
				ignoredDerivedOrders.Store(sel, struct{}{})
				marked = append(marked, sel)
			}
		}
	}
	if len(marked) == 0 {
		return func() {}
	}
	return func() {
		for _, sel := range marked {
			ignoredDerivedOrders.Delete(sel)
		}
	}
}

// withoutIgnoredOrder is stmt, or a copy without its ORDER BY when its
// outer query ignores it.
func withoutIgnoredOrder(stmt *query.SelectStmt) *query.SelectStmt {
	if stmt == nil || len(stmt.OrderBy) == 0 {
		return stmt
	}
	if _, ok := ignoredDerivedOrders.Load(stmt); !ok {
		return stmt
	}
	cp := *stmt
	cp.OrderBy = nil
	return &cp
}

// outerTakesDerivedOrder reports an outer block that takes over the
// ORDER BY of the derived table it reads.
func outerTakesDerivedOrder(stmt *query.SelectStmt) bool {
	if len(stmt.GroupBy) > 0 || stmt.Distinct || stmt.Having != nil || len(stmt.OrderBy) > 0 || stmt.Rollup {
		return false
	}
	for _, e := range stmt.Columns {
		if exprHasAggregate(e) || exprHasWindow(e) {
			return false
		}
	}
	return true
}

// orderedDerivedSelect is the query of a derived table MySQL merges, or
// nil (no derived table, a set operation or WITH query, or a query MySQL
// materializes).
func orderedDerivedSelect(ref *query.TableRef) *query.SelectStmt {
	if ref == nil {
		return nil
	}
	sel := ref.Subquery
	if ref.SubqueryStmt != nil {
		sel, _ = ref.SubqueryStmt.(*query.SelectStmt)
	}
	if sel == nil || !mergeableDerived(sel) {
		return nil
	}
	return sel
}

// inheritedOrderSource is the derived query whose ORDER BY sel takes
// over (sel reads it alone and has no order of its own), or nil.
func inheritedOrderSource(sel *query.SelectStmt) *query.SelectStmt {
	if len(sel.OrderBy) > 0 || len(sel.Joins) > 0 || !outerTakesDerivedOrder(sel) {
		return nil
	}
	return orderedDerivedSelect(sel.From)
}

// mergeableDerived reports a derived query MySQL merges into the query
// reading it: one reading a table, without grouping, aggregates, window
// functions, DISTINCT, LIMIT or subqueries in its select list.
func mergeableDerived(sel *query.SelectStmt) bool {
	if sel.From == nil || len(sel.GroupBy) > 0 || sel.Distinct || sel.Having != nil || sel.Limit != nil ||
		sel.Offset != nil || sel.Rollup || isLockingRead(sel) {
		return false
	}
	for _, e := range sel.Columns {
		if exprHasAggregate(e) || exprHasWindow(e) || hasSubqueriesInExpr(e) {
			return false
		}
	}
	return true
}

// viewWithoutIgnoredOrder is view, or a copy without its ORDER BY when
// the outer query stmt reading it ignores it (views are shared between
// statements, so they are not marked).
func viewWithoutIgnoredOrder(stmt, view *query.SelectStmt) *query.SelectStmt {
	if len(view.OrderBy) == 0 || !mergeableDerived(view) || (len(stmt.Joins) == 0 && outerTakesDerivedOrder(stmt)) {
		return view
	}
	cp := *view
	cp.OrderBy = nil
	return &cp
}
