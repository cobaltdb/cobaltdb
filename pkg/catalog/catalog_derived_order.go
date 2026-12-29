package catalog

import (
	"strings"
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
func (c *Catalog) markIgnoredDerivedOrders(stmt *query.SelectStmt) func() {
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
	var narrowed *query.SelectStmt
	if len(refs) == 1 {
		if sel := orderedDerivedSelect(refs[0]); sel != nil {
			if items := c.outerReadItems(stmt, refs[0].Alias, sel); items != nil {
				narrowedDerived.Store(sel, items)
				narrowed = sel
			}
		}
	}
	var marked []*query.SelectStmt
	for _, ref := range refs {
		if takesOrder {
			continue
		}
		for sel := orderedDerivedSelect(ref); sel != nil; sel = inheritedOrderSource(sel) {
			// Marked with or without an ORDER BY: a view it reads takes
			// over the ignoring too (viewWithoutIgnoredOrder).
			ignoredDerivedOrders.Store(sel, struct{}{})
			marked = append(marked, sel)
		}
	}
	if len(marked) == 0 && narrowed == nil {
		return func() {}
	}
	return func() {
		for _, sel := range marked {
			ignoredDerivedOrders.Delete(sel)
		}
		if narrowed != nil {
			narrowedDerived.Delete(narrowed)
		}
	}
}

// withoutIgnoredOrder is stmt, or a copy without its ORDER BY when its
// outer query ignores it, and with the select items its outer query does
// not read as NULLs (narrowedDerived). A copy's dropped ORDER BY columns
// still count as read for its covering index (blockExtraReads) until the
// returned function runs.
func withoutIgnoredOrder(stmt *query.SelectStmt) (*query.SelectStmt, func()) {
	if stmt == nil {
		return stmt, func() {}
	}
	_, orderIgnored := ignoredDerivedOrders.Load(stmt)
	ignored := orderIgnored && len(stmt.OrderBy) > 0
	keepV, narrow := narrowedDerived.Load(stmt)
	if !ignored && !narrow && !orderIgnored {
		return stmt, func() {}
	}
	cp := *stmt
	if narrow {
		cp.Columns = keepV.([]query.Expression)
	}
	done := func() {}
	if orderIgnored && cp.From != nil && cp.From.Subquery == nil && cp.From.SubqueryStmt == nil {
		// A view it reads ignores its ORDER BY too (viewWithoutIgnoredOrder;
		// the copy is copied again as it runs).
		key := extraReadKey(cp.From)
		viewOrdersIgnored.Store(key, struct{}{})
		done = func() { viewOrdersIgnored.Delete(key) }
	}
	if !ignored {
		return &cp, done
	}
	cp.OrderBy = nil
	extra := noteBlockExtraReads(&cp, orderByColumnNames(stmt.OrderBy))
	return &cp, func() { extra(); done() }
}

// viewOrdersIgnored holds the views (by goroutine and the name they are
// read by) a running derived query reads whose order its outer query
// ignores (withoutIgnoredOrder).
var viewOrdersIgnored sync.Map

// narrowedDerived holds, for a merged derived query, its select list as
// MySQL reads it once merged (markIgnoredDerivedOrders): a star expanded,
// the items its outer query block does not read NULL, so they do not keep
// a covering index from serving it.
var narrowedDerived sync.Map

// outerReadItems is the select list of the merged derived query sel
// (alias alias) with the plain column items its outer query stmt does not
// read as NULLs, or nil when it reads them all or the items cannot be
// told apart. A star of its one base table is expanded first; items its
// own ORDER BY names are kept. Called under c.mu.
func (c *Catalog) outerReadItems(stmt *query.SelectStmt, alias string, sel *query.SelectStmt) []query.Expression {
	if alias == "" || isLockingRead(stmt) || isLockingRead(sel) {
		return nil
	}
	items := c.expandDerivedStar(sel)
	cols := make([]ColumnDef, len(items))
	plain := make([]bool, len(items))
	for i, e := range items {
		name := derivedItemName(e)
		if name == "" {
			return nil
		}
		cols[i] = ColumnDef{Name: name}
		switch unaliased(e).(type) {
		case *query.Identifier, *query.QualifiedIdentifier:
			plain[i] = true
		}
	}
	// The outer block's names, not the derived query's own.
	outer := *stmt
	outer.From = &query.TableRef{Name: alias, Alias: alias}
	read := joinReadColumns(&outer, alias, cols)
	if read == nil {
		return nil
	}
	ordered := map[string]bool{}
	for _, name := range orderByColumnNames(sel.OrderBy) {
		ordered[strings.ToLower(name)] = true
	}
	out := make([]query.Expression, len(items))
	narrowed := false
	for i, e := range items {
		out[i] = e
		if read[i] || !plain[i] || ordered[strings.ToLower(cols[i].Name)] || ordered[strings.ToLower(derivedSourceName(e))] {
			continue
		}
		out[i] = &query.AliasExpr{Expr: &query.NullLiteral{}, Alias: cols[i].Name}
		narrowed = true
	}
	if !narrowed {
		return nil
	}
	return out
}

// expandDerivedStar is sel's select list with an unqualified star over its
// one base table replaced by the table's visible columns.
func (c *Catalog) expandDerivedStar(sel *query.SelectStmt) []query.Expression {
	if len(sel.Joins) > 0 || sel.From == nil || sel.From.Subquery != nil || sel.From.SubqueryStmt != nil {
		return sel.Columns
	}
	var out []query.Expression
	for i, e := range sel.Columns {
		star, ok := e.(*query.StarExpr)
		if !ok || star.Table != "" {
			if out != nil {
				out = append(out, e)
			}
			continue
		}
		table, err := c.getTableLocked(strings.ToLower(sel.From.Name))
		if err != nil || table.Type == "foreign" {
			return sel.Columns
		}
		if out == nil {
			out = append(out, sel.Columns[:i]...)
		}
		for _, col := range table.Columns {
			if !col.Invisible && !col.Hidden {
				out = append(out, &query.Identifier{Name: col.Name})
			}
		}
	}
	if out == nil {
		return sel.Columns
	}
	return out
}

// derivedItemName is the column name a derived query's select item gives
// its outer query, or "" (a star, an unnamed expression).
func derivedItemName(e query.Expression) string {
	switch x := e.(type) {
	case *query.AliasExpr:
		return x.Alias
	case *query.Identifier:
		if !strings.Contains(x.Name, ".") {
			return x.Name
		}
	case *query.QualifiedIdentifier:
		return x.Column
	}
	return ""
}

// derivedSourceName is the column a plain select item reads, or "".
func derivedSourceName(e query.Expression) string {
	switch x := unaliased(e).(type) {
	case *query.Identifier:
		return x.Name
	case *query.QualifiedIdentifier:
		return x.Column
	}
	return ""
}

// orderByColumnNames lists the column names an ORDER BY reads (a
// qualified name by its column).
func orderByColumnNames(order []*query.OrderByExpr) []string {
	var names []string
	for _, ob := range order {
		if ob == nil {
			continue
		}
		walkColumnRefs(ob.Expr, func(e query.Expression) {
			switch x := e.(type) {
			case *query.Identifier:
				names = append(names, x.Name)
			case *query.QualifiedIdentifier:
				names = append(names, x.Column)
			}
		})
	}
	return names
}

// blockExtraReads holds, for a query block, the columns MySQL counts as
// read although the block no longer names them: those of the ORDER BY it
// dropped (MySQL marks them read before it removes the clause), which
// keep a covering index that lacks them from serving it
// (coveringReadOrder).
var blockExtraReads sync.Map

// noteBlockExtraReads records names as read by stmt until the returned
// function runs.
func noteBlockExtraReads(stmt *query.SelectStmt, names []string) func() {
	if len(names) == 0 || stmt.From == nil {
		return func() {}
	}
	key := extraReadKey(stmt.From)
	blockExtraReads.Store(key, names)
	return func() { blockExtraReads.Delete(key) }
}

// blockReadKey keys blockExtraReads: the goroutine running the block and
// the name its table is read by (the statement is copied as it runs).
type blockReadKey struct {
	gid  int64
	name string
}

// extraReadKey is the blockExtraReads key of a block reading from.
func extraReadKey(from *query.TableRef) blockReadKey {
	name := from.Alias
	if name == "" {
		name = from.Name
	}
	return blockReadKey{gid: goroutineID(), name: strings.ToLower(name)}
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
	if len(view.OrderBy) == 0 || !mergeableDerived(view) {
		return view
	}
	if len(stmt.Joins) == 0 && outerTakesDerivedOrder(stmt) {
		// stmt takes the view's order over, unless its own outer query
		// ignores stmt's order (a derived query reading the view).
		if _, ignored := viewOrdersIgnored.Load(extraReadKey(stmt.From)); !ignored || len(stmt.OrderBy) > 0 {
			return view
		}
	}
	cp := *view
	cp.OrderBy = nil
	return &cp
}
