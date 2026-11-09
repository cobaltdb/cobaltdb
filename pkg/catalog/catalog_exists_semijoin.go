package catalog

import (
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Correlated EXISTS as a semi-join. `WHERE EXISTS (SELECT * FROM s WHERE
// s.id = t.s_id AND s.flag = 1)` ran the subquery once per outer row: its
// outer references substituted, then a full selectLocked (Snipe-IT's
// `Asset::RTD()` scope took 60 ms over 2,600 assets, MySQL 8). When the
// correlation is one equality between an outer column and an inner column
// and the rest of the subquery reads no outer value, the statement runs
// the rest once, `SELECT s.id FROM s WHERE s.flag = 1` (an uncorrelated
// subquery, cached like any other), and each outer row looks its value up
// in that result: EXISTS is true exactly when some row equals it.
//
// Only SELECT calls use it (a read-only subquery cache: no write of the
// statement can change the inner result), and only numeric columns on
// both sides, whose equality is the value set's (no collation folding).

// existsPlan is the decorrelated form of one EXISTS subquery.
type existsPlan struct {
	inner    *query.SelectStmt // SELECT innerCol FROM ... WHERE rest
	outerIdx int               // the outer column's index in columns
	columns  []ColumnDef       // the outer layout the plan was made for
}

// existsSemiJoin evaluates EXISTS (q) for the context's row through a
// plan, reporting ok=false when q does not qualify.
func (ctx *EvalContext) existsSemiJoin(q *query.SelectStmt) (exists, ok bool, err error) {
	c := ctx.Catalog
	if c == nil || len(ctx.Columns) == 0 || len(ctx.Row) != len(ctx.Columns) {
		return false, false, nil
	}
	v, has := c.subqueryCaches.Load(goroutineID())
	if !has {
		return false, false, nil
	}
	cache := v.(*subqueryCache)
	if !cache.readOnly {
		return false, false, nil
	}
	cache.mu.Lock()
	plan, planned := cache.exists[q]
	cache.mu.Unlock()
	if !planned {
		plan = c.planExistsSemiJoin(q, ctx.Columns)
		cache.mu.Lock()
		if cache.exists == nil {
			cache.exists = map[*query.SelectStmt]*existsPlan{}
		}
		cache.exists[q] = plan
		cache.mu.Unlock()
	}
	if plan == nil || !sameColumnLayout(plan.columns, ctx.Columns) {
		return false, false, nil
	}
	val := ctx.Row[plan.outerIdx]
	res, cached, err := c.runSubqueryResult(plan.inner, plan.inner, ctx.Args)
	if err != nil {
		return false, true, err
	}
	if val == nil || len(res.rows) == 0 {
		return false, true, nil // NULL = y is never true
	}
	if cached && len(res.rows) >= minInValueSetRows {
		return res.valueSet().contains(val), true, nil
	}
	for _, row := range res.rows {
		if len(row) > 0 && row[0] != nil && predicateCompare(val, row[0]) == 0 {
			return true, true, nil
		}
	}
	return false, true, nil
}

// sameColumnLayout reports whether a and b are the same column slice.
func sameColumnLayout(a, b []ColumnDef) bool {
	return len(a) == len(b) && (len(a) == 0 || &a[0] == &b[0])
}

// planExistsSemiJoin returns q's plan for the outer columns, or nil.
// Callers hold c.mu (shared).
func (c *Catalog) planExistsSemiJoin(q *query.SelectStmt, outerColumns []ColumnDef) *existsPlan {
	if q == nil || q.From == nil || q.Where == nil || len(q.Joins) > 0 ||
		len(q.GroupBy) > 0 || q.Having != nil || q.Limit != nil || q.Offset != nil ||
		q.Rollup || q.AsOf != nil || len(q.Into) > 0 || isForUpdate(q) {
		return nil
	}
	from := q.From
	if from.Subquery != nil || from.SubqueryStmt != nil || from.JoinGroup != nil || from.JSONTable != nil || from.Lateral {
		return nil
	}
	if _, isView := c.views[from.Name]; isView {
		return nil
	}
	if _, isCTE := c.lookupCTEResult(from.Name); isCTE {
		return nil
	}
	table, err := c.getTableLocked(from.Name)
	if err != nil || table.Type == "foreign" {
		return nil
	}
	for _, col := range q.Columns {
		var aggs []*query.FunctionCall
		collectAggregatesFromExpr(col, &aggs)
		if len(aggs) > 0 {
			return nil // one row whatever the WHERE finds
		}
		var windows []*query.WindowExpr
		query.CollectWindowExprs(col, &windows)
		if len(windows) > 0 {
			return nil
		}
	}
	innerName := from.Alias
	if innerName == "" {
		innerName = from.Name
	}

	// One conjunct inner.col = outer.col; the others read no outer value.
	conjuncts := andConjuncts(q.Where)
	corr := -1
	var innerCol query.Expression
	outerIdx := -1
	for i, cj := range conjuncts {
		be, isEq := cj.(*query.BinaryExpr)
		if !isEq || be.Operator != query.TokenEq {
			continue
		}
		in, out, okPair := c.existsEqualityPair(be, innerName, table, outerColumns)
		if !okPair {
			continue
		}
		if corr >= 0 {
			return nil // a second correlation: not one key
		}
		corr, innerCol, outerIdx = i, in, out
	}
	if corr < 0 {
		return nil
	}
	var rest query.Expression
	for i, cj := range conjuncts {
		if i == corr {
			continue
		}
		if rest == nil {
			rest = cj
		} else {
			rest = &query.BinaryExpr{Left: rest, Operator: query.TokenAnd, Right: cj}
		}
	}
	inner := &query.SelectStmt{From: q.From, Columns: []query.Expression{innerCol}, Where: rest}
	// The rest must not read the outer row: resolving it against any row
	// changes nothing (nested subqueries count as changed).
	probe := make([]interface{}, len(outerColumns))
	if subqueryChanged(inner, resolveOuterRefsInQueryScoped(inner, probe, outerColumns, c.outerUnqualifiedNames(inner, outerColumns))) {
		return nil
	}
	return &existsPlan{inner: inner, outerIdx: outerIdx, columns: outerColumns}
}

// existsEqualityPair matches `inner.col = outer.col` (either order): the
// inner side a numeric column of table named by innerName (or
// unqualified), the outer side a qualified numeric column of the outer
// row, found the way resolveOuterRefsInExpr finds it.
func (c *Catalog) existsEqualityPair(be *query.BinaryExpr, innerName string, table *TableDef, outerColumns []ColumnDef) (query.Expression, int, bool) {
	for _, sides := range [2][2]query.Expression{{be.Left, be.Right}, {be.Right, be.Left}} {
		innerExpr, outerExpr := sides[0], sides[1]
		var colName string
		switch e := innerExpr.(type) {
		case *query.QualifiedIdentifier:
			if !strings.EqualFold(e.Table, innerName) {
				continue
			}
			colName = e.Column
		case *query.Identifier:
			if strings.Contains(e.Name, ".") {
				continue
			}
			colName = e.Name
		default:
			continue
		}
		innerDef := columnByName(table, colName)
		if innerDef == nil || !numericStorage(innerDef.Type) {
			continue
		}
		oq, isQualified := outerExpr.(*query.QualifiedIdentifier)
		if !isQualified || strings.EqualFold(oq.Table, innerName) {
			continue
		}
		idx := -1
		for i, col := range outerColumns {
			if strings.EqualFold(col.sourceTbl, oq.Table) && strings.EqualFold(col.Name, oq.Column) {
				idx = i
				break
			}
		}
		if idx < 0 {
			for i, col := range outerColumns {
				if strings.EqualFold(col.Name, oq.Column) {
					idx = i
					break
				}
			}
		}
		if idx < 0 || !numericStorage(outerColumns[idx].Type) {
			continue
		}
		return &query.QualifiedIdentifier{Table: innerName, Column: innerDef.Name}, idx, true
	}
	return nil, -1, false
}

// numericStorage reports a column storage class whose values are numbers.
func numericStorage(t string) bool {
	return t == "INTEGER" || t == "REAL" || t == "BOOLEAN"
}
