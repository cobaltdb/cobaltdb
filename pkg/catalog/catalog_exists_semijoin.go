package catalog

import (
	"strings"
	"sync"
	"sync/atomic"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Correlated EXISTS as a semi-join. `WHERE EXISTS (SELECT * FROM s WHERE
// s.id = t.s_id AND s.flag = 1)` ran the subquery once per outer row: its
// outer references substituted, then a full selectLocked (Snipe-IT's
// `Asset::RTD()` scope took 60 ms over 2,600 assets, MySQL 8). When the
// correlation is one equality between an outer column and an inner column
// and the rest of the subquery reads no outer value, the statement runs
// the rest once, `SELECT s.id FROM s WHERE s.flag = 1` (an uncorrelated
// subquery, cached for the statement; only its values are kept, read as an
// IN subquery's are, runInSubquery), and each outer row looks its value
// up in them: EXISTS is true exactly when some row equals it.
//
// Only SELECT calls use it (a read-only subquery cache: no write of the
// statement can change the inner result), and only numeric columns on
// both sides, whose equality is the value set's (no collation folding).

// existsPlan is the decorrelated form of one EXISTS subquery.
type existsPlan struct {
	inner    *query.SelectStmt // SELECT innerCol FROM ... WHERE rest
	outerIdx int               // the outer column's index in columns
	columns  []ColumnDef       // the outer layout the plan was made for
	// indexed: the inner column has an index (or is the primary key), so
	// the first outer rows probe it (probeRow) instead of building the
	// whole inner result: a LIMIT 20 page over 80k rows read all 40k
	// inner rows to answer 20 probes.
	indexed   bool
	innerC    query.Expression // the inner column
	probed    atomic.Int64     // probes made so far
	maxProbes int64            // probes before the inner result is built
	probeMu   sync.Mutex
	probe     *query.SelectStmt
	probeN    int // len(args) the probe was built for
}

// minExistsProbes is how many outer rows probe the inner index at least
// before the plan builds the inner result once and looks values up in it;
// a plan probes up to an eighth of the inner table's rows (building the
// result reads them all, a probe one index entry and its rows).
const minExistsProbes = 32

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
	if val == nil {
		return false, true, nil // NULL = y is never true
	}
	if plan.indexed && plan.probed.Load() < plan.maxProbes {
		cache.mu.Lock()
		_, built := cache.in[plan.inner]
		built = built || !cache.limited // a statement reading every row builds the result at once
		cache.mu.Unlock()
		if !built {
			plan.probed.Add(1)
			found, err := c.existsProbeRow(plan, val, ctx.Args)
			return found, true, err
		}
	}
	// The inner result is read as an IN subquery's: its values only,
	// through a row sink (catalog_in_subquery.go), not its rows.
	res, cached, err := c.runInSubquery(plan.inner, plan.inner, ctx.Args)
	if err != nil {
		return false, true, err
	}
	if res.vals.n == 0 {
		return false, true, nil
	}
	if cached && res.vals.n >= minInValueSetRows {
		return res.valueSet(foldNone).contains(val), true, nil
	}
	found := false
	res.vals.each(func(v interface{}) bool {
		found = predicateCompare(val, v) == 0
		return !found
	})
	return found, true, nil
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
	if _, isView := c.viewNamed(from.Name); isView {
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
	// changes nothing, and it holds no nested subquery (the resolver keeps
	// an unchanged one, but the plan stays with the plain shapes).
	probe := make([]interface{}, len(outerColumns))
	if rest != nil && hasSubqueriesInExpr(rest) {
		return nil
	}
	if subqueryChanged(inner, c.resolveOuterRefsForSubquery(inner, probe, outerColumns)) {
		return nil
	}
	plan := &existsPlan{inner: inner, outerIdx: outerIdx, columns: outerColumns, innerC: innerCol}
	if name := columnRefName(innerCol, table.Name, innerName); name != "" {
		single := len(table.PrimaryKey) == 1 && strings.EqualFold(table.PrimaryKey[0], name)
		plan.indexed = single || c.lookupIndexFor(table.Name, name) != ""
		plan.maxProbes = minExistsProbes
		if tree, ok := c.tableTrees[table.Name]; ok {
			if n := int64(tree.Size() / 8); n > plan.maxProbes {
				plan.maxProbes = n
			}
		}
	}
	return plan
}

// existsProbeRow answers EXISTS for one outer value through the inner
// column's index: SELECT 1 FROM inner WHERE innerCol = <val> AND rest
// LIMIT 1, the value passed as an extra argument.
func (c *Catalog) existsProbeRow(plan *existsPlan, val interface{}, args []interface{}) (bool, error) {
	plan.probeMu.Lock()
	if plan.probe == nil || plan.probeN != len(args) {
		cond := query.Expression(&query.BinaryExpr{Left: plan.innerC, Operator: query.TokenEq, Right: &query.PlaceholderExpr{Index: len(args)}})
		if plan.inner.Where != nil {
			cond = &query.BinaryExpr{Left: cond, Operator: query.TokenAnd, Right: plan.inner.Where}
		}
		plan.probe = &query.SelectStmt{
			From:    plan.inner.From,
			Columns: []query.Expression{&query.NumberLiteral{Value: 1, Raw: "1"}},
			Where:   cond,
			Limit:   &query.NumberLiteral{Value: 1, Raw: "1"},
		}
		plan.probeN = len(args)
	}
	probe := plan.probe
	plan.probeMu.Unlock()
	probeArgs := make([]interface{}, len(args)+1)
	copy(probeArgs, args)
	probeArgs[len(args)] = val
	_, rows, err := c.selectLocked(probe, probeArgs)
	if err != nil {
		return false, err
	}
	return len(rows) > 0, nil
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
