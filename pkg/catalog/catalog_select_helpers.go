package catalog

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
	"github.com/cobaltdb/cobaltdb/pkg/security"
)

type applySelectPostProcessParams struct {
	rows              [][]interface{}
	selectCols        []selectColInfo
	stmt              *query.SelectStmt
	args              []interface{}
	returnColumns     []string
	hiddenOrderByCols int
	hasWindowFuncs    bool
	windowFullRows    [][]interface{}
	table             *TableDef
	backwardTies      bool // reverse the key-ordered rows before a DESC sort
	filesort          *filesortPlan
}

func (cat *Catalog) applySelectPostProcess(p applySelectPostProcessParams) ([]string, [][]interface{}) {
	rows := p.rows
	returnColumns := p.returnColumns
	fullRowRLSApplied := false

	if cat.enableRLS && cat.rlsManager != nil && p.stmt.From != nil && p.table != nil && len(p.windowFullRows) == len(rows) {
		rlsCtx := cat.currentRLSCtx()
		if rlsCtx == nil {
			rlsCtx = context.Background()
		}
		// The identity decision belongs to checkRowAccessLocked, which denies
		// an empty identity and allows an explicit privileged bypass. Gating
		// on a non-empty user here made a missing identity skip filtering
		// entirely (fail open).
		if cat.rlsManager.IsEnabled(p.stmt.From.Name) {
			filteredRows := make([][]interface{}, 0, len(rows))
			filteredFullRows := make([][]interface{}, 0, len(p.windowFullRows))
			for i, fullRow := range p.windowFullRows {
				allowed, err := cat.checkRowAccessLocked(rlsCtx, p.stmt.From.Name, p.table.Columns, fullRow, security.PolicySelect)
				if err != nil {
					return nil, nil
				}
				if allowed {
					filteredRows = append(filteredRows, rows[i])
					filteredFullRows = append(filteredFullRows, fullRow)
				}
			}
			rows = filteredRows
			p.windowFullRows = filteredFullRows
			fullRowRLSApplied = true
		}
	}

	if p.hasWindowFuncs {
		rows = cat.evaluateWindowFunctions(rows, p.selectCols, p.table, p.stmt, p.args, p.windowFullRows)
	}

	if len(p.stmt.OrderBy) > 0 {
		if p.backwardTies && !p.hasWindowFuncs {
			// The rows are in key order and the sort is stable: reversed
			// first, tied rows come out in descending key order.
			for i, j := 0, len(rows)-1; i < j; i, j = i+1, j-1 {
				rows[i], rows[j] = rows[j], rows[i]
			}
		}
		if sorted, ok := cat.filesortRows(rows, p.selectCols, p.stmt.OrderBy, p.filesort); ok && !p.backwardTies {
			rows = sorted
		} else {
			rows = cat.applyOrderBy(rows, p.selectCols, p.stmt.OrderBy)
		}
	}

	if p.stmt.Distinct && !cat.distinctInScan(p.stmt, p.hasWindowFuncs) { // else done by the scan
		visibleCols := len(p.selectCols)
		if p.hiddenOrderByCols > 0 {
			visibleCols = len(p.selectCols) - p.hiddenOrderByCols
		}
		seen := make(map[string]bool)
		var distinctRows [][]interface{}
		for _, row := range rows {
			visibleSlice := row
			if visibleCols < len(row) {
				visibleSlice = row[:visibleCols]
			}
			key := rowKeyForDedup(foldSelectedRow(visibleSlice, p.selectCols))
			if !seen[key] {
				seen[key] = true
				distinctRows = append(distinctRows, row)
			}
		}
		rows = distinctRows
	}

	if p.hiddenOrderByCols > 0 {
		rows = stripHiddenCols(rows, len(p.selectCols), p.hiddenOrderByCols)
	}

	if p.stmt.Offset != nil {
		offsetVal, err := evaluateExpression(cat, nil, nil, p.stmt.Offset, p.args)
		if err == nil {
			if offset, ok := toInt(offsetVal); ok && offset > 0 {
				if offset >= len(rows) {
					rows = nil
				} else {
					rows = rows[offset:]
				}
			}
		}
	}

	if p.stmt.Limit != nil {
		limitVal, err := evaluateExpression(cat, nil, nil, p.stmt.Limit, p.args)
		if err == nil {
			if limit, ok := toInt(limitVal); ok && limit >= 0 && int(limit) <= len(rows) {
				rows = rows[:limit]
			}
		}
	}

	if !fullRowRLSApplied && cat.enableRLS && cat.rlsManager != nil && p.stmt.From != nil {
		rlsCtx := cat.currentRLSCtx()
		if rlsCtx == nil {
			rlsCtx = context.Background()
		}
		// applyRLSFilterInternal filters on the supplied identity and does not
		// know about the bypass. Under bypass, selectNeedsFullRowsForRLS is
		// false so this fallback runs instead of the full-row branch, and
		// running it with an empty user silently dropped every row - which is
		// why `cobaltdb-cli dump` once emitted no INSERTs at all.
		if rlsBypassed(rlsCtx) {
			return returnColumns, rows
		}
		user, roles := rlsContext(rlsCtx)
		{
			cols, filteredRows, rlsErr := cat.applyRLSFilterInternal(rlsCtx, p.stmt.From.Name, returnColumns, rows, user, roles)
			if rlsErr != nil {
				return nil, nil
			}
			returnColumns = cols
			rows = filteredRows
		}
	}

	return returnColumns, rows
}

type cteResult struct {
	cols []string
	rows [][]interface{}
	err  error
}

func (cat *Catalog) handleCTEResult(stmt *query.SelectStmt, args []interface{}, cteRes *cteResultSet) (cteResult, bool) {
	if len(stmt.Joins) != 0 {
		return cteResult{}, false
	}

	hasWindowFuncs := false
	for _, col := range stmt.Columns {
		if query.ExprContainsWindow(col) {
			hasWindowFuncs = true
			break
		}
	}

	if hasWindowFuncs {
		cols, rows, err := cat.executeCTEWindowQuery(stmt, args, cteRes)
		return cteResult{cols: cols, rows: rows, err: err}, true
	}

	cols, rows, err := cat.applyOuterQuery(stmt, cteRes.columns, cteRes.rows, args, cteRes.collations)
	return cteResult{cols: cols, rows: rows, err: err}, true
}

// expandResultStars returns stmt with `*` and `alias.*` select items
// replaced by the result's columns (a copy when one is replaced): the
// window path over a derived result or CTE evaluates items one by one,
// and a star failed with "invalid use of star expression".
//
// The item texts (ColumnText) are expanded with them, a star's columns
// taking no text, so an unaliased item after a star keeps its name (#88).
func expandResultStars(stmt *query.SelectStmt, cols []string) *query.SelectStmt {
	var out []query.Expression
	var texts []string
	hasText := len(stmt.ColumnText) == len(stmt.Columns)
	keep := func(i int) {
		out = append(out, stmt.Columns[i])
		if hasText {
			texts = append(texts, stmt.ColumnText[i])
		}
	}
	for i, col := range stmt.Columns {
		star, ok := col.(*query.StarExpr)
		if !ok {
			if out != nil {
				keep(i)
			}
			continue
		}
		if star.Table != "" && stmt.From != nil && !strings.EqualFold(star.Table, stmt.From.Alias) && !strings.EqualFold(star.Table, stmt.From.Name) {
			if out != nil {
				keep(i)
			}
			continue
		}
		if out == nil {
			out = append(make([]query.Expression, 0, len(stmt.Columns)+len(cols)), stmt.Columns[:i]...)
			if hasText {
				texts = append(make([]string, 0, len(stmt.Columns)+len(cols)), stmt.ColumnText[:i]...)
			}
		}
		for _, name := range cols {
			out = append(out, &query.Identifier{Name: name})
			if hasText {
				texts = append(texts, "")
			}
		}
	}
	if out == nil {
		return stmt
	}
	cp := *stmt
	cp.Columns = out
	cp.ColumnText = texts
	return &cp
}

func (cat *Catalog) executeCTEWindowQuery(stmt *query.SelectStmt, args []interface{}, cteRes *cteResultSet) ([]string, [][]interface{}, error) {
	syntheticCols := columnsWithCollations(cteRes.columns, cteRes.collations)
	syntheticTable := &TableDef{
		Name:    stmt.From.Name,
		Columns: syntheticCols,
	}
	stmt = expandResultStars(stmt, cteRes.columns)
	// A bare window key naming a select alias and a source column reads
	// the alias over a derived source (catalog_window_alias_keys.go).
	stmt = windowKeysReadAliases(stmt, func(name string) bool {
		return syntheticTable.GetColumnIndex(name) >= 0
	})

	selectCols := make([]selectColInfo, len(stmt.Columns))
	returnColumns := make([]string, len(stmt.Columns))
	for i, col := range stmt.Columns {
		aliasName := ""
		actual := col
		if ae, ok := col.(*query.AliasExpr); ok {
			aliasName = ae.Alias
			actual = ae.Expr
		}
		switch c := actual.(type) {
		case *query.WindowExpr:
			selectCols[i] = selectColInfo{
				sourceExpr: c,
				name:       aliasName,
				isWindow:   true,
				windowExpr: c,
			}
			if aliasName != "" {
				returnColumns[i] = aliasName
			} else {
				returnColumns[i] = c.Function
			}
		case *query.Identifier:
			selectCols[i] = selectColInfo{sourceExpr: c, name: c.Name}
			if aliasName != "" {
				returnColumns[i] = aliasName
			} else {
				returnColumns[i] = c.Name
			}
		default:
			var ews []*query.WindowExpr
			query.CollectWindowExprs(actual, &ews)
			selectCols[i] = selectColInfo{
				sourceExpr:      actual,
				name:            aliasName,
				index:           -1,
				originalExpr:    actual,
				embeddedWindows: ews,
			}
			if aliasName != "" {
				returnColumns[i] = aliasName
			} else if qi, ok := actual.(*query.QualifiedIdentifier); ok {
				returnColumns[i] = qi.Column
			} else {
				returnColumns[i] = "col" + strconv.Itoa(i)
			}
		}
	}

	selectCols, orderWindowCols := orderByWindowCols(stmt, selectCols)

	var filteredRows [][]interface{}
	for _, row := range cteRes.rows {
		if stmt.Where != nil {
			matched, err := evaluateWhere(cat, row, syntheticCols, stmt.Where, args)
			if err != nil {
				return nil, nil, err
			}
			if !matched {
				continue
			}
		}
		filteredRows = append(filteredRows, row)
	}

	var projectedRows [][]interface{}
	for _, row := range filteredRows {
		projRow := make([]interface{}, len(selectCols))
		for i, ci := range selectCols {
			if ci.isWindow {
				projRow[i] = nil
			} else if ci.originalExpr != nil && len(ci.embeddedWindows) == 0 {
				// An expression without a window (a constant, a function of
				// the row's columns) is evaluated on the row.
				v, err := evaluateExpression(cat, row, syntheticCols, ci.originalExpr, args)
				if err != nil {
					return nil, nil, err
				}
				projRow[i] = v
			} else {
				for j, name := range cteRes.columns {
					colName := ci.name
					if colName == "" {
						continue
					}
					if strings.EqualFold(name, colName) && j < len(row) {
						projRow[i] = row[j]
						break
					}
				}
			}
		}
		projectedRows = append(projectedRows, projRow)
	}

	projectedRows = cat.evaluateWindowFunctions(projectedRows, selectCols, syntheticTable, stmt, args, filteredRows)

	// ORDER BY before OFFSET/LIMIT, over every row the windows saw
	// (catalog_window_order.go); the hidden window columns of ORDER BY
	// items are dropped afterwards.
	projectedRows, err := cat.sortWindowResult(stmt, args, projectedRows, filteredRows, syntheticCols, returnColumns, orderWindowCols)
	if err != nil {
		return nil, nil, err
	}
	if len(selectCols) > len(returnColumns) {
		for i, row := range projectedRows {
			if len(row) > len(returnColumns) {
				projectedRows[i] = row[:len(returnColumns)]
			}
		}
	}

	if stmt.Offset != nil {
		offsetVal, err := evaluateExpression(cat, nil, nil, stmt.Offset, args)
		if err == nil {
			if off, ok := toInt(offsetVal); ok && off > 0 {
				if int(off) < len(projectedRows) {
					projectedRows = projectedRows[off:]
				} else {
					projectedRows = nil
				}
			}
		}
	}
	if stmt.Limit != nil {
		limitVal, err := evaluateExpression(cat, nil, nil, stmt.Limit, args)
		if err == nil {
			if lim, ok := toInt(limitVal); ok && lim >= 0 && int(lim) < len(projectedRows) {
				projectedRows = projectedRows[:lim]
			}
		}
	}

	return returnColumns, projectedRows, nil
}

// window functions, and arbitrary expressions.
func (cat *Catalog) buildSelectColumnInfo(
	stmt *query.SelectStmt,
	table *TableDef,
	mainTableRef string,
) ([]selectColInfo, []string, bool, error) {
	var selectCols []selectColInfo
	var hasAggregates bool

	for _, col := range stmt.Columns {
		aliasName := ""
		actualCol := col
		if ae, ok := col.(*query.AliasExpr); ok {
			aliasName = ae.Alias
			actualCol = ae.Expr
		}
		before := len(selectCols)
		if id, ok := actualCol.(*query.Identifier); ok && strings.HasPrefix(id.Name, "@") {
			// A system or user variable (@@sql_mode, @v) is a value, not a
			// column: SELECT id, @@sql_mode FROM t failed with "column not
			// found" (without FROM it was evaluated).
			name := aliasName
			if name == "" {
				name = id.Name
			}
			selectCols, _ = cat.resolveExpressionColumn(actualCol, name, mainTableRef, selectCols)
			if len(selectCols) > 0 {
				selectCols[len(selectCols)-1].name = name
				selectCols[len(selectCols)-1].sourceExpr = actualCol
			}
			continue
		}
		switch c := actualCol.(type) {
		case *query.Identifier:
			selectCols, _ = cat.resolveIdentifierColumn(c, aliasName, stmt, table, mainTableRef, selectCols)
			// An unresolved column used to be dropped from the projection
			// silently: SELECT id, typo FROM t returned only id, and an
			// IN subquery then compared against the wrong column. Only a
			// single-table query resolves authoritatively here; JOIN paths
			// (CTE, view and self-join aliases) resolve their columns later.
			if len(selectCols) == before && len(stmt.Joins) == 0 {
				return nil, nil, false, fmt.Errorf("column not found: %s", c.Name)
			}
		case *query.QualifiedIdentifier:
			selectCols = cat.resolveQualifiedColumn(c, aliasName, stmt, table, mainTableRef, selectCols)
			if len(selectCols) == before && (len(stmt.Joins) == 0 || cat.joinSourceLacksColumn(stmt, table, c)) {
				return nil, nil, false, fmt.Errorf("column not found: %s.%s", c.Table, c.Column)
			}
		case *query.StarExpr:
			selectCols = cat.resolveStarColumns(c, stmt, table, mainTableRef, selectCols)
		case *query.FunctionCall:
			var agg bool
			selectCols, agg = cat.resolveFunctionColumn(c, aliasName, actualCol, stmt, table, mainTableRef, selectCols)
			if agg {
				hasAggregates = true
			}
		case *query.WindowExpr:
			selectCols = cat.resolveWindowColumn(c, aliasName, mainTableRef, selectCols)
		default:
			var agg bool
			selectCols, agg = cat.resolveExpressionColumn(actualCol, aliasName, mainTableRef, selectCols)
			if agg {
				hasAggregates = true
			}
		}
		if aliasName != "" && len(selectCols) > 0 {
			selectCols[len(selectCols)-1].name = aliasName
		}
		if _, star := actualCol.(*query.StarExpr); !star && len(selectCols) == before+1 {
			selectCols[before].sourceExpr = actualCol
		}
	}

	returnColumns := make([]string, len(selectCols))
	for i, ci := range selectCols {
		returnColumns[i] = ci.name
	}

	return selectCols, returnColumns, hasAggregates, nil
}

// validateSelectReferences rejects ORDER BY / GROUP BY references and
// aggregate calls that used to be silently ignored or misread:
//   - ORDER BY <n> / GROUP BY <n> outside 1..len(select list) (ORDER BY 5 was
//     ignored; GROUP BY 5 grouped by the constant 5, collapsing every row);
//   - ORDER BY <unknown column> (ignored, so the requested order was lost);
//   - single-argument aggregates called with extra arguments (SUM(x, 1)).
//
// Only single-table queries are checked: JOIN paths resolve their columns
// later, against sources not known here.
func validateSelectReferences(stmt *query.SelectStmt, table *TableDef, selectCols []selectColInfo) error {
	if len(stmt.Joins) > 0 || table == nil {
		return nil
	}
	for _, col := range stmt.Columns {
		if err := checkAggregateArity(col); err != nil {
			return err
		}
	}
	if err := checkAggregateArity(stmt.Having); err != nil {
		return err
	}
	for _, g := range stmt.GroupBy {
		if n, ok := ordinalLiteral(g); ok && (n < 1 || n > len(selectCols)) {
			return fmt.Errorf("Unknown column '%s' in 'group statement'", query.OrdinalName(g)) //nolint:staticcheck // MySQL's message (1054)
		}
	}
	for _, ob := range stmt.OrderBy {
		if ob == nil {
			continue
		}
		if err := checkAggregateArity(ob.Expr); err != nil {
			return err
		}
		if n, ok := ordinalLiteral(ob.Expr); ok {
			if n < 1 || n > len(selectCols) {
				return fmt.Errorf("Unknown column '%s' in 'order clause'", query.OrdinalName(ob.Expr)) //nolint:staticcheck // MySQL's message (1054)
			}
			continue
		}
		if id, ok := ob.Expr.(*query.Identifier); ok && !strings.Contains(id.Name, ".") {
			if table.GetColumnIndex(id.Name) >= 0 {
				continue
			}
			known := false
			for _, sc := range selectCols {
				if strings.EqualFold(sc.name, id.Name) {
					known = true
					break
				}
			}
			if !known {
				return fmt.Errorf("column not found in ORDER BY: %s", id.Name)
			}
		}
	}
	return nil
}

// checkAmbiguousColumns rejects an unqualified column name that exists in more
// than one table of a JOIN. Such a name used to bind silently to one of the
// tables (SELECT x FROM a JOIN b returned a.x; WHERE x = 10 filtered on it),
// where MySQL and SQLite report an ambiguous column. USING columns are merged
// and therefore not ambiguous; SELECT-list aliases may be referenced in
// GROUP BY, HAVING and ORDER BY. Subqueries are their own scope and are not
// descended into. Joins of base tables and derived tables (subqueries in
// FROM, whose output columns come from their SELECT list), CTEs and views are
// checked here; NATURAL joins merge columns by rules not modeled here.
func (cat *Catalog) checkAmbiguousColumns(stmt *query.SelectStmt, table *TableDef) error {
	if len(stmt.Joins) == 0 || table == nil || !cat.isCheckableJoinRef(stmt.From) {
		return nil
	}
	if !cat.isBaseTableRef(stmt.From) {
		// table may describe the materialized subquery, CTE or view; use the
		// column names it produces, as for a joined one.
		dt, ok := cat.resolveJoinTableDef(stmt.From)
		if !ok || dt == nil {
			return nil
		}
		table = dt
	}
	sources := map[string]int{}
	type qualSource struct {
		qual string
		def  *TableDef
	}
	var quals []qualSource
	refQual := func(ref *query.TableRef) string {
		if ref.Alias != "" {
			return toLowerFast(ref.Alias)
		}
		return toLowerFast(ref.Name)
	}
	quals = append(quals, qualSource{refQual(stmt.From), table})
	addSource := func(t *TableDef) {
		seen := map[string]bool{}
		for _, c := range t.Columns {
			name := toLowerFast(c.Name)
			if !seen[name] {
				seen[name] = true
				sources[name]++
			}
		}
	}
	addSource(table)
	merged := map[string]bool{}
	for _, j := range stmt.Joins {
		if j == nil || j.Table == nil || j.Natural || !cat.isCheckableJoinRef(j.Table) {
			return nil
		}
		jt, ok := cat.resolveJoinTableDef(j.Table)
		if !ok || jt == nil {
			return nil
		}
		addSource(jt)
		quals = append(quals, qualSource{refQual(j.Table), jt})
		for _, u := range j.Using {
			merged[toLowerFast(u)] = true
		}
	}
	aliases := map[string]bool{}
	// selected: the tables whose column a select item is, by column name
	// (t.a, or under t.*): HAVING's bare a reads that item, as MySQL
	// resolves HAVING names in the select list first.
	selected := map[string]map[string]bool{}
	selectColumn := func(qual, name string) {
		name = toLowerFast(name)
		if selected[name] == nil {
			selected[name] = map[string]bool{}
		}
		selected[name][toLowerFast(qual)] = true
	}
	for _, col := range stmt.Columns {
		if ae, ok := col.(*query.AliasExpr); ok && ae.Alias != "" {
			aliases[toLowerFast(ae.Alias)] = true
			col = ae.Expr
		}
		switch x := col.(type) {
		case *query.QualifiedIdentifier:
			selectColumn(x.Table, x.Column)
		case *query.StarExpr:
			for _, q := range quals {
				if x.Table != "" && strings.EqualFold(x.Table, q.qual) {
					for _, c := range q.def.Columns {
						selectColumn(q.qual, c.Name)
					}
				}
			}
		}
	}
	// The error names the clause as MySQL's 1052 does ("Column 'b' in
	// where clause is ambiguous"; every clause read "field list").
	check := func(expr query.Expression, allowAlias bool, clause string) error {
		for _, name := range unqualifiedColumnNames(expr) {
			lower := toLowerFast(name)
			if sources[lower] > 1 && !merged[lower] && !(allowAlias && aliases[lower]) &&
				!(clause == "having clause" && len(selected[lower]) == 1) {
				return fmt.Errorf("ambiguous column name: %s in %s", name, clause)
			}
		}
		return nil
	}
	for _, col := range stmt.Columns {
		if err := check(col, false, "field list"); err != nil {
			return err
		}
	}
	if err := check(stmt.Where, false, "where clause"); err != nil {
		return err
	}
	for _, j := range stmt.Joins {
		if err := check(j.Condition, false, "on clause"); err != nil {
			return err
		}
	}
	for _, g := range stmt.GroupBy {
		if err := check(g, true, "group statement"); err != nil {
			return err
		}
	}
	if err := check(stmt.Having, true, "having clause"); err != nil {
		return err
	}
	for _, ob := range stmt.OrderBy {
		if ob != nil {
			if err := check(ob.Expr, true, "order clause"); err != nil {
				return err
			}
		}
	}
	return nil
}

// isBaseTableRef reports whether ref names a stored table (not a CTE, view,
// derived table or foreign table).
// isCheckableJoinRef reports a base table, a derived table (a FROM
// subquery), a CTE or a view — the join sources checkAmbiguousColumns
// resolves itself (resolveJoinTableDef).
func (cat *Catalog) isCheckableJoinRef(ref *query.TableRef) bool {
	if ref == nil {
		return false
	}
	if ref.Subquery != nil {
		return true
	}
	if ref.SubqueryStmt == nil {
		if _, isCTE := cat.lookupCTEResult(ref.Name); isCTE {
			return true
		}
		if _, isView := cat.viewNamed(ref.Name); isView {
			return true
		}
	}
	return cat.isBaseTableRef(ref)
}

func (cat *Catalog) isBaseTableRef(ref *query.TableRef) bool {
	if ref == nil || ref.Subquery != nil || ref.SubqueryStmt != nil {
		return false
	}
	if _, isCTE := cat.lookupCTEResult(ref.Name); isCTE {
		return false
	}
	if _, isView := cat.viewNamed(ref.Name); isView {
		return false
	}
	_, ok := cat.tables[ref.Name]
	return ok
}

// unqualifiedColumnNames returns the unqualified column identifiers in expr,
// without descending into subqueries (they resolve names in their own scope).
func unqualifiedColumnNames(expr query.Expression) []string {
	var names []string
	walkColumnRefs(expr, func(e query.Expression) {
		if x, ok := e.(*query.Identifier); ok && !strings.Contains(x.Name, ".") {
			names = append(names, x.Name)
		}
	})
	return names
}

// qualifiedColumnRefs lists the qualified column references (t.c) in expr
// outside subqueries.
func qualifiedColumnRefs(expr query.Expression) []*query.QualifiedIdentifier {
	var refs []*query.QualifiedIdentifier
	walkColumnRefs(expr, func(e query.Expression) {
		if x, ok := e.(*query.QualifiedIdentifier); ok {
			refs = append(refs, x)
		}
	})
	return refs
}

// walkColumnRefs calls fn with every identifier node of expr outside
// subqueries.
func walkColumnRefs(expr query.Expression, fn func(query.Expression)) {
	var walk func(e query.Expression)
	walk = func(e query.Expression) {
		switch x := e.(type) {
		case nil:
		case *query.Identifier, *query.QualifiedIdentifier:
			fn(x)
		case *query.AliasExpr:
			walk(x.Expr)
		case *query.BinaryExpr:
			walk(x.Left)
			walk(x.Right)
		case *query.UnaryExpr:
			walk(x.Expr)
		case *query.FunctionCall:
			for _, a := range x.Args {
				walk(a)
			}
			walk(x.Filter)
		case *query.WindowExpr:
			for _, a := range x.Args {
				walk(a)
			}
			for _, p := range x.PartitionBy {
				walk(p)
			}
			for _, ob := range x.OrderBy {
				if ob != nil {
					walk(ob.Expr)
				}
			}
		case *query.RowExpr:
			for _, item := range x.Items {
				walk(item)
			}
		case *query.InExpr:
			walk(x.Expr)
			if x.Subquery == nil {
				for _, item := range x.List {
					walk(item)
				}
			}
		case *query.BetweenExpr:
			walk(x.Expr)
			walk(x.Lower)
			walk(x.Upper)
		case *query.LikeExpr:
			walk(x.Expr)
			walk(x.Pattern)
		case *query.IsNullExpr:
			walk(x.Expr)
		case *query.CastExpr:
			walk(x.Expr)
		case *query.CaseExpr:
			walk(x.Expr)
			for _, w := range x.Whens {
				walk(w.Condition)
				walk(w.Result)
			}
			walk(x.Else)
		}
	}
	walk(expr)
}

// ordinalLiteral returns n for an integer literal used as a positional
// ORDER BY / GROUP BY reference (query.OrdinalPosition).
func ordinalLiteral(expr query.Expression) (int, bool) {
	return query.OrdinalPosition(expr)
}

// checkAggregateArity rejects single-argument aggregates called with more
// arguments, anywhere inside expr. COUNT(DISTINCT a, b), GROUP_CONCAT and the
// multi-argument (scalar) MIN/MAX forms are valid and left alone.
func checkAggregateArity(expr query.Expression) error {
	var calls []*query.FunctionCall
	collectAggregatesFromExpr(expr, &calls)
	for _, fc := range calls {
		switch toUpperFast(fc.Name) {
		case "SUM", "AVG", "STD", "STDDEV", "STDDEV_POP", "STDDEV_SAMP",
			"VARIANCE", "VAR_POP", "VAR_SAMP", "BIT_AND", "BIT_OR", "BIT_XOR", "ST_COLLECT":
			if len(fc.Args) != 1 {
				return fmt.Errorf("%s takes exactly 1 argument, got %d", toUpperFast(fc.Name), len(fc.Args))
			}
		case "COUNT":
			if !fc.Distinct && len(fc.Args) > 1 {
				return fmt.Errorf("COUNT takes at most 1 argument, got %d", len(fc.Args))
			}
		}
	}
	return nil
}

func (cat *Catalog) resolveIdentifierColumn(
	c *query.Identifier, aliasName string,
	stmt *query.SelectStmt, table *TableDef, mainTableRef string,
	selectCols []selectColInfo,
) ([]selectColInfo, bool) {
	if dotIdx := strings.IndexByte(c.Name, '.'); dotIdx > 0 && dotIdx < len(c.Name)-1 {
		qi := &query.QualifiedIdentifier{Table: c.Name[:dotIdx], Column: c.Name[dotIdx+1:]}
		colName := qi.Column
		targetTable := qi.Table

		mainTableAlias := stmt.From.Name
		if stmt.From.Alias != "" {
			mainTableAlias = stmt.From.Alias
		}

		if qualifierNames(stmt, stmt.From, targetTable) {
			if idx := table.GetColumnIndex(colName); idx >= 0 {
				displayName := resultColumnName(stmt.From, table, idx, colName)
				if aliasName != "" {
					displayName = aliasName
				}
				return append(selectCols, selectColInfo{name: displayName, tableName: mainTableAlias, index: idx}), false
			}
		} else {
			for _, join := range stmt.Joins {
				joinAlias := join.Table.Name
				if join.Table.Alias != "" {
					joinAlias = join.Table.Alias
				}
				if qualifierNames(stmt, join.Table, targetTable) {
					joinTable, ok := cat.resolveJoinTableDef(join.Table)
					if ok {
						if idx := joinTable.GetColumnIndex(colName); idx >= 0 {
							displayName := resultColumnName(join.Table, joinTable, idx, colName)
							if aliasName != "" {
								displayName = aliasName
							}
							return append(selectCols, selectColInfo{name: displayName, tableName: joinAlias, index: idx}), false
						}
					}
					break
				}
			}
		}
		return selectCols, false
	}

	if idx := table.GetColumnIndex(c.Name); idx >= 0 {
		displayName := resultColumnName(stmt.From, table, idx, c.Name)
		if aliasName != "" {
			displayName = aliasName
		}
		return append(selectCols, selectColInfo{name: displayName, tableName: mainTableRef, index: idx}), false
	}
	// Not found in the main table: an unqualified column may belong to a joined
	// table (e.g. SELECT id, x, y FROM a JOIN b ON ... where y is a column of b).
	for _, join := range stmt.Joins {
		joinAlias := join.Table.Name
		if join.Table.Alias != "" {
			joinAlias = join.Table.Alias
		}
		joinTable, ok := cat.resolveJoinTableDef(join.Table)
		if ok {
			if idx := joinTable.GetColumnIndex(c.Name); idx >= 0 {
				displayName := resultColumnName(join.Table, joinTable, idx, c.Name)
				if aliasName != "" {
					displayName = aliasName
				}
				return append(selectCols, selectColInfo{name: displayName, tableName: joinAlias, index: idx}), false
			}
		}
	}
	return selectCols, false
}

// resultColumnName names a result column that reads column idx of def
// through ref: as written, except for an information_schema table, whose
// columns MySQL names as defined (c.update_rule is UPDATE_RULE;
// PrestaShop's foreign key reads use those names).
func resultColumnName(ref *query.TableRef, def *TableDef, idx int, written string) string {
	if ref != nil && def != nil && idx >= 0 && idx < len(def.Columns) && isInformationSchemaName(ref.Name) {
		return def.Columns[idx].Name
	}
	return written
}

// resolveJoinTableDef returns the column metadata for a joined table, resolving
// CTE-materialized results (and derived tables) before falling back to the
// persistent catalog. Without this, JOINs whose table is a CTE silently drop
// their columns from the projection.
func (cat *Catalog) resolveJoinTableDef(ref *query.TableRef) (*TableDef, bool) {
	// Derived table (subquery): infer output column names from its SELECT list
	// so JOINs against a subquery don't drop the subquery's columns.
	if with, ok := ref.SubqueryStmt.(*query.SelectStmtWithCTE); ok {
		// FROM (WITH RECURSIVE ...) x: the main query reads the CTEs, so
		// columns not named in its select list need it run.
		names, ok := derivedSelectColumnNames(with.Select)
		if !ok {
			cols, _, err := cat.executeNestedCTE(with, nil)
			if err != nil {
				return nil, false
			}
			names = cols
		}
		cols := make([]ColumnDef, len(names))
		for i, n := range names {
			cols[i] = ColumnDef{Name: n, Type: "TEXT"}
		}
		return &TableDef{Name: ref.Alias, Columns: cols}, true
	}
	sub := ref.Subquery
	if sub == nil && ref.SubqueryStmt != nil {
		// A set operation's columns are named by its first SELECT. Without
		// this a joined (SELECT ... UNION SELECT ...) d resolved no columns
		// and d.col items vanished from the result (TypeORM's foreign-key
		// introspection joins two such unions).
		sub = leftmostSelect(ref.SubqueryStmt)
	}
	if sub != nil {
		if names, ok := cat.derivedColumnNames(sub); ok {
			cols := make([]ColumnDef, len(names))
			for i, n := range names {
				cols[i] = ColumnDef{Name: n, Type: "TEXT"}
			}
			return &TableDef{Name: ref.Alias, Columns: cols}, true
		}
	}
	name := ref.Name
	if cteRes, ok := cat.lookupCTEResult(name); ok {
		return &TableDef{Name: name, Columns: columnsWithCollations(cteRes.columns, cteRes.collations)}, true
	}
	if t, err := cat.getTableLocked(name); err == nil {
		return t, true
	}
	// A view: its columns are the view query's output columns. Without
	// this, the view's columns were silently dropped from a JOIN's
	// projection (SELECT t.a, v.b ... JOIN v returned only t.a).
	if view, err := cat.getViewLocked(name); err == nil {
		names, ok := derivedSelectColumnNames(view)
		if !ok {
			// SELECT * and other shapes: ask the view query itself.
			viewCols, _, err := cat.selectLocked(view, nil)
			if err != nil {
				return nil, false
			}
			names = viewCols
		}
		cols := make([]ColumnDef, len(names))
		for i, n := range names {
			cols[i] = ColumnDef{Name: n, Type: "TEXT"}
		}
		return &TableDef{Name: name, Columns: cols}, true
	}
	return nil, false
}

// derivedColumnNames returns the output column names of a derived table's
// query: derivedSelectColumnNames, with SELECT * and t.* expanded to the
// columns of the query's sources (the FROM table followed by each joined
// one, the order a join row has). Derived tables selecting * used to drop
// all their columns from a JOIN's projection. Queries whose shape is not
// modeled here (USING/NATURAL joins under a star, unnamed expressions) are
// asked directly; that fails, and the columns stay unknown, only when the
// query needs bound parameters.
func (cat *Catalog) derivedColumnNames(sel *query.SelectStmt) ([]string, bool) {
	if names, ok := derivedSelectColumnNames(sel); ok {
		return names, true
	}
	if names, ok := cat.expandDerivedStars(sel); ok {
		return names, true
	}
	cols, _, err := cat.selectLocked(sel, nil)
	if err != nil {
		return nil, false
	}
	return cols, true
}

func (cat *Catalog) expandDerivedStars(sel *query.SelectStmt) ([]string, bool) {
	return expandDerivedStarsWith(sel, func(r *query.TableRef) ([]string, bool) {
		def, ok := cat.resolveJoinTableDef(r)
		if !ok || def == nil {
			return nil, false
		}
		names := make([]string, len(def.Columns))
		for i, c := range def.Columns {
			names[i] = c.Name
		}
		return names, true
	})
}

// expandDerivedStarsWith is expandDerivedStars with the sources' column
// names given by resolve.
func expandDerivedStarsWith(sel *query.SelectStmt, resolve func(*query.TableRef) ([]string, bool)) ([]string, bool) {
	if sel.From == nil {
		return nil, false
	}
	type source struct {
		ref  *query.TableRef
		cols []string
	}
	var sources []source
	refs := []*query.TableRef{sel.From}
	for _, j := range sel.Joins {
		if j == nil || j.Table == nil || j.Natural || len(j.Using) > 0 {
			return nil, false
		}
		refs = append(refs, j.Table)
	}
	for _, r := range refs {
		cols, ok := resolve(r)
		if !ok {
			return nil, false
		}
		sources = append(sources, source{ref: r, cols: cols})
	}
	var names []string
	for _, col := range sel.Columns {
		star, isStar := col.(*query.StarExpr)
		if !isStar {
			one, ok := derivedSelectColumnNames(&query.SelectStmt{Columns: []query.Expression{col}})
			if !ok {
				return nil, false
			}
			names = append(names, one...)
			continue
		}
		matched := false
		refs := make([]*query.TableRef, len(sources))
		for i, src := range sources {
			refs[i] = src.ref
		}
		strict := starQualifierStrict(star.Table, refs)
		for _, src := range sources {
			if star.Table != "" && !starQualifies(star.Table, src.ref, strict) {
				continue
			}
			matched = true
			names = append(names, src.cols...)
		}
		if !matched {
			return nil, false
		}
	}
	return names, true
}

// derivedSelectColumnNames infers the output column names of a derived-table
// subquery from its SELECT list, matching the order executeDerivedTable yields.
// Returns false when a name can't be inferred (e.g. SELECT *).
func derivedSelectColumnNames(sel *query.SelectStmt) ([]string, bool) {
	names := make([]string, 0, len(sel.Columns))
	for _, col := range sel.Columns {
		if ae, ok := col.(*query.AliasExpr); ok {
			names = append(names, ae.Alias)
			continue
		}
		switch c := col.(type) {
		case *query.Identifier:
			names = append(names, c.Name)
		case *query.QualifiedIdentifier:
			names = append(names, c.Column)
		case *query.FunctionCall:
			names = append(names, c.Name+"()")
		case *query.WindowExpr:
			names = append(names, c.Function+"()")
		default:
			return nil, false
		}
	}
	return names, true
}

func (cat *Catalog) resolveQualifiedColumn(
	c *query.QualifiedIdentifier, aliasName string,
	stmt *query.SelectStmt, table *TableDef, mainTableRef string,
	selectCols []selectColInfo,
) []selectColInfo {
	targetTable := c.Table
	colName := c.Column

	mainTableAlias := stmt.From.Name
	if stmt.From.Alias != "" {
		mainTableAlias = stmt.From.Alias
	}

	if qualifierNames(stmt, stmt.From, targetTable) {
		if idx := table.GetColumnIndex(colName); idx >= 0 {
			return append(selectCols, selectColInfo{name: resultColumnName(stmt.From, table, idx, colName), tableName: mainTableAlias, index: idx})
		}
	} else {
		for _, join := range stmt.Joins {
			joinAlias := join.Table.Name
			if join.Table.Alias != "" {
				joinAlias = join.Table.Alias
			}
			if qualifierNames(stmt, join.Table, targetTable) {
				joinTable, ok := cat.resolveJoinTableDef(join.Table)
				if ok {
					if idx := joinTable.GetColumnIndex(colName); idx >= 0 {
						return append(selectCols, selectColInfo{name: resultColumnName(join.Table, joinTable, idx, colName), tableName: joinAlias, index: idx})
					}
				}
				break
			}
		}
	}
	return selectCols
}

// starQualifies reports whether `qualifier.*` names the table ref. An
// aliased table is named by its alias only (strict), as in MySQL: in
// `SELECT assets.* FROM assets LEFT JOIN assets AS a2 ...` the star is the
// first table's columns, not both copies' (Snipe-IT's asset search got 92
// columns, the second copy's NULLs overwriting the first's by name).
// Without strict, the table's own name matches too, the lenient reading
// kept for a qualifier no ref matches strictly.
func starQualifies(qualifier string, ref *query.TableRef, strict bool) bool {
	if ref == nil {
		return false
	}
	if ref.Alias != "" {
		if strings.EqualFold(qualifier, ref.Alias) {
			return true
		}
		return !strict && strings.EqualFold(qualifier, ref.Name)
	}
	return strings.EqualFold(qualifier, ref.Name)
}

// starQualifierStrict reports whether some ref is named qualifier by its
// alias, or by its name when it has no alias.
// qualifierNames reports whether `qualifier.col` names ref among the
// statement's tables: an aliased table by its alias only, as in MySQL
// (`FROM contact ucontact JOIN contact ON ...`: contact.id is the second
// table; Friendica's account-user-view read the first table's id), its
// own name only when no table is named qualifier strictly.
func qualifierNames(stmt *query.SelectStmt, ref *query.TableRef, qualifier string) bool {
	refs := make([]*query.TableRef, 0, 1+len(stmt.Joins))
	refs = append(refs, stmt.From)
	for _, j := range stmt.Joins {
		if j != nil {
			refs = append(refs, j.Table)
		}
	}
	return starQualifies(qualifier, ref, starQualifierStrict(qualifier, refs))
}

func starQualifierStrict(qualifier string, refs []*query.TableRef) bool {
	if qualifier == "" {
		return false
	}
	for _, r := range refs {
		if r != nil && starQualifies(qualifier, r, true) {
			return true
		}
	}
	return false
}

func (cat *Catalog) resolveStarColumns(
	c *query.StarExpr, stmt *query.SelectStmt, table *TableDef, mainTableRef string,
	selectCols []selectColInfo,
) []selectColInfo {
	// A qualified star (table.*) restricts expansion to one table; an unqualified
	// star expands all tables.
	refs := make([]*query.TableRef, 0, 1+len(stmt.Joins))
	refs = append(refs, stmt.From)
	for _, join := range stmt.Joins {
		refs = append(refs, join.Table)
	}
	strict := starQualifierStrict(c.Table, refs)
	wantMain := c.Table == "" || starQualifies(c.Table, stmt.From, strict)
	if wantMain {
		for i, tc := range table.Columns {
			selectCols = append(selectCols, selectColInfo{name: tc.Name, tableName: mainTableRef, index: i})
		}
	}
	for _, join := range stmt.Joins {
		joinAlias := join.Table.Name
		if join.Table.Alias != "" {
			joinAlias = join.Table.Alias
		}
		if c.Table != "" && !starQualifies(c.Table, join.Table, strict) {
			continue
		}
		joinTable, ok := cat.resolveJoinTableDef(join.Table)
		if ok {
			for i, tc := range joinTable.Columns {
				selectCols = append(selectCols, selectColInfo{name: tc.Name, tableName: joinAlias, index: i})
			}
		}
	}
	return selectCols
}

// aggregateCallColumn is the select column of the aggregate call c (a
// select item, or a call inside one, catalog_group_embedded.go).
func aggregateCallColumn(c *query.FunctionCall, stmt *query.SelectStmt, mainTableRef string) selectColInfo {
	colName := "*"
	aggTableName := mainTableRef
	var aggExpr query.Expression
	if len(c.Args) > 0 {
		switch arg := c.Args[0].(type) {
		case *query.Identifier:
			colName = arg.Name
		case *query.QualifiedIdentifier:
			colName = arg.Column
			if qualifierNames(stmt, stmt.From, arg.Table) {
				aggTableName = mainTableRef
			} else {
				for _, join := range stmt.Joins {
					joinAlias := join.Table.Name
					if join.Table.Alias != "" {
						joinAlias = join.Table.Alias
					}
					if qualifierNames(stmt, join.Table, arg.Table) {
						aggTableName = joinAlias
						break
					}
				}
			}
		case *query.StarExpr:
			colName = "*"
		default:
			colName = fmt.Sprintf("%v", arg)
			aggExpr = c.Args[0]
		}
	}
	sep, sepOK := groupConcatSeparatorFromCall(c)
	sepExpr := groupConcatSeparatorExpr(c)
	displayName := c.Name + "(" + colName + ")"
	if c.Distinct {
		displayName = c.Name + "(DISTINCT " + colName + ")"
	}
	return selectColInfo{
		name:             displayName,
		tableName:        aggTableName,
		index:            -1,
		isAggregate:      true,
		aggregateType:    c.Name,
		aggregateCol:     colName,
		aggregateExpr:    aggExpr,
		aggregateArgs:    c.Args,
		aggregateSep:     sep,
		aggregateSepOK:   sepOK,
		aggregateSepExpr: sepExpr,
		aggregateOrderBy: c.OrderBy,
		aggregateFilter:  c.Filter,
		isDistinct:       c.Distinct,
	}
}

func (cat *Catalog) resolveFunctionColumn(
	c *query.FunctionCall, aliasName string, actualCol query.Expression,
	stmt *query.SelectStmt, table *TableDef, mainTableRef string,
	selectCols []selectColInfo,
) ([]selectColInfo, bool) {
	if isAggregateCall(c) {
		return append(selectCols, aggregateCallColumn(c, stmt, mainTableRef)), true
	}

	var embeddedAggs []*query.FunctionCall
	collectAggregatesFromExpr(actualCol, &embeddedAggs)
	var embeddedWindows []*query.WindowExpr
	query.CollectWindowExprs(actualCol, &embeddedWindows)
	colName := c.Name + "()"
	if aliasName != "" {
		colName = aliasName
	}
	return append(selectCols, selectColInfo{
		name:            colName,
		tableName:       mainTableRef,
		index:           -1,
		hasEmbeddedAgg:  len(embeddedAggs) > 0,
		originalExpr:    actualCol,
		embeddedWindows: embeddedWindows,
	}), len(embeddedAggs) > 0
}

func (cat *Catalog) resolveWindowColumn(
	c *query.WindowExpr, aliasName string, mainTableRef string,
	selectCols []selectColInfo,
) []selectColInfo {
	displayName := c.Function + "()"
	if aliasName != "" {
		displayName = aliasName
	}
	return append(selectCols, selectColInfo{
		name:       displayName,
		tableName:  mainTableRef,
		index:      -1,
		isWindow:   true,
		windowExpr: c,
	})
}

func (cat *Catalog) resolveExpressionColumn(
	actualCol query.Expression, aliasName string, mainTableRef string,
	selectCols []selectColInfo,
) ([]selectColInfo, bool) {
	var embeddedAggs []*query.FunctionCall
	collectAggregatesFromExpr(actualCol, &embeddedAggs)
	var embeddedWindows []*query.WindowExpr
	query.CollectWindowExprs(actualCol, &embeddedWindows)
	exprName := "expr"
	if aliasName != "" {
		exprName = aliasName
	} else if emptyStringItem(actualCol) {
		exprName = "" // SELECT '' FROM t names its column '', as MySQL does
	}
	return append(selectCols, selectColInfo{
		name:            exprName,
		tableName:       mainTableRef,
		index:           -1,
		hasEmbeddedAgg:  len(embeddedAggs) > 0,
		originalExpr:    actualCol,
		embeddedWindows: embeddedWindows,
	}), len(embeddedAggs) > 0
}

// leftmostSelect returns the first SELECT of a set operation (or the
// statement itself), which names the result's columns.
func leftmostSelect(stmt query.Statement) *query.SelectStmt {
	for {
		switch s := stmt.(type) {
		case *query.SelectStmt:
			return s
		case *query.UnionStmt:
			stmt = s.Left
		case *query.SelectStmtWithCTE:
			stmt = s.Select
		default:
			return nil
		}
	}
}

// joinSourceLacksColumn reports whether the FROM or JOIN source c names
// is known and has no column c.Column: such an item used to be dropped
// from the result of a join, which then had fewer columns than selected
// and values under the wrong names.
func (cat *Catalog) joinSourceLacksColumn(stmt *query.SelectStmt, mainTable *TableDef, c *query.QualifiedIdentifier) bool {
	refs := []*query.TableRef{stmt.From}
	for _, j := range stmt.Joins {
		if j != nil {
			refs = append(refs, j.Table)
		}
	}
	for i, ref := range refs {
		if ref == nil {
			continue
		}
		alias := ref.Alias
		if alias == "" {
			alias = ref.Name
		}
		if !strings.EqualFold(alias, c.Table) {
			continue
		}
		def := mainTable
		if i > 0 {
			var ok bool
			if def, ok = cat.resolveJoinTableDef(ref); !ok {
				return false
			}
		}
		return def != nil && len(def.Columns) > 0 && def.GetColumnIndex(c.Column) < 0
	}
	return false
}

// CheckAmbiguousColumns reports MySQL's 1052 for an unqualified name
// that two joined tables of stmt have. CREATE VIEW checks its body with
// it, as MySQL does: a view over a join with such a name (a join with a
// view, which the LIMIT 0 probe skips) was stored and failed at every
// SELECT.
func (c *Catalog) CheckAmbiguousColumns(stmt *query.SelectStmt) error {
	if stmt == nil || stmt.From == nil || len(stmt.Joins) == 0 {
		return nil
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	table, ok := c.resolveJoinTableDef(stmt.From)
	if !ok || table == nil {
		return nil
	}
	return c.checkAmbiguousColumns(stmt, table)
}
