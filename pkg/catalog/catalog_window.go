package catalog

import (
	"encoding/json"
	"math"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// windowPartEntry tracks a row within a window function partition.
type windowPartEntry struct {
	originalIdx int
	row         []interface{}
	fullRow     []interface{}
	orderByVals []interface{} // pre-computed ORDER BY values for peer detection
}

func (c *Catalog) evaluateWindowFunctions(rows [][]interface{}, selectCols []selectColInfo, table *TableDef, stmt *query.SelectStmt, args []interface{}, fullRows [][]interface{}) [][]interface{} {
	if len(rows) == 0 {
		return rows
	}

	// MySQL sorts the rows for each window in turn (partitions by their
	// keys, then the window's ORDER BY, stably over the previous order),
	// so a query without ORDER BY returns them in the last sorted
	// window's order: SELECT id, ROW_NUMBER() OVER (ORDER BY v DESC)
	// lists the highest v first. order is that sequence of row indexes.
	order := c.emptyWindowsPreSort(rows, selectCols, table, stmt, args, fullRows)
	var sortedBefore *query.WindowExpr // the last window with keys
	evalOrder, _ := windowEvalOrder(selectCols)
	for _, colIdx := range evalOrder {
		ci := selectCols[colIdx]

		we := ci.windowExpr
		if len(we.PartitionBy) > 0 || len(we.OrderBy) > 0 {
			// The rows in the order MySQL's filesort leaves them, ties
			// included (catalog_window_filesort.go); a window ordered as
			// the one before is not sorted again, as in MySQL.
			if !sameWindowOrdering(we, sortedBefore) {
				if o := c.windowFilesortOrder(we, rows, fullRows, selectCols, table, stmt, args, order); o != nil {
					order = o
				}
			}
			sortedBefore = we
		}

		// Build partition groups
		partitions := make(map[string][]windowPartEntry)
		partitionOrder := []string{} // preserve order of first appearance
		partitionKeys := map[string][]interface{}{}
		pFolds := c.windowExprsFold(we.PartitionBy, selectCols, table)

		for n := range rows {
			i := n
			if order != nil {
				i = order[n]
			}
			row := rows[i]
			var fRow []interface{}
			if i < len(fullRows) {
				fRow = fullRows[i]
			}
			// Compute partition key using the collision-safe encoding shared
			// with GROUP BY (a plain "|" join would conflate e.g. the value
			// pairs ('x|y','z') and ('x','y|z') into one partition).
			partKey := ""
			if len(we.PartitionBy) > 0 {
				keyVals := make([]interface{}, 0, len(we.PartitionBy))
				for pi, pExpr := range we.PartitionBy {
					keyVals = append(keyVals, foldAt(pFolds, pi, c.evalWindowExprOnRow(pExpr, row, selectCols, table, args, fRow)))
				}
				partKey = rowKeyForDedup(keyVals)
				if _, seen := partitionKeys[partKey]; !seen {
					partitionKeys[partKey] = keyVals
				}
			}

			if _, exists := partitions[partKey]; !exists {
				partitionOrder = append(partitionOrder, partKey)
			}
			partitions[partKey] = append(partitions[partKey], windowPartEntry{originalIdx: i, row: row, fullRow: fRow})
		}

		// Process each partition
		c.evalWindowPartitions(rows, colIdx, we, partitions, partitionOrder, selectCols, table, args)
		if len(we.PartitionBy) > 0 || len(we.OrderBy) > 0 {
			order = windowRowOrder(partitions, partitionOrder, partitionKeys, len(rows))
		}
	}

	// Columns that nest window functions inside an expression (e.g.
	// SUM(x) OVER () + 1): compute each window value, then re-evaluate the
	// surrounding expression with those values substituted in.
	for colIdx, ci := range selectCols {
		if len(ci.embeddedWindows) == 0 || ci.originalExpr == nil {
			continue
		}
		perRow := make(map[*query.WindowExpr][]interface{}, len(ci.embeddedWindows))
		for _, we := range ci.embeddedWindows {
			if (len(we.PartitionBy) > 0 || len(we.OrderBy) > 0) && !sameWindowOrdering(we, sortedBefore) {
				if o := c.windowFilesortOrder(we, rows, fullRows, selectCols, table, stmt, args, order); o != nil {
					order = o
				}
			}
			if len(we.PartitionBy) > 0 || len(we.OrderBy) > 0 {
				sortedBefore = we
			}
			perRow[we], order = c.computeWindowExprColumn(we, rows, fullRows, selectCols, table, args, order)
		}
		// Aggregates outside the windows (SUM(v) / SUM(SUM(v)) OVER ()) read
		// the group's computed columns (windowAggregateRefs made them);
		// evaluated on the row they were NULL.
		var outerAggs []*query.FunctionCall
		collectAggregatesFromExpr(ci.originalExpr, &outerAggs)
		aggCols := make([]int, len(outerAggs))
		for k, fc := range outerAggs {
			aggCols[k] = matchAggregateSelectCol(fc, selectCols)
		}
		for i := range rows {
			evalRow := rows[i]
			// The JOIN path calls evaluateWindowFunctions with table == nil,
			// so table.Columns would dereference nil here. Column resolution
			// for that path happens through selectCols (see
			// evalWindowExprOnRow), so an empty column list is correct; the
			// surrounding expression is re-evaluated only to substitute the
			// already-computed window values.
			var evalCols []ColumnDef
			if table != nil {
				evalCols = table.Columns
			}
			if i < len(fullRows) && fullRows[i] != nil {
				evalRow = fullRows[i]
			}
			ctx := NewEvalContext(c, evalRow, evalCols, args)
			wv := make(map[*query.WindowExpr]interface{}, len(ci.embeddedWindows))
			for _, we := range ci.embeddedWindows {
				wv[we] = perRow[we][i]
			}
			ctx.windowValues = wv
			expr := ci.originalExpr
			if len(outerAggs) > 0 {
				values := make(map[*query.FunctionCall]interface{}, len(outerAggs))
				for k, fc := range outerAggs {
					if j := aggCols[k]; j >= 0 && j < len(rows[i]) {
						values[fc] = rows[i][j]
					}
				}
				expr = replaceAggregatesInExpr(expr, values) // window nodes are kept
			}
			if val, err := ctx.evaluate(expr); err == nil {
				rows[i][colIdx] = val
			}
		}
	}
	// With an ORDER BY too: its stable sort leaves tied rows in this
	// order, as MySQL's filesort of the windowed rows does.
	if order != nil && stmt != nil {
		permuteRows(rows, order)
		if len(fullRows) == len(rows) {
			permuteRows(fullRows, order)
		}
	}

	return rows
}

// windowArgApprox reports a SUM/AVG window whose argument is a DOUBLE
// (sumAccumulator.approx); false when the columns are not known (joins).
func (c *Catalog) windowArgApprox(we *query.WindowExpr, table *TableDef) bool {
	if table == nil || len(we.Args) == 0 {
		return false
	}
	return query.ApproximateExpr(we.Args[0], &EvalContext{Catalog: c, Columns: table.Columns})
}

// windowRowOrder is the row order a window's sort leaves: partitions by
// their keys (NULL first, as MySQL sorts them), each partition's rows as
// evalWindowPartitions sorted them.
func windowRowOrder(partitions map[string][]windowPartEntry, partitionOrder []string, partitionKeys map[string][]interface{}, n int) []int {
	keys := append([]string(nil), partitionOrder...)
	sort.SliceStable(keys, func(a, b int) bool {
		ka, kb := partitionKeys[keys[a]], partitionKeys[keys[b]]
		for i := 0; i < len(ka) && i < len(kb); i++ {
			if c := compareValues(ka[i], kb[i]); c != 0 {
				return c < 0
			}
		}
		return false
	})
	order := make([]int, 0, n)
	for _, k := range keys {
		for _, e := range partitions[k] {
			order = append(order, e.originalIdx)
		}
	}
	return order
}

// permuteRows rearranges rows so that the i-th row is the order[i]-th
// one, in place (callers keep their slice).
func permuteRows(rows [][]interface{}, order []int) {
	if len(order) != len(rows) {
		return
	}
	src := append([][]interface{}(nil), rows...)
	for i, j := range order {
		rows[i] = src[j]
	}
}

// computeWindowExprColumn computes the per-row values of a single window
// expression over the given rows, returning a slice indexed by row
// position. It reads the rows in order (nil: as given) and also returns
// the order the window's sort leaves (see evaluateWindowFunctions; order
// itself for OVER ()).
func (c *Catalog) computeWindowExprColumn(we *query.WindowExpr, rows, fullRows [][]interface{}, selectCols []selectColInfo, table *TableDef, args []interface{}, order []int) ([]interface{}, []int) {
	partitions := make(map[string][]windowPartEntry)
	partitionOrder := []string{}
	partitionKeys := map[string][]interface{}{}
	pFolds := c.windowExprsFold(we.PartitionBy, selectCols, table)
	for n := range rows {
		i := n
		if order != nil {
			i = order[n]
		}
		row := rows[i]
		var fRow []interface{}
		if i < len(fullRows) {
			fRow = fullRows[i]
		}
		partKey := ""
		if len(we.PartitionBy) > 0 {
			// Collision-safe partition key (see evaluateWindowFunctions).
			keyVals := make([]interface{}, 0, len(we.PartitionBy))
			for pi, pExpr := range we.PartitionBy {
				keyVals = append(keyVals, foldAt(pFolds, pi, c.evalWindowExprOnRow(pExpr, row, selectCols, table, args, fRow)))
			}
			partKey = rowKeyForDedup(keyVals)
			if _, seen := partitionKeys[partKey]; !seen {
				partitionKeys[partKey] = keyVals
			}
		}
		if _, exists := partitions[partKey]; !exists {
			partitionOrder = append(partitionOrder, partKey)
		}
		partitions[partKey] = append(partitions[partKey], windowPartEntry{originalIdx: i, row: row, fullRow: fRow})
	}

	scratch := make([][]interface{}, len(rows))
	for i := range scratch {
		scratch[i] = make([]interface{}, 1)
	}
	c.evalWindowPartitions(scratch, 0, we, partitions, partitionOrder, selectCols, table, args)
	out := make([]interface{}, len(rows))
	for i := range scratch {
		out[i] = scratch[i][0]
	}
	if len(we.PartitionBy) > 0 || len(we.OrderBy) > 0 {
		order = windowRowOrder(partitions, partitionOrder, partitionKeys, len(rows))
	}
	return out, order
}

// aliasesOther reports whether the select column ci stands for something
// other than the column name: an alias of another column or of an
// expression (SELECT w AS v, SELECT w + 0 AS v), or a window or expression
// item. A window function's arguments and keys read source columns, never
// such an alias, as MySQL 8.4 and 8.0 resolve them (#62); bare keys over
// a derived table, view or CTE read the alias, which windowKeysReadAliases
// writes into them first. A column a star expanded or a hidden column
// (no sourceExpr) is the column itself.
func (ci selectColInfo) aliasesOther(name string) bool {
	switch e := ci.sourceExpr.(type) {
	case nil:
		return false
	case *query.Identifier:
		return !strings.EqualFold(e.Name, name)
	case *query.QualifiedIdentifier:
		return !strings.EqualFold(e.Column, name)
	}
	return true
}

// aliasesExpression reports whether ci is a select item naming an
// expression other than a column reference (SELECT *, -w AS v). MySQL
// binds a bare ORDER BY name to such an item before any column of that
// name, a star's included (find_item_in_list stops at the first
// non-field item whose name matches, #96).
func (ci selectColInfo) aliasesExpression() bool {
	switch ci.sourceExpr.(type) {
	case nil, *query.Identifier, *query.QualifiedIdentifier:
		return false
	}
	return true
}

// windowSourceColumn returns the hidden group column holding the source
// column ref names under an alias (windowSourceColumnName; a qualified
// reference also takes the bare name's), or -1.
func windowSourceColumn(selectCols []selectColInfo, ref query.Expression, width int) int {
	names := []string{windowSourceColumnName(ref)}
	if q, ok := ref.(*query.QualifiedIdentifier); ok {
		names = append(names, windowSourceColumnName(&query.Identifier{Name: q.Column}))
	}
	for _, name := range names {
		for i, ci := range selectCols {
			if i < width && ci.name == name {
				return i
			}
		}
	}
	return -1
}

func (c *Catalog) evalWindowExprOnRow(expr query.Expression, row []interface{}, selectCols []selectColInfo, table *TableDef, args []interface{}, fullRowOpt ...[]interface{}) interface{} {
	// First try to match against projected columns by name
	switch e := expr.(type) {
	case *query.Identifier:
		// A select column of the name, unless it is an alias of something
		// else (SELECT w AS v, SUM(v) OVER () sums the source v, #62:
		// selectColInfo.aliasesOther).
		alias := -1
		for i, ci := range selectCols {
			if strings.EqualFold(ci.name, e.Name) && i < len(row) {
				if ci.aliasesOther(e.Name) {
					if alias < 0 {
						alias = i
					}
					continue
				}
				return row[i]
			}
		}
		// Look in table columns using the full row if available
		if table != nil {
			// Try full row first (has all table columns)
			if len(fullRowOpt) > 0 && fullRowOpt[0] != nil {
				if idx := table.GetColumnIndex(e.Name); idx >= 0 && idx < len(fullRowOpt[0]) {
					return fullRowOpt[0][idx]
				}
			}
		}
		// Grouped rows: the group's value of the source column, computed
		// under the alias (addHiddenWindowGroupColumns, #64).
		if alias >= 0 {
			if i := windowSourceColumn(selectCols, e, len(row)); i >= 0 {
				return row[i]
			}
		}
		// No source column: the alias (names no source column has).
		if alias >= 0 {
			return row[alias]
		}
		if table != nil {
			// Fallback to projected row
			if idx := table.GetColumnIndex(e.Name); idx >= 0 && idx < len(row) {
				return row[idx]
			}
		}
	case *query.QualifiedIdentifier:
		// A qualified name never names an alias: select columns that alias
		// something else are passed over while a source column remains.
		alias := -1
		// First try exact match with table name
		for i, ci := range selectCols {
			if strings.EqualFold(ci.name, e.Column) && strings.EqualFold(ci.tableName, e.Table) && i < len(row) {
				if ci.aliasesOther(e.Column) {
					if alias < 0 {
						alias = i
					}
					continue
				}
				return row[i]
			}
		}
		// Fallback to column-name-only match
		for i, ci := range selectCols {
			if strings.EqualFold(ci.name, e.Column) && i < len(row) {
				if ci.aliasesOther(e.Column) {
					if alias < 0 {
						alias = i
					}
					continue
				}
				return row[i]
			}
		}
		// Try full row for qualified identifiers too
		if table != nil && len(fullRowOpt) > 0 && fullRowOpt[0] != nil {
			if idx := table.GetColumnIndex(e.Column); idx >= 0 && idx < len(fullRowOpt[0]) {
				return fullRowOpt[0][idx]
			}
		}
		if alias >= 0 {
			if i := windowSourceColumn(selectCols, e, len(row)); i >= 0 {
				return row[i]
			}
			return row[alias]
		}
	case *query.NumberLiteral:
		// Evaluate keeps integers and long decimals exact (Value is a
		// float64: SUM(12345678.123456789) OVER () lost its last digits).
		if v, err := e.Evaluate(nil); err == nil {
			return v
		}
		return e.Value
	case *query.StringLiteral:
		return e.Value
	case *query.FunctionCall:
		// Over grouped rows an aggregate (RANK() OVER (ORDER BY SUM(x)),
		// SUM(COUNT(*)) OVER ()) is not computable per row: it must read the
		// group's already-computed aggregate column. Without this it fell
		// through to evaluation with table=nil and became NULL for every row.
		if isAggregateCall(e) {
			if i := matchAggregateSelectCol(e, selectCols); i >= 0 && i < len(row) {
				return row[i]
			}
		}
	}

	// An expression over aggregates (SUM(c) / 2) reads the group column
	// computed for it (addHiddenGroupOrderByExprs over windowAggregateRefs),
	// else each aggregate from its column, evaluating the rest on the row.
	for i, ci := range selectCols {
		if ci.hasEmbeddedAgg && ci.originalExpr == expr && i < len(row) {
			return row[i]
		}
	}
	if _, isCall := expr.(*query.FunctionCall); !isCall || !isAggregateCall(expr.(*query.FunctionCall)) {
		var aggs []*query.FunctionCall
		collectAggregatesFromExpr(expr, &aggs)
		if len(aggs) > 0 {
			values := make(map[*query.FunctionCall]interface{}, len(aggs))
			for _, fc := range aggs {
				if i := matchAggregateSelectCol(fc, selectCols); i >= 0 && i < len(row) {
					values[fc] = row[i]
				}
			}
			if len(values) == len(aggs) {
				expr = replaceAggregatesInExpr(expr, values)
				if table == nil {
					// Grouped rows have no table row: the rest of the
					// expression must be constant or read the select list.
					if v, err := evaluateExpression(c, nil, nil, expr, args); err == nil {
						return v
					}
				}
			}
		}
	}

	// Fallback: try evaluateExpression with full row if available
	if table != nil && len(fullRowOpt) > 0 && fullRowOpt[0] != nil {
		val, err := evaluateExpression(c, fullRowOpt[0], table.Columns, expr, args)
		if err == nil {
			return val
		}
	}
	// Final fallback: try evaluateExpression with projected row
	if table != nil {
		val, err := evaluateExpression(c, row, table.Columns, expr, args)
		if err == nil {
			return val
		}
	}
	return nil
}

// matchAggregateSelectCol returns the index of the aggregate select column
// computing the same aggregate as fc, or -1.
func matchAggregateSelectCol(fc *query.FunctionCall, selectCols []selectColInfo) int {
	funcName := toUpperFast(fc.Name)
	colName := "*"
	var argSQL string
	if len(fc.Args) > 0 {
		switch arg := fc.Args[0].(type) {
		case *query.Identifier:
			colName = arg.Name
		case *query.QualifiedIdentifier:
			colName = arg.Column
		case *query.StarExpr:
		default:
			argSQL = exprToSQL(arg)
		}
	}
	for i, sc := range selectCols {
		if !sc.isAggregate || !strings.EqualFold(sc.aggregateType, funcName) || sc.isDistinct != fc.Distinct {
			continue
		}
		if !aggregateFiltersMatch(sc.aggregateFilter, fc.Filter) {
			continue
		}
		// An expression argument is compared by its SQL text: the hidden
		// column's aggregateCol holds its display text, never "*", so
		// SUM(c / d) inside a window matched no column and read NULL.
		if argSQL != "" {
			if sc.aggregateExpr == nil || exprToSQL(sc.aggregateExpr) != argSQL {
				continue
			}
		} else if !strings.EqualFold(sc.aggregateCol, colName) {
			continue
		}
		return i
	}
	return -1
}

// windowsReadAggregates reports whether a window function of the select
// list reads an aggregate (in its arguments, PARTITION BY or ORDER BY).
func windowsReadAggregates(selectCols []selectColInfo) bool {
	for _, ref := range windowAggregateRefs(selectCols) {
		if exprHasAggregate(ref.Expr) {
			return true
		}
	}
	return false
}

// windowAggregateRefs returns every expression a window function over grouped
// rows reads — function arguments, PARTITION BY and ORDER BY — as ORDER BY
// terms, so aggregates inside them can be added as hidden group columns.
func windowAggregateRefs(selectCols []selectColInfo) []*query.OrderByExpr {
	var refs []*query.OrderByExpr
	add := func(we *query.WindowExpr) {
		if we == nil {
			return
		}
		for _, a := range we.Args {
			refs = append(refs, &query.OrderByExpr{Expr: a})
		}
		for _, p := range we.PartitionBy {
			refs = append(refs, &query.OrderByExpr{Expr: p})
		}
		refs = append(refs, we.OrderBy...)
	}
	for _, ci := range selectCols {
		if ci.isWindow {
			add(ci.windowExpr)
		}
		for _, we := range ci.embeddedWindows {
			add(we)
		}
		if len(ci.embeddedWindows) > 0 && ci.originalExpr != nil {
			// The aggregates around the windows need group columns too.
			var aggs []*query.FunctionCall
			collectAggregatesFromExpr(ci.originalExpr, &aggs)
			for _, fc := range aggs {
				refs = append(refs, &query.OrderByExpr{Expr: fc})
			}
		}
	}
	return refs
}

// bindFrameParams returns we with the offsets of its `? PRECEDING|FOLLOWING`
// frame bounds read from args (a copy; the statement may be cached). A
// missing, NULL or negative argument leaves the frame as written (offset 0).
func bindFrameParams(we *query.WindowExpr, args []interface{}) *query.WindowExpr {
	f := we.Frame
	if f == nil || ((f.Start == nil || f.Start.Param == nil) && (f.End == nil || f.End.Param == nil)) {
		return we
	}
	bind := func(b *query.WindowFrameBound) *query.WindowFrameBound {
		if b == nil || b.Param == nil {
			return b
		}
		cp := *b
		if i := b.Param.Index; i >= 0 && i < len(args) {
			if n, ok := toFloat64(arithmeticOperand(args[i])); ok && n >= 0 {
				cp.Offset = int(n)
				if n != math.Trunc(n) {
					cp.Fraction = n // RANGE ? PRECEDING with 1.5
				}
			}
		}
		return &cp
	}
	fc := *f
	fc.Start, fc.End = bind(f.Start), bind(f.End)
	wc := *we
	wc.Frame = &fc
	return &wc
}

func (c *Catalog) evalWindowPartitions(rows [][]interface{}, colIdx int, we *query.WindowExpr, partitions map[string][]windowPartEntry, partitionOrder []string, selectCols []selectColInfo, table *TableDef, args []interface{}) {
	we = bindFrameParams(we, args)
	obFolds := c.windowOrderFolds(we, selectCols, table)
	obJSON := windowOrderJSONKinds(we, selectCols, table)
	// Process each partition
	for _, pk := range partitionOrder {
		entries := partitions[pk]

		// Sort within partition by window ORDER BY
		if len(we.OrderBy) > 0 {
			// Each row's sort key is evaluated once, not twice per
			// comparison (ROW_NUMBER() OVER (ORDER BY v) over 100k rows
			// spent most of its time re-evaluating v).
			for i := range entries {
				vals := make([]interface{}, len(we.OrderBy))
				for k, ob := range we.OrderBy {
					vals[k] = foldAt(obFolds, k, c.evalWindowExprOnRow(ob.Expr, entries[i].row, selectCols, table, args, entries[i].fullRow))
				}
				entries[i].orderByVals = vals
			}
			// Sorted as indexes with the original position breaking ties
			// (stable without SliceStable's reflective struct swaps, which
			// were a third of the sort's time).
			less := func(a, b int) bool {
				for k, ob := range we.OrderBy {
					va, vb := entries[a].orderByVals[k], entries[b].orderByVals[k]
					if va == nil || vb == nil {
						if va == nil && vb == nil {
							continue // tie on this key; move to next
						}
						// Default NULL placement: last for ASC, first for DESC.
						// NULLS FIRST/LAST overrides when explicitly specified.
						nullsFirst := !ob.Desc // MySQL: NULLs first ASC, last DESC
						if ob.NullsSpecified {
							nullsFirst = ob.NullsFirst
						}
						if va == nil {
							return nullsFirst // a is NULL: place first iff nullsFirst
						}
						return !nullsFirst // b is NULL: a (non-NULL) first iff !nullsFirst
					}
					cmp := compareValues(va, vb)
					if k < len(obJSON) && obJSON[k] != 0 {
						if jc, ok := query.CompareJSONOperands(va, vb, obJSON[k]); ok {
							cmp = jc
						}
					}
					if cmp == 0 {
						continue
					}
					if ob.Desc {
						return cmp > 0
					}
					return cmp < 0
				}
				return false
			}
			idx := make([]int, len(entries))
			for i := range idx {
				idx[i] = i
			}
			slices.SortFunc(idx, func(a, b int) int {
				switch {
				case less(a, b):
					return -1
				case less(b, a):
					return 1
				}
				return a - b
			})
			sorted := make([]windowPartEntry, len(entries))
			for i, j := range idx {
				sorted[i] = entries[j]
			}
			copy(entries, sorted)
			// The sort keys are the ORDER BY values for peer detection
			// (JSON ones as their peer keys), so JOIN/CTE contexts never
			// re-evaluate ORDER BY expressions.
			for j := range obJSON {
				if obJSON[j] == 0 || j >= len(we.OrderBy) {
					continue
				}
				for i := range entries {
					entries[i].orderByVals[j] = jsonPeerKey(entries[i].orderByVals[j], obJSON[j])
				}
			}
		}

		// Compute window function values
		if c.evalWindowRankFunc(rows, colIdx, entries, we, selectCols, table, args) {
			continue
		}
		if c.evalWindowOffsetFunc(rows, colIdx, entries, we, selectCols, table, args) {
			continue
		}
		if c.evalWindowAggFunc(rows, colIdx, entries, we, selectCols, table, args) {
			continue
		}
	}
}

// evalWindowRankFunc handles ROW_NUMBER, RANK, DENSE_RANK window functions.
func (c *Catalog) evalWindowRankFunc(rows [][]interface{}, colIdx int, entries []windowPartEntry, we *query.WindowExpr, selectCols []selectColInfo, table *TableDef, args []interface{}) bool {
	switch we.Function {
	case "ROW_NUMBER":
		for i, entry := range entries {
			rows[entry.originalIdx][colIdx] = int64(i + 1)
		}
		return true

	case "RANK":
		rank := 1
		for i, entry := range entries {
			if i > 0 {
				changed := false
				for j := range we.OrderBy {
					if compareValues(entries[i-1].orderByVals[j], entry.orderByVals[j]) != 0 {
						changed = true
						break
					}
				}
				if changed {
					rank = i + 1
				}
			}
			rows[entry.originalIdx][colIdx] = int64(rank)
		}
		return true

	case "DENSE_RANK":
		denseRank := 1
		for i, entry := range entries {
			if i > 0 {
				changed := false
				for j := range we.OrderBy {
					if compareValues(entries[i-1].orderByVals[j], entry.orderByVals[j]) != 0 {
						changed = true
						break
					}
				}
				if changed {
					denseRank++
				}
			}
			rows[entry.originalIdx][colIdx] = int64(denseRank)
		}
		return true

	case "PERCENT_RANK":
		// (rank - 1) / (n - 1); 0 for a single row.
		n := len(entries)
		rank := 1
		for i, entry := range entries {
			if i > 0 && !c.windowSamePeer(we, entries[i-1], entry, selectCols, table, args) {
				rank = i + 1
			}
			var pr float64
			if n > 1 {
				pr = float64(rank-1) / float64(n-1)
			}
			rows[entry.originalIdx][colIdx] = pr
		}
		return true

	case "CUME_DIST":
		// (rows ordered <= current, i.e. through the last peer) / n.
		n := len(entries)
		for i := 0; i < n; {
			j := i
			for j+1 < n && c.windowSamePeer(we, entries[i], entries[j+1], selectCols, table, args) {
				j++
			}
			cd := float64(j+1) / float64(n)
			for k := i; k <= j; k++ {
				rows[entries[k].originalIdx][colIdx] = cd
			}
			i = j + 1
		}
		return true
	}
	return false
}

// windowSamePeer reports whether two entries share the same ORDER BY values
// (i.e. they are peers for ranking purposes). With no ORDER BY, all rows peer.
// Uses pre-computed orderByVals captured after sorting, avoiding re-evaluation
// that can produce wrong results in JOIN/CTE contexts.
func (c *Catalog) windowSamePeer(we *query.WindowExpr, e1, e2 windowPartEntry, selectCols []selectColInfo, table *TableDef, args []interface{}) bool {
	for i := range we.OrderBy {
		if compareValues(e1.orderByVals[i], e2.orderByVals[i]) != 0 {
			return false
		}
	}
	return true
}

// evalWindowOffsetFunc handles LAG, LEAD, FIRST_VALUE, LAST_VALUE, NTILE, NTH_VALUE window functions.
func (c *Catalog) evalWindowOffsetFunc(rows [][]interface{}, colIdx int, entries []windowPartEntry, we *query.WindowExpr, selectCols []selectColInfo, table *TableDef, args []interface{}) bool {
	if we.Frame != nil {
		switch we.Function {
		case "FIRST_VALUE", "LAST_VALUE", "NTH_VALUE":
			frame := newWindowFrameResolver(we, entries)
			for i, entry := range entries {
				rows[entry.originalIdx][colIdx] = nil
				start, end := frame.bounds(i)
				if start > end || len(we.Args) == 0 {
					continue
				}
				target := start
				if we.Function == "LAST_VALUE" {
					target = end
				} else if we.Function == "NTH_VALUE" {
					if len(we.Args) < 2 {
						continue
					}
					num, ok := toInt64(c.evalWindowExprOnRow(we.Args[1], entry.row, selectCols, table, args, entry.fullRow))
					if !ok || num < 1 || num > int64(end-start+1) {
						continue
					}
					target += int(num) - 1
				}
				valueEntry := entries[target]
				rows[entry.originalIdx][colIdx] = c.evalWindowExprOnRow(we.Args[0], valueEntry.row, selectCols, table, args, valueEntry.fullRow)
			}
			return true
		}
	}
	switch we.Function {
	case "LAG":
		for i, entry := range entries {
			offset := int64(1)
			if len(we.Args) >= 2 {
				if num, ok := toInt64(c.evalWindowExprOnRow(we.Args[1], entry.row, selectCols, table, args, entry.fullRow)); ok {
					offset = num
				}
			}
			if offset >= 0 && offset <= int64(i) {
				target := i - int(offset)
				if len(we.Args) > 0 {
					rows[entry.originalIdx][colIdx] = c.evalWindowExprOnRow(we.Args[0], entries[target].row, selectCols, table, args, entries[target].fullRow)
				}
			} else {
				// The default expression is evaluated against the current
				// (out-of-range) row, not the partition's first row.
				var defaultVal interface{}
				if len(we.Args) >= 3 {
					defaultVal = c.evalWindowExprOnRow(we.Args[2], entry.row, selectCols, table, args, entry.fullRow)
				}
				rows[entry.originalIdx][colIdx] = defaultVal
			}
		}
		return true

	case "LEAD":
		for i, entry := range entries {
			offset := int64(1)
			if len(we.Args) >= 2 {
				if num, ok := toInt64(c.evalWindowExprOnRow(we.Args[1], entry.row, selectCols, table, args, entry.fullRow)); ok {
					offset = num
				}
			}
			if offset >= 0 && offset < int64(len(entries)-i) {
				target := i + int(offset)
				if len(we.Args) > 0 {
					rows[entry.originalIdx][colIdx] = c.evalWindowExprOnRow(we.Args[0], entries[target].row, selectCols, table, args, entries[target].fullRow)
				}
			} else {
				// The default expression is evaluated against the current
				// (out-of-range) row, not the partition's first row.
				var defaultVal interface{}
				if len(we.Args) >= 3 {
					defaultVal = c.evalWindowExprOnRow(we.Args[2], entry.row, selectCols, table, args, entry.fullRow)
				}
				rows[entry.originalIdx][colIdx] = defaultVal
			}
		}
		return true

	case "FIRST_VALUE":
		if len(entries) > 0 && len(we.Args) > 0 {
			firstVal := c.evalWindowExprOnRow(we.Args[0], entries[0].row, selectCols, table, args, entries[0].fullRow)
			for _, entry := range entries {
				rows[entry.originalIdx][colIdx] = firstVal
			}
		}
		return true

	case "LAST_VALUE":
		if len(entries) > 0 && len(we.Args) > 0 {
			if len(we.OrderBy) > 0 && we.Frame == nil {
				// Default frame is RANGE UNBOUNDED PRECEDING AND CURRENT ROW, so
				// LAST_VALUE is the running last value: the value of the last peer
				// of the current row (peers share the ORDER BY key).
				n := len(entries)
				for i := 0; i < n; {
					j := i
					for j+1 < n && c.windowSamePeer(we, entries[i], entries[j+1], selectCols, table, args) {
						j++
					}
					lastVal := c.evalWindowExprOnRow(we.Args[0], entries[j].row, selectCols, table, args, entries[j].fullRow)
					for k := i; k <= j; k++ {
						rows[entries[k].originalIdx][colIdx] = lastVal
					}
					i = j + 1
				}
			} else {
				lastVal := c.evalWindowExprOnRow(we.Args[0], entries[len(entries)-1].row, selectCols, table, args, entries[len(entries)-1].fullRow)
				for _, entry := range entries {
					rows[entry.originalIdx][colIdx] = lastVal
				}
			}
		}
		return true

	case "NTILE":
		if len(we.Args) > 0 && len(entries) > 0 {
			entry := entries[0]
			if num, ok := toInt64(c.evalWindowExprOnRow(we.Args[0], entry.row, selectCols, table, args, entry.fullRow)); ok {
				if num > int64(len(entries)) {
					num = int64(len(entries))
				}
				numBuckets := int(num)
				if numBuckets > 0 {
					// Standard SQL: the first (n % buckets) buckets are one row
					// larger than the rest. Distribute the remainder into the
					// leading buckets instead of using a single ceil-size bucket
					// (which starves the trailing buckets).
					n := len(entries)
					base := n / numBuckets
					rem := n % numBuckets
					largeCount := rem * (base + 1) // rows covered by the larger buckets
					for i, entry := range entries {
						var bucket int64
						if i < largeCount {
							bucket = int64(i/(base+1)) + 1
						} else {
							bucket = int64(rem) + int64((i-largeCount)/base) + 1
						}
						rows[entry.originalIdx][colIdx] = bucket
					}
				}
			}
		}
		return true

	case "NTH_VALUE":
		if len(we.Args) >= 2 && len(entries) > 0 {
			entry := entries[0]
			if num, ok := toInt64(c.evalWindowExprOnRow(we.Args[1], entry.row, selectCols, table, args, entry.fullRow)); ok {
				if num >= 1 && num <= int64(len(entries)) {
					n := int(num)
					nthVal := c.evalWindowExprOnRow(we.Args[0], entries[n-1].row, selectCols, table, args, entries[n-1].fullRow)
					if len(we.OrderBy) > 0 && we.Frame == nil {
						// Default frame ends at the current row's last peer; the
						// nth value is only visible once the frame has grown to
						// include index n-1, otherwise the result is NULL.
						total := len(entries)
						for i := 0; i < total; {
							j := i
							for j+1 < total && c.windowSamePeer(we, entries[i], entries[j+1], selectCols, table, args) {
								j++
							}
							for k := i; k <= j; k++ {
								if j >= n-1 {
									rows[entries[k].originalIdx][colIdx] = nthVal
								} else {
									rows[entries[k].originalIdx][colIdx] = nil
								}
							}
							i = j + 1
						}
					} else {
						for _, entry := range entries {
							rows[entry.originalIdx][colIdx] = nthVal
						}
					}
				}
			}
		}
		return true
	}
	return false
}

// evalWindowAggFunc handles COUNT, SUM, AVG, MIN, MAX window aggregate functions.
func (c *Catalog) evalWindowAggFunc(rows [][]interface{}, colIdx int, entries []windowPartEntry, we *query.WindowExpr, selectCols []selectColInfo, table *TableDef, args []interface{}) bool {
	// Explicit window frame (ROWS/RANGE BETWEEN ...) takes a dedicated path so
	// the default (frame-less) running/partition behavior below is untouched.
	if we.Frame != nil {
		if c.evalWindowAggFrame(rows, colIdx, entries, we, selectCols, table, args) {
			return true
		}
	}
	switch we.Function {
	case "COUNT":
		isStar := len(we.Args) == 0
		if len(we.Args) > 0 {
			_, isStar = we.Args[0].(*query.StarExpr)
		}
		if len(we.OrderBy) > 0 {
			count := int64(0)
			i := 0
			for i < len(entries) {
				j := i
				for j+1 < len(entries) && c.windowSamePeer(we, entries[i], entries[j+1], selectCols, table, args) {
					j++
				}
				for k := i; k <= j; k++ {
					if c.windowEntryPassesFilter(we, entries[k], selectCols, table, args) {
						if isStar {
							count++
						} else {
							val := c.evalWindowExprOnRow(we.Args[0], entries[k].row, selectCols, table, args, entries[k].fullRow)
							if val != nil {
								count++
							}
						}
					}
				}
				for k := i; k <= j; k++ {
					rows[entries[k].originalIdx][colIdx] = count
				}
				i = j + 1
			}
		} else {
			count := int64(0)
			for _, entry := range entries {
				if c.windowEntryPassesFilter(we, entry, selectCols, table, args) {
					if isStar {
						count++
						continue
					}
					val := c.evalWindowExprOnRow(we.Args[0], entry.row, selectCols, table, args, entry.fullRow)
					if val != nil {
						count++
					}
				}
			}
			for _, entry := range entries {
				rows[entry.originalIdx][colIdx] = count
			}
		}
		return true

	case "SUM":
		if len(we.Args) > 0 {
			if len(we.OrderBy) > 0 {
				acc := c.windowAccumulator(we, table)
				i := 0
				for i < len(entries) {
					j := i
					for j+1 < len(entries) && c.windowSamePeer(we, entries[i], entries[j+1], selectCols, table, args) {
						j++
					}
					for k := i; k <= j; k++ {
						if c.windowEntryPassesFilter(we, entries[k], selectCols, table, args) {
							acc.add(c.evalWindowExprOnRow(we.Args[0], entries[k].row, selectCols, table, args, entries[k].fullRow))
						}
					}
					runningSum := acc.result()
					for k := i; k <= j; k++ {
						rows[entries[k].originalIdx][colIdx] = runningSum
					}
					i = j + 1
				}
			} else {
				acc := c.windowAccumulator(we, table)
				for _, entry := range entries {
					if c.windowEntryPassesFilter(we, entry, selectCols, table, args) {
						acc.add(c.evalWindowExprOnRow(we.Args[0], entry.row, selectCols, table, args, entry.fullRow))
					}
				}
				sum := acc.result()
				for _, entry := range entries {
					rows[entry.originalIdx][colIdx] = sum
				}
			}
		}
		return true

	case "AVG":
		if len(we.Args) > 0 && len(entries) > 0 {
			if len(we.OrderBy) > 0 {
				acc := c.windowAccumulator(we, table)
				var count int64
				i := 0
				for i < len(entries) {
					j := i
					for j+1 < len(entries) && c.windowSamePeer(we, entries[i], entries[j+1], selectCols, table, args) {
						j++
					}
					for k := i; k <= j; k++ {
						if c.windowEntryPassesFilter(we, entries[k], selectCols, table, args) {
							val := c.evalWindowExprOnRow(we.Args[0], entries[k].row, selectCols, table, args, entries[k].fullRow)
							if val != nil {
								if _, ok := toFloat64(arithmeticOperand(val)); ok {
									acc.add(val)
									count++
								}
							}
						}
					}
					avg := acc.average(count)
					for k := i; k <= j; k++ {
						rows[entries[k].originalIdx][colIdx] = avg
					}
					i = j + 1
				}
			} else {
				acc := c.windowAccumulator(we, table)
				var count int64
				for _, entry := range entries {
					if c.windowEntryPassesFilter(we, entry, selectCols, table, args) {
						val := c.evalWindowExprOnRow(we.Args[0], entry.row, selectCols, table, args, entry.fullRow)
						if val != nil {
							if _, ok := toFloat64(arithmeticOperand(val)); ok {
								acc.add(val)
								count++
							}
						}
					}
				}
				avg := acc.average(count)
				for _, entry := range entries {
					rows[entry.originalIdx][colIdx] = avg
				}
			}
		}
		return true

	case "MIN":
		if len(we.Args) > 0 && len(entries) > 0 {
			argFold := c.windowExprFolds(we.Args[0], selectCols, table)
			if len(we.OrderBy) > 0 {
				var minVal interface{}
				i := 0
				for i < len(entries) {
					j := i
					for j+1 < len(entries) && c.windowSamePeer(we, entries[i], entries[j+1], selectCols, table, args) {
						j++
					}
					for k := i; k <= j; k++ {
						if c.windowEntryPassesFilter(we, entries[k], selectCols, table, args) {
							val := c.evalWindowExprOnRow(we.Args[0], entries[k].row, selectCols, table, args, entries[k].fullRow)
							if val != nil && (minVal == nil || minMaxCompare(argFold, val, minVal) < 0) {
								minVal = val
							}
						}
					}
					for k := i; k <= j; k++ {
						rows[entries[k].originalIdx][colIdx] = minVal
					}
					i = j + 1
				}
			} else {
				var minVal interface{}
				for _, entry := range entries {
					if !c.windowEntryPassesFilter(we, entry, selectCols, table, args) {
						continue
					}
					val := c.evalWindowExprOnRow(we.Args[0], entry.row, selectCols, table, args, entry.fullRow)
					if val != nil && (minVal == nil || minMaxCompare(argFold, val, minVal) < 0) {
						minVal = val
					}
				}
				for _, entry := range entries {
					rows[entry.originalIdx][colIdx] = minVal
				}
			}
		}
		return true

	case "MAX":
		if len(we.Args) > 0 && len(entries) > 0 {
			argFold := c.windowExprFolds(we.Args[0], selectCols, table)
			if len(we.OrderBy) > 0 {
				var maxVal interface{}
				i := 0
				for i < len(entries) {
					j := i
					for j+1 < len(entries) && c.windowSamePeer(we, entries[i], entries[j+1], selectCols, table, args) {
						j++
					}
					for k := i; k <= j; k++ {
						if c.windowEntryPassesFilter(we, entries[k], selectCols, table, args) {
							val := c.evalWindowExprOnRow(we.Args[0], entries[k].row, selectCols, table, args, entries[k].fullRow)
							if val != nil && (maxVal == nil || minMaxCompare(argFold, val, maxVal) > 0) {
								maxVal = val
							}
						}
					}
					for k := i; k <= j; k++ {
						rows[entries[k].originalIdx][colIdx] = maxVal
					}
					i = j + 1
				}
			} else {
				var maxVal interface{}
				for _, entry := range entries {
					if !c.windowEntryPassesFilter(we, entry, selectCols, table, args) {
						continue
					}
					val := c.evalWindowExprOnRow(we.Args[0], entry.row, selectCols, table, args, entry.fullRow)
					if val != nil && (maxVal == nil || minMaxCompare(argFold, val, maxVal) > 0) {
						maxVal = val
					}
				}
				for _, entry := range entries {
					rows[entry.originalIdx][colIdx] = maxVal
				}
			}
		}
		return true
	}
	switch we.Function {
	case "STDDEV", "STDDEV_POP", "STDDEV_SAMP", "STD", "VARIANCE", "VAR_POP", "VAR_SAMP", "BIT_AND", "BIT_OR", "BIT_XOR":
		c.evalWindowStatAgg(rows, colIdx, entries, we, selectCols, table, args)
		return true
	case "JSON_ARRAYAGG", "JSON_OBJECTAGG", "ST_COLLECT":
		c.evalWindowJSONAgg(rows, colIdx, entries, we, selectCols, table, args)
		return true
	}
	return false
}

// evalWindowJSONAgg computes JSON_ARRAYAGG(x) / JSON_OBJECTAGG(k, v) (and
// ST_Collect(g)) OVER
// (...) over each row's frame (an explicit frame, else up to the last
// peer with ORDER BY, else the partition), embedding values as the
// grouped aggregates do. They were NULL.
func (c *Catalog) evalWindowJSONAgg(rows [][]interface{}, colIdx int, entries []windowPartEntry, we *query.WindowExpr, selectCols []selectColInfo, table *TableDef, args []interface{}) {
	n := len(entries)
	isObject := we.Function == "JSON_OBJECTAGG"
	if (isObject && len(we.Args) < 2) || len(we.Args) < 1 {
		return
	}
	vals := make([]interface{}, n)
	keys := make([]interface{}, n)
	valueArg := we.Args[0]
	if isObject {
		valueArg = we.Args[1]
	}
	for i, entry := range entries {
		ctx := NewEvalContext(c, nil, nil, args)
		if table != nil && entry.fullRow != nil {
			ctx = NewEvalContext(c, entry.fullRow, table.Columns, args)
		}
		v := c.evalWindowExprOnRow(valueArg, entry.row, selectCols, table, args, entry.fullRow)
		if we.Function == "ST_COLLECT" {
			vals[i] = v
			continue
		}
		vals[i] = query.JSONArgument(valueArg, v, ctx)
		if isObject {
			keys[i] = c.evalWindowExprOnRow(we.Args[0], entry.row, selectCols, table, args, entry.fullRow)
		}
	}
	var frame *windowFrameResolver
	if we.Frame != nil {
		frame = newWindowFrameResolver(we, entries)
	}
	peerEnd := -1
	for i, entry := range entries {
		start, end := 0, n-1
		switch {
		case frame != nil:
			start, end = frame.bounds(i)
		case len(we.OrderBy) > 0:
			if i > peerEnd {
				peerEnd = i
				for peerEnd+1 < n && c.windowSamePeer(we, entries[i], entries[peerEnd+1], selectCols, table, args) {
					peerEnd++
				}
			}
			end = peerEnd
		}
		if end < start {
			rows[entry.originalIdx][colIdx] = nil
			continue
		}
		if we.Function == "ST_COLLECT" {
			// Window evaluation cannot fail the statement: an invalid
			// geometry or mixed SRIDs give NULL with the error as a warning.
			v := stCollect(vals[start : end+1])
			if err := aggregateFailureErr(v); err != nil {
				noteWarning(err)
				v = nil
			}
			rows[entry.originalIdx][colIdx] = v
			continue
		}
		var out []byte
		var err error
		if isObject {
			obj := make(map[string]interface{}, end-start+1)
			for k := start; k <= end; k++ {
				if keys[k] != nil {
					obj[ValueToStringKey(keys[k])] = vals[k]
				}
			}
			out, err = json.Marshal(obj)
		} else {
			out, err = json.Marshal(vals[start : end+1])
		}
		if err != nil {
			rows[entry.originalIdx][colIdx] = nil
			continue
		}
		rows[entry.originalIdx][colIdx] = query.MySQLJSONLayout(string(out))
	}
}

func (c *Catalog) windowEntryPassesFilter(we *query.WindowExpr, entry windowPartEntry, selectCols []selectColInfo, table *TableDef, args []interface{}) bool {
	if we.Filter == nil {
		return true
	}
	val := c.evalWindowExprOnRow(we.Filter, entry.row, selectCols, table, args, entry.fullRow)
	return val != nil && toBool(val)
}

// frameRowBound resolves one frame bound to a physical (inclusive) row index for
// the row at position i within a partition of n rows.
func frameRowBound(b *query.WindowFrameBound, i, n int) int {
	if b == nil {
		return i
	}
	switch b.Type {
	case "UNBOUNDED_PRECEDING":
		return 0
	case "PRECEDING":
		return i - b.Offset
	case "CURRENT_ROW":
		return i
	case "FOLLOWING":
		return i + b.Offset
	case "UNBOUNDED_FOLLOWING":
		return n - 1
	}
	return i
}

// windowFrameResolver resolves an explicit frame (ROWS/RANGE BETWEEN ...) to
// physical row positions within one sorted partition.
//
// ROWS bounds count rows. RANGE bounds are value based: CURRENT ROW extends
// to the row's peers (equal ORDER BY values), and <n> PRECEDING/FOLLOWING
// covers the rows whose ORDER BY value lies within n of the current row's
// (the parser requires exactly one ORDER BY item for that form). Both used to
// be treated as ROWS, so an explicit RANGE frame silently dropped peers or
// counted rows instead of values. A row whose ORDER BY value is NULL, or a
// partition whose values are not numeric, gets its peers as the offset
// frame.
type windowFrameResolver struct {
	frame     *query.WindowFrame
	n         int
	peerStart []int // RANGE: first peer of each row
	peerEnd   []int // RANGE: last peer of each row
	keys      []float64
	numeric   bool // RANGE offsets: every non-NULL key is numeric
	nnStart   int  // RANGE offsets: non-NULL keys occupy [nnStart, nnEnd)
	nnEnd     int
	desc      bool
}

func newWindowFrameResolver(we *query.WindowExpr, entries []windowPartEntry) *windowFrameResolver {
	r := &windowFrameResolver{frame: we.Frame, n: len(entries)}
	if r.frame == nil || r.frame.Mode != "RANGE" {
		return r
	}
	n := len(entries)
	samePeer := func(a, b int) bool {
		for k := range we.OrderBy {
			if compareValues(entries[a].orderByVals[k], entries[b].orderByVals[k]) != 0 {
				return false
			}
		}
		return true
	}
	r.peerStart = make([]int, n)
	r.peerEnd = make([]int, n)
	for i := 0; i < n; {
		j := i
		for j+1 < n && samePeer(i, j+1) {
			j++
		}
		for k := i; k <= j; k++ {
			r.peerStart[k] = i
			r.peerEnd[k] = j
		}
		i = j + 1
	}
	if len(we.OrderBy) != 1 {
		return r
	}
	r.desc = we.OrderBy[0].Desc
	temporal := (r.frame.Start != nil && r.frame.Start.Unit != "") || (r.frame.End != nil && r.frame.End.Unit != "")
	r.keys = make([]float64, n)
	r.numeric = true
	r.nnStart, r.nnEnd = -1, -1
	for i, e := range entries {
		v := e.orderByVals[0]
		if v == nil {
			continue
		}
		if r.nnStart < 0 {
			r.nnStart = i
		} else if r.nnEnd != i {
			r.numeric = false // NULLs are not at one end
		}
		r.nnEnd = i + 1
		f, ok := toFloat64(v)
		if temporal {
			// INTERVAL bounds: keys are times, as Unix seconds.
			var t time.Time
			if t, ok = parseFlexibleTimeValue(v); ok {
				f = float64(t.UnixNano()) / 1e9
			}
		}
		if !ok {
			r.numeric = false
		}
		r.keys[i] = f
	}
	if r.nnStart < 0 {
		r.numeric = false
	}
	return r
}

// bounds returns the inclusive frame [start, end] of row i, clamped to the
// partition; start > end means an empty frame.
func (r *windowFrameResolver) bounds(i int) (int, int) {
	start := r.bound(r.frame.Start, i, true)
	end := r.bound(r.frame.End, i, false)
	if start < 0 {
		start = 0
	}
	if end > r.n-1 {
		end = r.n - 1
	}
	return start, end
}

func (r *windowFrameResolver) bound(b *query.WindowFrameBound, i int, isStart bool) int {
	if r.frame.Mode != "RANGE" {
		return frameRowBound(b, i, r.n)
	}
	typ := "CURRENT_ROW"
	if b != nil {
		typ = b.Type
	}
	switch typ {
	case "UNBOUNDED_PRECEDING":
		return 0
	case "UNBOUNDED_FOLLOWING":
		return r.n - 1
	case "PRECEDING", "FOLLOWING":
		if r.numeric && i >= r.nnStart && i < r.nnEnd {
			return r.offsetBound(b, i, isStart)
		}
	}
	if isStart {
		return r.peerStart[i]
	}
	return r.peerEnd[i]
}

// offsetBound resolves a RANGE <n> PRECEDING/FOLLOWING bound by binary search
// over the partition's sorted non-NULL keys.
func (r *windowFrameResolver) offsetBound(b *query.WindowFrameBound, i int, isStart bool) int {
	off := float64(b.Offset)
	if b.Fraction != 0 {
		off = b.Fraction
	}
	// PRECEDING moves toward the start of the sort order.
	if (b.Type == "PRECEDING") != r.desc {
		off = -off
	}
	target := r.keys[i] + off
	if b.Unit != "" {
		target = shiftUnixSeconds(r.keys[i], int(off), b.Unit)
	}
	keys := r.keys[r.nnStart:r.nnEnd]
	// before(j) reports whether keys[j] sorts before target.
	before := func(j int) bool {
		if r.desc {
			return keys[j] > target
		}
		return keys[j] < target
	}
	after := func(j int) bool {
		if r.desc {
			return keys[j] < target
		}
		return keys[j] > target
	}
	if isStart {
		return r.nnStart + sort.Search(len(keys), func(j int) bool { return !before(j) })
	}
	return r.nnStart + sort.Search(len(keys), func(j int) bool { return after(j) }) - 1
}

// evalWindowAggFrame computes SUM/AVG/COUNT/MIN/MAX over an explicit window frame
// (ROWS/RANGE BETWEEN ..., see windowFrameResolver). Returns false for
// functions it does not handle.
func (c *Catalog) evalWindowAggFrame(rows [][]interface{}, colIdx int, entries []windowPartEntry, we *query.WindowExpr, selectCols []selectColInfo, table *TableDef, args []interface{}) bool {
	switch we.Function {
	case "COUNT", "SUM", "AVG", "MIN", "MAX":
	default:
		return false
	}

	n := len(entries)
	isStar := false
	if len(we.Args) > 0 {
		if _, ok := we.Args[0].(*query.StarExpr); ok {
			isStar = true
		}
	}

	// Pre-extract the argument value per ordered entry once.
	vals := make([]interface{}, n)
	filtered := make([]bool, n)
	if len(we.Args) > 0 && !isStar {
		for i, entry := range entries {
			vals[i] = c.evalWindowExprOnRow(we.Args[0], entry.row, selectCols, table, args, entry.fullRow)
		}
	}
	for i, entry := range entries {
		filtered[i] = c.windowEntryPassesFilter(we, entry, selectCols, table, args)
	}

	// Each row scans its whole frame, so this loop is O(rows x frame): a
	// running SUM over 20,000 rows ran 3.5x past a 200 ms deadline. Stop when
	// the query is canceled; the engine discards the partial result.
	cc := c.newCancelCheck()
	frame := newWindowFrameResolver(we, entries)
	argFold := foldNone
	if len(we.Args) > 0 && !isStar {
		argFold = c.windowExprFolds(we.Args[0], selectCols, table)
	}
	if we.Frame != nil && we.Frame.Start != nil && we.Frame.Start.Type == "UNBOUNDED_PRECEDING" {
		c.evalWindowAggPrefixFrame(rows, colIdx, entries, we, frame, vals, filtered, isStar, argFold, cc, c.windowAccumulator(we, table))
		return true
	}
	for i, entry := range entries {
		if cc.canceled() {
			return true
		}
		start, end := frame.bounds(i)
		if end >= start {
			c.windowFrameRows.Add(int64(end - start + 1))
		}

		var result interface{}
		switch we.Function {
		case "COUNT":
			cnt := int64(0)
			for j := start; j <= end; j++ {
				if !filtered[j] {
					continue
				}
				if isStar || len(we.Args) == 0 || vals[j] != nil {
					cnt++
				}
			}
			result = cnt
		case "SUM":
			acc := c.windowAccumulator(we, table)
			for j := start; j <= end; j++ {
				if !filtered[j] {
					continue
				}
				acc.add(vals[j])
			}
			result = acc.result()
		case "AVG":
			acc := c.windowAccumulator(we, table)
			var cnt int64
			for j := start; j <= end; j++ {
				if !filtered[j] {
					continue
				}
				if vals[j] != nil {
					if _, ok := toFloat64(arithmeticOperand(vals[j])); ok {
						acc.add(vals[j])
						cnt++
					}
				}
			}
			result = acc.average(cnt)
		case "MIN":
			for j := start; j <= end; j++ {
				if !filtered[j] {
					continue
				}
				if vals[j] != nil && (result == nil || minMaxCompare(argFold, vals[j], result) < 0) {
					result = vals[j]
				}
			}
		case "MAX":
			for j := start; j <= end; j++ {
				if !filtered[j] {
					continue
				}
				if vals[j] != nil && (result == nil || minMaxCompare(argFold, vals[j], result) > 0) {
					result = vals[j]
				}
			}
		}
		rows[entry.originalIdx][colIdx] = result
	}
	return true
}

// evalWindowAggPrefixFrame is evalWindowAggFrame for a frame starting at
// UNBOUNDED PRECEDING (running totals): frames grow with the row, so one
// accumulator is extended to each row's frame end instead of every frame
// being summed again, which was O(rows^2) (a ROWS running SUM over 40,000
// rows took 10.7 s). Values are added in the same order as a full pass,
// so results are identical; a frame end that moves backward (not seen
// with sorted keys, kept for safety) restarts the accumulator.
func (c *Catalog) evalWindowAggPrefixFrame(rows [][]interface{}, colIdx int, entries []windowPartEntry, we *query.WindowExpr,
	frame *windowFrameResolver, vals []interface{}, filtered []bool, isStar bool, argFold foldKind, cc *cancelCheck, proto sumAccumulator) {
	var (
		cnt    int64 // COUNT
		acc    = proto
		avgCnt int64
		ext    interface{} // MIN/MAX
		done   = -1        // entries[:done+1] are accumulated
	)
	reset := func() {
		cnt, acc, avgCnt, ext, done = 0, proto, 0, nil, -1
	}
	for i, entry := range entries {
		if cc.canceled() {
			return
		}
		_, end := frame.bounds(i)
		if end < done {
			reset()
		}
		if end > done {
			c.windowFrameRows.Add(int64(end - done))
		}
		for j := done + 1; j <= end; j++ {
			done = j
			if !filtered[j] {
				continue
			}
			switch we.Function {
			case "COUNT":
				if isStar || len(we.Args) == 0 || vals[j] != nil {
					cnt++
				}
			case "SUM":
				acc.add(vals[j])
			case "AVG":
				if vals[j] != nil {
					if _, ok := toFloat64(arithmeticOperand(vals[j])); ok {
						acc.add(vals[j])
						avgCnt++
					}
				}
			case "MIN":
				if vals[j] != nil && (ext == nil || minMaxCompare(argFold, vals[j], ext) < 0) {
					ext = vals[j]
				}
			case "MAX":
				if vals[j] != nil && (ext == nil || minMaxCompare(argFold, vals[j], ext) > 0) {
					ext = vals[j]
				}
			}
		}
		var result interface{}
		switch we.Function {
		case "COUNT":
			result = cnt
		case "SUM":
			result = acc.result()
		case "AVG":
			result = acc.average(avgCnt)
		default:
			result = ext
		}
		rows[entry.originalIdx][colIdx] = result
	}
}

// shiftUnixSeconds moves a time (Unix seconds) by n units, months and
// years by calendar as DATE_ADD does.
func shiftUnixSeconds(sec float64, n int, unit string) float64 {
	t := time.Unix(0, int64(sec*1e9)).UTC()
	switch unit {
	case "MICROSECOND":
		t = t.Add(time.Duration(n) * time.Microsecond)
	case "SECOND":
		t = t.Add(time.Duration(n) * time.Second)
	case "MINUTE":
		t = t.Add(time.Duration(n) * time.Minute)
	case "HOUR":
		t = t.Add(time.Duration(n) * time.Hour)
	case "DAY":
		t = t.AddDate(0, 0, n)
	case "WEEK":
		t = t.AddDate(0, 0, 7*n)
	case "MONTH":
		t = addMonthsClamped(t, n)
	case "QUARTER":
		t = addMonthsClamped(t, 3*n)
	case "YEAR":
		t = addMonthsClamped(t, 12*n)
	}
	return float64(t.UnixNano()) / 1e9
}

// Window functions compare under collations as MySQL does: over a
// case-insensitive column PARTITION BY puts 'x' and 'X' in one partition,
// ORDER BY sorts folded (so 'a' and 'A' are RANK peers) and MIN/MAX
// compare folded, returning the value found. They used to compare
// byte-wise.

// windowExprFolds reports whether a window's PARTITION BY, ORDER BY or
// MIN/MAX argument compares case-insensitively. With the table's columns
// it asks operandCollation; join and grouped paths (no table) go by the
// matching result column's folds flag.
func (c *Catalog) windowExprFolds(expr query.Expression, selectCols []selectColInfo, table *TableDef) foldKind {
	if expr == nil || !c.foldingCollations.Load() {
		return foldNone
	}
	if table != nil {
		return c.exprFolds(expr, table.Columns)
	}
	var name, tbl string
	switch e := expr.(type) {
	case *query.Identifier:
		name = e.Name
	case *query.QualifiedIdentifier:
		name, tbl = e.Column, e.Table
	default:
		return foldNone
	}
	for _, ci := range selectCols {
		if strings.EqualFold(ci.name, name) && (tbl == "" || ci.tableName == "" || strings.EqualFold(ci.tableName, tbl)) {
			return ci.folds
		}
	}
	return foldNone
}

// windowExprsFold is windowExprFolds of each expression, nil when none
// folds.
func (c *Catalog) windowExprsFold(exprs []query.Expression, selectCols []selectColInfo, table *TableDef) []foldKind {
	var out []foldKind
	for i, e := range exprs {
		if k := c.windowExprFolds(e, selectCols, table); k.on() {
			if out == nil {
				out = make([]foldKind, len(exprs))
			}
			out[i] = k
		}
	}
	return out
}

// windowOrderFolds is windowExprsFold of a window's ORDER BY items.
func (c *Catalog) windowOrderFolds(we *query.WindowExpr, selectCols []selectColInfo, table *TableDef) []foldKind {
	exprs := make([]query.Expression, len(we.OrderBy))
	for i, ob := range we.OrderBy {
		exprs[i] = ob.Expr
	}
	return c.windowExprsFold(exprs, selectCols, table)
}

// foldAt is v folded when folds[i] is set (folds may be nil).
func foldAt(folds []foldKind, i int, v interface{}) interface{} {
	if i < len(folds) && v != nil {
		return folds[i].fold(v)
	}
	return v
}

// evalWindowStatAgg computes STDDEV/VARIANCE and BIT_AND/OR/XOR over each
// row's window frame: the explicit frame, else the partition up to the
// row's last peer (with ORDER BY) or the whole partition. They read NULL
// as window functions before.
func (c *Catalog) evalWindowStatAgg(rows [][]interface{}, colIdx int, entries []windowPartEntry, we *query.WindowExpr, selectCols []selectColInfo, table *TableDef, args []interface{}) {
	n := len(entries)
	vals := make([]interface{}, n)
	for i, entry := range entries {
		if len(we.Args) > 0 && c.windowEntryPassesFilter(we, entry, selectCols, table, args) {
			vals[i] = c.evalWindowExprOnRow(we.Args[0], entry.row, selectCols, table, args, entry.fullRow)
		}
	}
	var frame *windowFrameResolver
	if we.Frame != nil {
		frame = newWindowFrameResolver(we, entries)
	}
	approx := c.windowArgApprox(we, table) // a DOUBLE BIT_* argument rounds half to even
	bitBinary, bitBytes := false, 0
	if table != nil && len(we.Args) > 0 && isBitAggregate(strings.ToUpper(we.Function)) {
		bitBytes, bitBinary = c.binaryBitAggregateLen(we.Args[0], table.Columns)
	}
	cc := c.newCancelCheck()
	peerEnd := -1
	for i, entry := range entries {
		if cc.canceled() {
			return
		}
		start, end := 0, n-1
		switch {
		case frame != nil:
			start, end = frame.bounds(i)
		case len(we.OrderBy) > 0:
			if i > peerEnd {
				peerEnd = i
				for peerEnd+1 < n && c.windowSamePeer(we, entries[i], entries[peerEnd+1], selectCols, table, args) {
					peerEnd++
				}
			}
			end = peerEnd
		}
		var frameVals []interface{}
		if end >= start {
			frameVals = vals[start : end+1]
			c.windowFrameRows.Add(int64(end - start + 1))
		}
		v := bitAggregateValue(frameVals, we.Function, approx, bitBinary, bitBytes)
		if err := aggregateFailureErr(v); err != nil {
			noteWarning(err) // 3513/3514: the frame's value is NULL
			v = nil
		}
		rows[entry.originalIdx][colIdx] = v
	}
}

// windowOrderJSONKinds is query.JSONOperandKind of each of a window's
// ORDER BY items, JSON columns included (nil when none is JSON): they
// sort in MySQL's JSON order (ROW_NUMBER() OVER (ORDER BY j)).
func windowOrderJSONKinds(we *query.WindowExpr, selectCols []selectColInfo, table *TableDef) []int {
	var out []int
	for i, ob := range we.OrderBy {
		kind := query.JSONOperandKind(ob.Expr)
		if kind == 0 {
			var name, tbl string
			switch e := ob.Expr.(type) {
			case *query.Identifier:
				name = e.Name
			case *query.QualifiedIdentifier:
				name, tbl = e.Column, e.Table
			}
			if name != "" && table != nil {
				for k := range table.Columns {
					if strings.EqualFold(table.Columns[k].Name, name) {
						kind = columnJSONKind(&table.Columns[k])
						break
					}
				}
			} else if name != "" {
				for _, ci := range selectCols {
					if strings.EqualFold(ci.name, name) && (tbl == "" || ci.tableName == "" || strings.EqualFold(ci.tableName, tbl)) {
						kind = ci.jsonKind
						break
					}
				}
			}
		}
		if kind != 0 {
			if out == nil {
				out = make([]int, len(we.OrderBy))
			}
			out[i] = kind
		}
	}
	return out
}

// jsonPeerKey is a value that compareValues finds equal to another's
// exactly when the two JSON values are ORDER BY peers: arrays and objects
// of one length, equal scalars. Values that are no JSON are kept.
func jsonPeerKey(v interface{}, kind int) interface{} {
	if v == nil {
		return nil
	}
	if key, ok := query.JSONSortPeerKey(v, kind); ok {
		return key
	}
	return v
}
