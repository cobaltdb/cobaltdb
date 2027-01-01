package catalog

import (
	"context"
	"encoding/json"
	"fmt"
	"math/big"
	"slices"

	"github.com/cobaltdb/cobaltdb/pkg/parallel"
	"github.com/cobaltdb/cobaltdb/pkg/query"
	"github.com/cobaltdb/cobaltdb/pkg/security"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
)

func (c *Catalog) applyDistinct(rows [][]interface{}) [][]interface{} {
	return c.applyDistinctFolding(rows, nil)
}

// applyDistinctFolding removes duplicate rows, comparing the columns
// marked in folds case-insensitively.
// distinctOnPrefix keeps the first row of each distinct value of its first
// n columns (folded where folds says so), keeping the order.
func distinctOnPrefix(rows [][]interface{}, n int, folds []foldKind) [][]interface{} {
	seen := make(map[string]bool, len(rows))
	out := rows[:0:0]
	key := make([]interface{}, 0, n)
	for _, row := range rows {
		key = key[:0]
		for i := 0; i < n && i < len(row); i++ {
			v := row[i]
			if i < len(folds) {
				v = folds[i].fold(v)
			}
			key = append(key, v)
		}
		k := rowKeyForDedup(key)
		if !seen[k] {
			seen[k] = true
			out = append(out, row)
		}
	}
	return out
}

func (c *Catalog) applyDistinctFolding(rows [][]interface{}, folds []foldKind) [][]interface{} {
	if len(rows) == 0 {
		return rows
	}

	seen := make(map[string]bool)
	var result [][]interface{}
	var keyRow []interface{}

	for _, row := range rows {
		keyed := row
		if len(folds) > 0 {
			keyRow = append(keyRow[:0], row...)
			for i, f := range folds {
				if i < len(keyRow) {
					keyRow[i] = f.fold(keyRow[i])
				}
			}
			keyed = keyRow
		}
		key := rowKeyForDedup(keyed)
		if !seen[key] {
			seen[key] = true
			result = append(result, row)
		}
	}

	return result
}

// groupBySpec tracks how a GROUP BY column is resolved.
type groupBySpec struct {
	index int              // >=0 for simple column, -1 for expression
	expr  query.Expression // non-nil for expression GROUP BY
	desc  bool             // read from a descending index part (groupReadIndex)
}

// groupBySpecsFor resolves the GROUP BY expressions groupBy of stmt
// over table: columns by index, select aliases and positions by what they
// name, other expressions as themselves.
func groupBySpecsFor(table *TableDef, stmt *query.SelectStmt, groupBy []query.Expression, selectCols []selectColInfo) []groupBySpec {
	groupBySpecs := make([]groupBySpec, len(groupBy))
	for i, gb := range groupBy {
		if ident, ok := gb.(*query.Identifier); ok {
			idx := table.GetColumnIndex(ident.Name)
			if idx >= 0 {
				groupBySpecs[i] = groupBySpec{index: idx}
			} else {
				// Check if it's a SELECT alias
				resolved := false
				for j, col := range stmt.Columns {
					if ae, ok := col.(*query.AliasExpr); ok && strings.EqualFold(ae.Alias, ident.Name) {
						// Found alias - use the underlying expression
						if innerIdent, ok := ae.Expr.(*query.Identifier); ok {
							if ci := table.GetColumnIndex(innerIdent.Name); ci >= 0 {
								groupBySpecs[i] = groupBySpec{index: ci}
								resolved = true
								break
							}
						}
						// Expression alias (CASE, function, etc.)
						groupBySpecs[i] = groupBySpec{index: -1, expr: ae.Expr}
						resolved = true
						break
					}
					// Also check selectCols name for non-alias columns
					if j < len(selectCols) && strings.EqualFold(selectCols[j].name, ident.Name) && selectCols[j].index >= 0 {
						groupBySpecs[i] = groupBySpec{index: selectCols[j].index}
						resolved = true
						break
					}
				}
				if !resolved {
					groupBySpecs[i] = groupBySpec{index: -1, expr: gb}
				}
			}
		} else if nl, ok := gb.(*query.NumberLiteral); ok {
			// Positional GROUP BY (MySQL): resolve the ordinal against the
			// expanded output columns. resolvePositionalRefs leaves the
			// literal in place when the select item at that position is a
			// bare "*" (a pure AST pass cannot know what "*" expands to),
			// so for SELECT * the ordinal names the table's Nth column —
			// raw rows are stored in table column order.
			if pos := int(nl.Value); pos >= 1 && pos <= len(stmt.Columns) {
				if _, isStar := stmt.Columns[pos-1].(*query.StarExpr); isStar && pos-1 < len(table.Columns) {
					groupBySpecs[i] = groupBySpec{index: pos - 1}
					continue
				}
			}
			groupBySpecs[i] = groupBySpec{index: -1, expr: gb}
		} else {
			groupBySpecs[i] = groupBySpec{index: -1, expr: gb}
		}
	}
	return groupBySpecs
}

// roundedGroupArguments marks selectCols to add their SUM/AVG arguments
// rounded to their DECIMAL scale (selectColInfo.roundArg, read by sum
// accumulators; items with embedded aggregates pass it on,
// withEmbeddedAggregates), as MySQL's temporary table for GROUP BY
// stores them; it returns selectCols.
func roundedGroupArguments(selectCols []selectColInfo) []selectColInfo {
	for i := range selectCols {
		selectCols[i].roundArg = true
	}
	return selectCols
}

// computeAggregatesOrdered computes a grouped statement's result rows;
// with emit set (a nested statement's bound sink, for a statement whose
// result rows need no further processing) streamed groups pass their
// result rows to it a batch at a time and return none
// (catalog_group_emit.go); coverOrder
// (ungroupedCoveringOrder, whole statements only) puts an ungrouped
// aggregate's rows in a covering index's order.
func (c *Catalog) computeAggregatesOrdered(table *TableDef, stmt *query.SelectStmt, args []interface{}, selectCols []selectColInfo, returnColumns []string, emit RowSink, coverOrder []*query.OrderByExpr) ([]string, [][]interface{}, error) {
	// Check if table exists
	// Parse GROUP BY column indices (for simple column refs) and expressions
	groupBySpecs := groupBySpecsFor(table, stmt, stmt.GroupBy, selectCols)
	if !stmt.Rollup && len(stmt.OrderBy) == 0 {
		// Groups read through a descending index come in its order.
		if idx := c.groupReadIndex(table, stmt, groupBySpecs); idx != nil {
			for i := range groupBySpecs {
				groupBySpecs[i].desc = idx.partDesc(i)
			}
		}
	}
	// A WITH ROLLUP level meets its rows in the order of MySQL's sort by
	// the whole GROUP BY list (catalog_rollup.go).
	sortSpecs, rollupSort, rollupIndex := groupBySpecs, false, false
	if full, ok := rollupSortGroups(stmt); ok {
		sortSpecs, rollupSort = groupBySpecsFor(table, stmt, full, selectCols), true
		rollupIndex = c.groupIndexRead(table, stmt, sortSpecs, true) != nil
	}
	// An ungrouped aggregate MySQL reads through a covering index meets
	// its rows in that index's order (catalog_covering_order.go).
	coverSorted := false
	if len(coverOrder) == 0 && !rollupSort && c.wherePrefilterSafe(stmt.Where) {
		// A grouping MySQL reads through an index meets each group's rows
		// in the index's order (catalog_covering_order.go).
		order := c.groupIndexRowOrder(table, stmt, groupBySpecs)
		if order == nil {
			order = c.groupedCoveringOrder(table, stmt, groupBySpecs)
		}
		if order != nil {
			sortSpecs, rollupIndex, coverSorted = orderedSpecs(table, stmt, order, selectCols), true, true
		}
	}
	if len(coverOrder) > 0 && c.wherePrefilterSafe(stmt.Where) {
		sortSpecs, rollupIndex, coverSorted = orderedSpecs(table, stmt, coverOrder, selectCols), true, true
	}
	// MySQL groups rows it does not read through an index in a
	// temporary table, which holds each SUM/AVG argument in a field of
	// its type: a quotient (h / 70000) is added rounded to its scale.
	// Sort-based aggregates (a DISTINCT one, GROUP_CONCAT) and WITH
	// ROLLUP make it sort the rows instead, read unrounded.
	if len(stmt.GroupBy) > 0 && !rollupSort && !sortBasedAggregates(stmt) && c.groupIndexRead(table, stmt, groupBySpecs, false) == nil {
		selectCols = roundedGroupArguments(append([]selectColInfo(nil), selectCols...))
	}

	var groups map[string][][]interface{}
	var groupOrder []string
	var states map[string]*groupState // streamed groups (catalog_group_stream.go)
	var folder *groupFolder           // the folder that made them
	_, hasPhysicalTree := c.tableTrees[stmt.From.Name]
	// Foreign tables have no entry in tableTrees — they materialize on demand via
	// getEffectiveTableData/getTableTreesForScan. Without this, an aggregate over
	// a foreign table (e.g. SELECT COUNT(*) FROM csv_table) skipped scanning and
	// returned an empty result.
	if hasPhysicalTree || table.Type == "foreign" {
		// Materialize all raw values first, merging committed data with pending
		// buffered writes for read-your-writes visibility. LIMIT 0 (a MySQL
		// COM_STMT_PREPARE probe, run with NULL parameters so no index
		// applies) groups no rows: reading the table copied all of it for
		// every connection that prepared an aggregate.
		var allValues [][]byte
		var effectiveData map[string][]byte
		var indexed bool
		var err error
		coveringUsed := false
		if c.limitIsZero(stmt, args) {
			indexed = true
		} else if stmt.Where != nil && stmt.AsOf == nil && len(stmt.Joins) == 0 && !coverSorted && !c.selectNeedsFullRowsForRLS(table.Name) {
			if covCols, ok := collectGroupByCoveringCols(table, stmt, groupBySpecs, selectCols); ok {
				covRows, covOK, covErr := c.tryCoveringGroupByRows(table, stmt, covCols, args)
				if covErr != nil {
					return returnColumns, nil, covErr
				}
				if covOK {
					noWhere := *stmt
					noWhere.Where = nil
					groups, groupOrder, err = c.buildGroupByGroupsFromRows(table, &noWhere, args, groupBySpecs, covRows)
					if err != nil {
						return returnColumns, nil, err
					}
					coveringUsed = true
					indexed = true
				}
			}
		}
		if !coveringUsed && !indexed {
			effectiveData, indexed, err = c.effectiveTableDataForWhere(table, stmt, args)
		}
		groupStmt := stmt
		streamed := coveringUsed
		// MySQL sorts the rows of a sort-based grouping first; the rows
		// passing the WHERE are put in that sort's order
		// (catalog_filesort_ties.go).
		var sortPlan *filesortPlan
		if err == nil && !coveringUsed && c.wherePrefilterSafe(stmt.Where) {
			sortPlan = c.groupFilesortPlan(table, stmt, sortSpecs, rollupSort && !rollupIndex)
		}
		// A rollup level MySQL reads through an index on the whole
		// GROUP BY list meets its rows in key order (the grand total of
		// GROUP BY g WITH ROLLUP over KEY (g) adds them by g).
		rollupIndexOrder := err == nil && !coveringUsed && rollupIndex && sortPlan == nil && c.wherePrefilterSafe(stmt.Where)
		if err == nil && !indexed && sortPlan == nil && !rollupIndexOrder && c.groupByStreamable(table, stmt, selectCols, groupBySpecs) {
			c.selectScans.Add(1)
			groupOrder, states, folder, err = c.streamGroups(table, stmt, args, groupBySpecs, selectCols)
			if err != nil {
				return returnColumns, nil, err
			}
			defer folder.spill.close()
			// Streamed groups have first rows as one-row groups only
			// where something reads them (sorting groups by key; spilled
			// groups are put in order with their result rows).
			if !folder.spilled() && c.groupsSortedByKey(table, stmt, groupBySpecs, len(groupOrder)) {
				groups = firstRowGroups(folder, states, groupOrder)
			}
			streamed = true
		} else if err == nil && !indexed {
			c.selectScans.Add(1)
			if stmt.Where != nil && table.Type != "foreign" && c.wherePrefilterSafe(stmt.Where) {
				// Filter while reading (catalog_where_prefilter.go).
				effectiveData, err = c.effectiveTableDataWhere(table, stmt.Where, args)
				noWhere := *stmt
				noWhere.Where = nil
				groupStmt = &noWhere
			} else {
				effectiveData, err = c.getEffectiveTableData(table)
			}
		}
		if err != nil {
			return returnColumns, nil, err
		}
		if !streamed {
			effectiveKeys := make([]string, 0, len(effectiveData))
			for k := range effectiveData {
				effectiveKeys = append(effectiveKeys, k)
			}
			sort.Strings(effectiveKeys)
			if indexed && !coveringUsed && sortPlan == nil && !rollupIndexOrder {
				// Index candidates in the index's order, as MySQL's range
				// read meets them (a DOUBLE sum's last digits).
				effectiveKeys = c.orderIndexCandidatesBy(table, stmt, args, effectiveKeys, func(k string) []byte { return effectiveData[k] })
			}
			for _, k := range effectiveKeys {
				allValues = append(allValues, effectiveData[k])
			}
			if sortPlan != nil || rollupIndexOrder {
				var sorted bool
				if allValues, sorted = c.filesortGroupInput(table, stmt, groupStmt.Where, args, sortSpecs, sortPlan, allValues); sorted && groupStmt.Where != nil {
					// Filtered: the WHERE's warnings are raised once.
					noWhere := *groupStmt
					noWhere.Where = nil
					groupStmt = &noWhere
				}
			}
			groups, groupOrder, err = c.buildGroupByGroups(table, groupStmt, args, groupBySpecs, allValues)
			if err != nil {
				return returnColumns, nil, err
			}
		}
	} else if cteRes, ok := c.lookupCTEResult(stmt.From.Name); ok {
		var groupErr error
		if groups, groupOrder, groupErr = c.buildGroupByGroupsFromRows(table, stmt, args, groupBySpecs, cteRes.rows); groupErr != nil {
			return returnColumns, nil, groupErr
		}
	}
	if groups == nil && states == nil {
		// Return empty result for GROUP BY on non-existent table
		return returnColumns, [][]interface{}{}, nil
	}

	// Compute empty-group result (e.g., COUNT(*) = 0 on empty table)
	resultRows, err := c.computeEmptyGroupResult(len(groups) == 0 && len(states) == 0 && (folder == nil || !folder.spilled()), stmt, selectCols, table, args)
	if err != nil {
		return nil, nil, err
	}

	groupOrder = c.sortedGroupOrder(table, stmt, args, groupBySpecs, groups, groupOrder)
	if c.groupsReadBackward(table, stmt, groupBySpecs) {
		for _, key := range groupOrder {
			rows := groups[key]
			for i, j := 0, len(rows)-1; i < j; i, j = i+1, j-1 {
				rows[i], rows[j] = rows[j], rows[i]
			}
		}
	}

	if em := c.groupRowEmitterFor(emit, states, folder, table, stmt, groupBySpecs, returnColumns); em != nil {
		return c.emitGroupRows(em, resultRows, folder, states, groupOrder, stmt, selectCols, table, args, groupBySpecs)
	}

	// Compute aggregate result for each group
	var groupResultRows [][]interface{}
	var aggErr error
	if states != nil && folder.spilled() {
		groupResultRows, aggErr = c.spilledGroupResultRows(folder, states, stmt, selectCols, table, args, groupBySpecs, nil)
	} else if states != nil {
		groupResultRows, aggErr = c.groupStateResultRows(folder, states, groupOrder, stmt, selectCols, table, args, nil)
	} else {
		groupResultRows, aggErr = c.computeGroupResultRows(groups, groupOrder, stmt, selectCols, table, args)
	}
	if aggErr != nil {
		return nil, nil, aggErr
	}
	resultRows = append(resultRows, groupResultRows...)

	// Apply ORDER BY (an ENUM column by position), DISTINCT, OFFSET, LIMIT
	markEnumSelectCols(selectCols, table)
	c.markGroupOrderByFolds(stmt, selectCols, table.Columns)
	if stmt.Distinct {
		c.markResultColumnFolds(stmt, selectCols, table.Columns)
	}
	var sortPlan *filesortPlan
	if folder == nil || !folder.spilled() {
		sortPlan = c.groupOrderPlan(table, stmt, groupBySpecs, selectCols, len(resultRows), args)
	}
	resultRows = c.applyGroupByPostProcessingPlan(resultRows, stmt, selectCols, args, len(returnColumns), sortPlan)

	return returnColumns, resultRows, nil
}

// fillEmptyAggregateConstants sets the non-aggregate items of the one row
// an aggregate query without GROUP BY returns for no input rows: MySQL
// evaluates them with every column NULL, so `SELECT 'q', 8, COUNT(*) ...`
// gives 'q', 8, 0 and a column reference gives NULL. They were all NULL,
// and INSERT ... SELECT wrote NULL constants. Items are matched to
// stmt.Columns by position (not with a * in the list); an item that fails
// to evaluate stays NULL.
func fillEmptyAggregateConstants(c *Catalog, stmt *query.SelectStmt, selectCols []selectColInfo, row []interface{}, cols []ColumnDef, args []interface{}) {
	for _, e := range stmt.Columns {
		if _, star := e.(*query.StarExpr); star {
			return
		}
	}
	nullRow := make([]interface{}, len(cols))
	for i, ci := range selectCols {
		if i >= len(stmt.Columns) || i >= len(row) {
			return
		}
		if ci.isAggregate || ci.hasEmbeddedAgg || ci.isWindow || row[i] != nil {
			continue
		}
		expr := selectItemExpr(stmt, ci, i)
		if expr == nil {
			continue
		}
		if a, ok := expr.(*query.AliasExpr); ok {
			expr = a.Expr
		}
		if v, err := evaluateExpression(c, nullRow, cols, expr, args); err == nil {
			row[i] = v
		}
	}
}

// computeEmptyGroupResult returns a single result row for aggregate queries on empty tables.
func (c *Catalog) computeEmptyGroupResult(noGroups bool, stmt *query.SelectStmt, selectCols []selectColInfo, table *TableDef, args []interface{}) ([][]interface{}, error) {
	if !noGroups || len(stmt.GroupBy) > 0 || len(selectCols) == 0 {
		return nil, nil
	}
	resultRow := make([]interface{}, len(selectCols))
	hasAggregate := false
	for i, ci := range selectCols {
		if ci.isAggregate {
			hasAggregate = true
			switch ci.aggregateType {
			case "COUNT":
				resultRow[i] = int64(0)
			case "BIT_AND", "BIT_OR", "BIT_XOR":
				resultRow[i] = bitAggregateValue(nil, ci.aggregateType, false, ci.bitBinary, ci.bitBytes)
			case "SUM", "AVG", "MIN", "MAX":
				resultRow[i] = nil
			}
		} else if ci.hasEmbeddedAgg {
			hasAggregate = true
			val, err := c.evaluateExprWithGroupAggregates(ci.originalExpr, nil, table, args)
			if err != nil {
				return nil, err
			}
			resultRow[i] = val
		}
	}
	if !hasAggregate {
		return nil, nil
	}
	fillEmptyAggregateConstants(c, stmt, selectCols, resultRow, table.Columns, args)
	if stmt.Having != nil {
		havingMatched, err := evaluateHaving(c, resultRow, selectCols, table.Columns, make([]interface{}, len(table.Columns)), stmt.Having, args)
		if err != nil {
			return nil, err
		}
		if !havingMatched {
			return nil, nil
		}
	}
	return [][]interface{}{resultRow}, nil
}

// groupAggregateValue is the value of the aggregate select column ci over
// a group's rows (table rows), as the full pass computes it; streamed
// groups use it for the aggregates that hold their rows (GROUP_CONCAT
// with ORDER BY or DISTINCT, groupFolder.held).
func (c *Catalog) groupAggregateValue(ci selectColInfo, groupRows [][]interface{}, table *TableDef, args []interface{}) (interface{}, error) {
	var values []interface{}
	var firstAggErr error
	aggregateRows, err := c.aggregateRowsForInfo(ci, groupRows, table.Columns, args)
	if err != nil {
		return nil, err
	}
	for _, row := range aggregateRows {
		v, ok := c.collectAggregateInput(ci, row, table.Columns, args, func() (interface{}, bool) {
			// COUNT(*) counts rows regardless of how the parser shaped
			// the select-col info (aggregateCol="*" may coexist with a
			// StarExpr aggregateExpr), matching computeAggregatesForExpr's
			// isCountStar handling for ORDER BY aggregates.
			if ci.aggregateType == "COUNT" && ci.aggregateCol == "*" {
				return int64(1), true
			} else if ci.aggregateExpr != nil {
				v, err := evaluateExpression(c, row, table.Columns, ci.aggregateExpr, args)
				// Surface the first evaluation error instead of silently
				// degrading the aggregate to NULL/empty (the same contract
				// as the grouped WHERE evaluation fixes).
				if err != nil && firstAggErr == nil {
					firstAggErr = err // MySQL reports the error as is
				}
				return v, err == nil
			}
			colIdx := table.GetColumnIndex(ci.aggregateCol)
			if colIdx >= 0 && colIdx < len(row) {
				return row[colIdx], true
			}
			return nil, false
		})
		if ok {
			values = append(values, v)
		}
	}
	if firstAggErr != nil {
		return nil, firstAggErr
	}
	v := computeAggregateValue(c.withMinMaxFold(c.selectColInfoWithGroupConcatSeparator(ci, aggregateRows, table.Columns, args), table.Columns), values, aggregateRows)
	if err := aggregateFailureErr(v); err != nil {
		return nil, err
	}
	return v, nil
}

// computeGroupResultRows computes aggregate result rows for each group.
func (c *Catalog) computeGroupResultRows(groups map[string][][]interface{}, groupOrder []string, stmt *query.SelectStmt, selectCols []selectColInfo, table *TableDef, args []interface{}) ([][]interface{}, error) {
	var resultRows [][]interface{}
	for _, gk := range groupOrder {
		groupRows := groups[gk]
		resultRow := make([]interface{}, len(selectCols))
		for i, ci := range selectCols {
			if ci.isAggregate {
				v, err := c.groupAggregateValue(ci, groupRows, table, args)
				if err != nil {
					return nil, err
				}
				resultRow[i] = v
				if ci.aggregateType == "GROUP_CONCAT" && resultRow[i] != nil {
					if joined, ok := resultRow[i].(string); ok && len(joined) > maxStringResultLen {
						resultRow[i] = joined[:maxStringResultLen]
					}
				}
			} else {
				if ci.hasEmbeddedAgg && len(groupRows) > 0 {
					val, err := c.evaluateExprWithGroupAggregates(ci.originalExpr, groupRows, table, args)
					if err != nil {
						return nil, err
					}
					resultRow[i] = val
				} else if ci.index >= 0 && len(groupRows) > 0 && ci.index < len(groupRows[0]) {
					resultRow[i] = groupRows[0][ci.index]
				} else if ci.index == -1 && len(groupRows) > 0 {
					if expr := selectItemExpr(stmt, ci, i); expr != nil {
						if ae, ok := expr.(*query.AliasExpr); ok {
							expr = ae.Expr
						}
						val, err := evaluateExpression(c, groupRows[0], table.Columns, expr, args)
						if err != nil {
							// Dropping the error degraded a failed
							// evaluation to a silent NULL. CLAUDE.md
							// documents that division by zero RAISES; the
							// same expression errored in the ungrouped and
							// WHERE paths, so this contradicted the
							// engine's own contract.
							return nil, err
						}
						resultRow[i] = val
					}
				}
			}
		}
		if stmt.Having != nil {
			var groupRow []interface{}
			if len(groupRows) > 0 {
				groupRow = groupRows[0]
			}
			havingMatched, err := evaluateHaving(c, resultRow, selectCols, table.Columns, groupRow, stmt.Having, args)
			if err != nil {
				return nil, err
			}
			if !havingMatched {
				continue
			}
		}
		resultRows = append(resultRows, resultRow)
	}
	return resultRows, nil
}

// applyGroupByPostProcessing applies ORDER BY, DISTINCT, OFFSET, LIMIT to grouped results.
// visible is the number of leading columns the query returns: DISTINCT
// compares those only, not the hidden HAVING/ORDER BY columns after them
// (which made groups with equal results distinct).
// collectGroupByCoveringCols gathers every table column index required to
// execute a GROUP BY query from a covering index without reading primary rows.
func collectGroupByCoveringCols(table *TableDef, stmt *query.SelectStmt, specs []groupBySpec, selectCols []selectColInfo) (map[int]struct{}, bool) {
	if table == nil || stmt == nil {
		return nil, false
	}
	alias := ""
	if stmt.From != nil {
		alias = stmt.From.Alias
	}
	aliases := make(map[string]struct{}, len(stmt.Columns))
	for _, col := range stmt.Columns {
		if ae, ok := col.(*query.AliasExpr); ok && ae.Alias != "" {
			aliases[strings.ToLower(ae.Alias)] = struct{}{}
		}
	}
	out := make(map[int]struct{}, len(specs)+len(selectCols))
	for _, sp := range specs {
		if sp.index >= 0 && sp.index < len(table.Columns) {
			out[sp.index] = struct{}{}
		}
		if sp.expr != nil && !collectExprTableColIndices(table, alias, sp.expr, out) {
			return nil, false
		}
	}
	for _, ci := range selectCols {
		if ci.isWindow || len(ci.embeddedWindows) > 0 {
			return nil, false
		}
		if ci.index >= 0 && ci.index < len(table.Columns) {
			out[ci.index] = struct{}{}
		}
		if ci.originalExpr != nil {
			if _, isStar := ci.originalExpr.(*query.StarExpr); isStar {
				return nil, false
			}
			if !collectExprTableColIndices(table, alias, ci.originalExpr, out) {
				return nil, false
			}
		}
		if ci.isAggregate {
			for _, a := range ci.aggregateArgs {
				if _, isStar := a.(*query.StarExpr); isStar {
					continue
				}
				if !collectExprTableColIndices(table, alias, a, out) {
					return nil, false
				}
			}
			if ci.aggregateExpr != nil && !collectExprTableColIndices(table, alias, ci.aggregateExpr, out) {
				return nil, false
			}
			if ci.aggregateFilter != nil && !collectExprTableColIndices(table, alias, ci.aggregateFilter, out) {
				return nil, false
			}
			if ci.aggregateSepExpr != nil && !collectExprTableColIndices(table, alias, ci.aggregateSepExpr, out) {
				return nil, false
			}
			for _, ob := range ci.aggregateOrderBy {
				if ob != nil && !collectExprTableColIndices(table, alias, ob.Expr, out) {
					return nil, false
				}
			}
		}
	}
	walkOptional := func(e query.Expression) bool {
		if e == nil {
			return true
		}
		ok := true
		walkColumnRefs(e, func(ref query.Expression) {
			if !ok {
				return
			}
			name := columnRefName(ref, table.Name, alias)
			if name == "" {
				ok = false
				return
			}
			if idx := table.GetColumnIndex(name); idx >= 0 && idx < len(table.Columns) {
				out[idx] = struct{}{}
				return
			}
			if _, isAlias := aliases[strings.ToLower(name)]; !isAlias {
				ok = false
			}
		})
		return ok
	}
	if !walkOptional(stmt.Having) {
		return nil, false
	}
	for _, ob := range stmt.OrderBy {
		if ob != nil && !walkOptional(ob.Expr) {
			return nil, false
		}
	}
	return out, true
}

func (c *Catalog) applyGroupByPostProcessing(resultRows [][]interface{}, stmt *query.SelectStmt, selectCols []selectColInfo, args []interface{}, visible int) [][]interface{} {
	return c.applyGroupByPostProcessingPlan(resultRows, stmt, selectCols, args, visible, nil)
}

// applyGroupByPostProcessingPlan is applyGroupByPostProcessing with the
// ORDER BY's ties left as plan's filesort leaves them (groupOrderPlan).
func (c *Catalog) applyGroupByPostProcessingPlan(resultRows [][]interface{}, stmt *query.SelectStmt, selectCols []selectColInfo, args []interface{}, visible int, plan *filesortPlan) [][]interface{} {
	if len(stmt.OrderBy) > 0 {
		orderBy := stmt.OrderBy
		if plan != nil {
			orderBy = groupPrefixOrderBy(stmt)
		}
		resultRows = c.applyGroupByOrderByPlan(resultRows, selectCols, orderBy, plan)
	}
	if stmt.Distinct {
		if visible <= 0 || visible > len(selectCols) {
			visible = len(selectCols)
		}
		resultRows = distinctOnPrefix(resultRows, visible, selectColFolds(selectCols, visible))
	}
	if stmt.Offset != nil {
		offsetVal, err := evaluateExpression(c, nil, nil, stmt.Offset, args)
		if err == nil {
			if offset, ok := toInt(offsetVal); ok && offset > 0 {
				if offset >= len(resultRows) {
					resultRows = nil
				} else {
					resultRows = resultRows[offset:]
				}
			}
		}
	}
	if stmt.Limit != nil {
		limitVal, err := evaluateExpression(c, nil, nil, stmt.Limit, args)
		if err == nil {
			if limit, ok := toInt(limitVal); ok && limit >= 0 && int(limit) <= len(resultRows) {
				resultRows = resultRows[:limit]
			}
		}
	}
	return resultRows
}

// buildGroupByGroups scans raw values and groups rows by GROUP BY columns.
func (c *Catalog) buildGroupByGroups(table *TableDef, stmt *query.SelectStmt, args []interface{}, specs []groupBySpec, allValues [][]byte) (map[string][][]interface{}, []string, error) {
	groups := make(map[string][][]interface{})
	var groupOrder []string

	canParallel := c.parallelWorkers > 0 &&
		len(allValues) >= c.parallelThreshold &&
		!hasSubqueries(stmt)
	rlsCtx := c.currentRLSCtx()
	if rlsCtx == nil {
		rlsCtx = context.Background()
	}
	applyRLS := !rlsBypassed(rlsCtx) && c.enableRLS && c.rlsManager != nil && c.rlsManager.IsEnabled(table.Name)

	if canParallel {
		// Rows are decoded once, in the workers: a sequential pass that
		// decoded every row first only to validate it doubled the decoding
		// (a third of a GROUP BY's time). A decode error is captured like
		// the WHERE errors below.
		// WHERE evaluation errors and GROUP BY expression errors must fail
		// the statement (the established contract from the scan and fast
		// paths), but ParallelGroupBy's chunk closure cannot return an
		// error — capture the first one and propagate it after the parallel
		// grouping completes.
		var firstRowErr error
		var rowErrMu sync.Mutex
		lend := c.lendSubqueryCache()
		groups, groupOrder = parallel.ParallelGroupByOrdered(allValues, c.parallelWorkers, c.parallelThreshold,
			func(chunk [][]byte) (map[string][][]interface{}, []string) {
				defer lend()()
				localGroups := make(map[string][][]interface{})
				var localOrder []string
				for _, valueData := range chunk {
					fullRow, live, decodeErr := decodeLiveRow(valueData, len(table.Columns))
					if decodeErr != nil {
						rowErrMu.Lock()
						if firstRowErr == nil {
							firstRowErr = fmt.Errorf("group by: failed to decode row in table %s: %w", table.Name, decodeErr)
						}
						rowErrMu.Unlock()
						continue
					}
					if !live {
						continue
					}
					if applyRLS {
						allowed, err := c.checkRowAccessLocked(rlsCtx, table.Name, table.Columns, fullRow, security.PolicySelect)
						if err != nil || !allowed {
							continue
						}
					}
					if stmt.Where != nil {
						matched, err := evaluateWhere(c, fullRow, table.Columns, stmt.Where, args)
						if err != nil {
							rowErrMu.Lock()
							if firstRowErr == nil {
								firstRowErr = fmt.Errorf("group by: failed to evaluate WHERE in table %s: %w", table.Name, err)
							}
							rowErrMu.Unlock()
							continue
						}
						if !matched {
							continue
						}
					}
					var groupKey strings.Builder
					groupKey.Grow(len(specs) * 16)
					for i, spec := range specs {
						if i > 0 {
							groupKey.WriteString("\x00")
						}
						if spec.index >= 0 && spec.index < len(fullRow) {
							groupKey.WriteString(typeTaggedKey(c.groupValue(spec, table.Columns, fullRow[spec.index])))
						} else if spec.expr != nil {
							val, err := evaluateExpression(c, fullRow, table.Columns, spec.expr, args)
							if err != nil {
								rowErrMu.Lock()
								if firstRowErr == nil {
									firstRowErr = fmt.Errorf("group by: failed to evaluate GROUP BY expression in table %s: %w", table.Name, err)
								}
								rowErrMu.Unlock()
								continue
							}
							groupKey.WriteString(typeTaggedKey(c.groupValue(spec, table.Columns, val)))
						}
					}
					key := groupKey.String()
					if _, seen := localGroups[key]; !seen {
						localOrder = append(localOrder, key)
					}
					localGroups[key] = append(localGroups[key], fullRow)
				}
				return localGroups, localOrder
			})
		if firstRowErr != nil {
			return nil, nil, firstRowErr
		}
		// Groups keep the order they first appear in, as on the
		// sequential path (sorting the encoded keys put 'I:10' before
		// 'I:2' once a table passed the parallel threshold).
	} else {
		for _, valueData := range allValues {
			fullRow, live, err := decodeLiveRow(valueData, len(table.Columns))
			if err != nil {
				return nil, nil, fmt.Errorf("group by: failed to decode row in table %s: %w", table.Name, err)
			}
			if !live {
				continue
			}

			if applyRLS {
				allowed, err := c.checkRowAccessLocked(rlsCtx, table.Name, table.Columns, fullRow, security.PolicySelect)
				if err != nil || !allowed {
					continue
				}
			}

			if stmt.Where != nil {
				matched, err := evaluateWhere(c, fullRow, table.Columns, stmt.Where, args)
				if err != nil {
					return nil, nil, fmt.Errorf("group by: failed to evaluate WHERE in table %s: %w", table.Name, err)
				}
				if !matched {
					continue
				}
			}

			var groupKey strings.Builder
			for i, spec := range specs {
				if i > 0 {
					groupKey.WriteString("\x00")
				}
				if spec.index >= 0 && spec.index < len(fullRow) {
					groupKey.WriteString(typeTaggedKey(c.groupValue(spec, table.Columns, fullRow[spec.index])))
				} else if spec.expr != nil {
					val, err := evaluateExpression(c, fullRow, table.Columns, spec.expr, args)
					if err != nil {
						return nil, nil, fmt.Errorf("group by: failed to evaluate GROUP BY expression in table %s: %w", table.Name, err)
					}
					groupKey.WriteString(typeTaggedKey(c.groupValue(spec, table.Columns, val)))
				}
			}
			key := groupKey.String()
			if _, exists := groups[key]; !exists {
				groupOrder = append(groupOrder, key)
			}
			groups[key] = append(groups[key], fullRow)
		}
	}

	return groups, groupOrder, nil
}

func (c *Catalog) buildGroupByGroupsFromRows(table *TableDef, stmt *query.SelectStmt, args []interface{}, specs []groupBySpec, rows [][]interface{}) (map[string][][]interface{}, []string, error) {
	groups := make(map[string][][]interface{})
	var groupOrder []string
	for _, fullRow := range rows {
		if stmt.Where != nil {
			matched, err := evaluateWhere(c, fullRow, table.Columns, stmt.Where, args)
			if err != nil {
				return nil, nil, fmt.Errorf("group by: failed to evaluate WHERE in table %s: %w", table.Name, err)
			}
			if !matched {
				continue
			}
		}

		var groupKey strings.Builder
		for i, spec := range specs {
			if i > 0 {
				groupKey.WriteString("\x00")
			}
			if spec.index >= 0 && spec.index < len(fullRow) {
				groupKey.WriteString(typeTaggedKey(c.groupValue(spec, table.Columns, fullRow[spec.index])))
			} else if spec.expr != nil {
				val, err := evaluateExpression(c, fullRow, table.Columns, spec.expr, args)
				if err != nil {
					return nil, nil, fmt.Errorf("group by: failed to evaluate GROUP BY expression in table %s: %w", table.Name, err)
				}
				groupKey.WriteString(typeTaggedKey(c.groupValue(spec, table.Columns, val)))
			}
		}
		key := groupKey.String()
		if _, exists := groups[key]; !exists {
			groupOrder = append(groupOrder, key)
		}
		groups[key] = append(groups[key], fullRow)
	}
	return groups, groupOrder, nil
}

// computeAggregatesForExpr collects every aggregate function call inside expr,
// evaluates it across groupRows, and returns the per-call results. exprColumns
// supplies the columns visible to argument evaluation (single-table or joined).
func (c *Catalog) computeAggregatesForExpr(expr query.Expression, groupRows [][]interface{}, exprColumns []ColumnDef, args []interface{}) (map[*query.FunctionCall]interface{}, error) {
	var aggCalls []*query.FunctionCall
	collectAggregatesFromExpr(expr, &aggCalls)

	aggResults := make(map[*query.FunctionCall]interface{}, len(aggCalls))
	for _, fc := range aggCalls {
		isCountStar := len(fc.Args) == 0 || isStarArg(fc.Args[0])

		var values []interface{}
		var firstAggErr error
		aggregateRows, err := c.aggregateRowsForFunction(fc, groupRows, exprColumns, args)
		if err != nil {
			return nil, err
		}
		for _, row := range aggregateRows {
			v, ok := c.collectAggregateInput(selectColInfo{
				aggregateType: toUpperFast(fc.Name),
				aggregateArgs: fc.Args,
				isDistinct:    fc.Distinct,
			}, row, exprColumns, args, func() (interface{}, bool) {
				if isCountStar {
					return int64(1), true
				}
				v, err := evaluateExpression(c, row, exprColumns, fc.Args[0], args)
				if err != nil && firstAggErr == nil {
					firstAggErr = fmt.Errorf("failed to evaluate %s argument: %w", fc.Name, err)
				}
				return v, err == nil
			})
			if ok {
				values = append(values, v)
			}
		}
		if firstAggErr != nil {
			return nil, firstAggErr
		}
		if fn := toUpperFast(fc.Name); fn == "MIN" || fn == "MAX" {
			if k := c.argFolds(fc, exprColumns); k.on() {
				aggResults[fc] = minMaxFolded(fn, values, k)
				continue
			}
		}
		var argScale int
		var argScaleOK bool
		if len(fc.Args) > 0 {
			argScale, argScaleOK = c.aggregateArgScale(fc.Args[0], exprColumns)
		}
		if name := toUpperFast(fc.Name); isBitAggregate(name) && len(fc.Args) > 0 {
			if n, binary := c.binaryBitAggregateLen(fc.Args[0], exprColumns); binary {
				if fc.Distinct {
					values = distinctAggregateValues(values)
				}
				aggResults[fc] = bitAggregateValue(values, name, false, true, n)
				if err := aggregateFailureErr(aggResults[fc]); err != nil {
					return nil, err
				}
				continue
			}
		}
		aggResults[fc] = reduceBasicAggregateScaled(toUpperFast(fc.Name), values, len(aggregateRows), isCountStar, fc.Distinct, c.groupConcatSeparatorForRows(fc, aggregateRows, exprColumns, args), c.approxAggregateArg(fc, exprColumns), argScale, argScaleOK, c.quietFnArg(fc, exprColumns))
		if err := aggregateFailureErr(aggResults[fc]); err != nil {
			return nil, err
		}
	}
	return aggResults, nil
}

// computeStdevVar computes the STDDEV/VARIANCE family over numeric values.
// _POP/default use the population formula; _SAMP use the sample formula.
// Returns nil (SQL NULL) when there are too few numeric values.
// A DOUBLE BIT_* argument (approx) rounds half to even, as MySQL's
// val_uint reads a double (BIT_OR of 0.5e0 is 0; a DECIMAL 0.5 rounds to 1).
func computeStdevVar(values []interface{}, funcName string, approx bool) interface{} {
	switch funcName {
	case "BIT_AND", "BIT_OR", "BIT_XOR":
		if approx {
			rounded := make([]interface{}, len(values))
			for i, v := range values {
				if f, isFloat := v.(float64); isFloat && !math.IsNaN(f) && !math.IsInf(f, 0) {
					v = math.RoundToEven(f)
				}
				rounded[i] = v
			}
			values = rounded
		}
		return computeBitAggregate(values, funcName)
	}
	nums := make([]float64, 0, len(values))
	for _, v := range values {
		if v == nil {
			continue
		}
		// Text counts by its leading number, as SUM and AVG read it:
		// STD of 'a' and 'b' is 0 (they were skipped, giving NULL).
		if f, ok := toFloat64(arithmeticOperand(v)); ok {
			nums = append(nums, f)
		}
	}
	n := len(nums)
	if n == 0 {
		return nil
	}
	// MySQL's recurrence (variance_fp_recurrence_next, Welford's): the
	// same rounding as MySQL, so results print the same digits (a two-pass
	// sum of squares gave 88.8888888888889 where MySQL gives
	// 88.88888888888891).
	ss := 0.0
	{
		m := nums[0]
		for i, x := range nums[1:] {
			count := float64(i + 2)
			mNew := m + (x-m)/count
			ss += (x - m) * (x - mNew)
			m = mNew
		}
	}
	if math.IsInf(ss, 0) || math.IsNaN(ss) {
		// Values whose differences overflow: the two-pass form, with the
		// mean computed without overflowing.
		mean := nums[0]
		for i, x := range nums[1:] {
			count := float64(i + 2)
			delta := x - mean
			if math.IsInf(delta, 0) && !math.IsInf(x, 0) && !math.IsInf(mean, 0) {
				mean = mean*((count-1)/count) + x/count
			} else {
				mean += delta / count
			}
		}
		ss = 0
		for _, x := range nums {
			d := x - mean
			ss += d * d
		}
	}

	sample := funcName == "STDDEV_SAMP" || funcName == "VAR_SAMP"
	var variance float64
	if sample {
		if n < 2 {
			return nil
		}
		variance = ss / float64(n-1)
	} else {
		variance = ss / float64(n)
	}

	switch funcName {
	case "VARIANCE", "VAR_POP", "VAR_SAMP":
		return variance
	default: // STDDEV, STDDEV_POP, STDDEV_SAMP, STD
		if math.IsInf(variance, 0) || math.IsNaN(variance) || variance < 0x1p-1022 {
			var scale float64
			for _, x := range nums {
				if math.IsInf(x, 0) || math.IsNaN(x) {
					return math.Sqrt(variance)
				}
				scale = math.Max(scale, math.Abs(x))
			}
			if scale == 0 {
				return float64(0)
			}
			mean, scaledSS := nums[0]/scale, 0.0
			for i, x := range nums[1:] {
				x /= scale
				delta := x - mean
				next := mean + delta/float64(i+2)
				scaledSS += delta * (x - next)
				mean = next
			}
			denominator := float64(n)
			if sample {
				denominator--
			}
			return math.Sqrt(scaledSS/denominator) * scale
		}
		return math.Sqrt(variance)
	}
}

type jsonObjectAggPair struct {
	key   string
	value interface{}
}

// sumAccumulator accumulates SUM in the int64 domain while every input is an
// integer-typed value, preserving full int64 precision (float64 can only hold
// integers exactly up to 2^53). It falls back to float64 accumulation on the
// first non-integer input or on int64 overflow, mirroring the addValues
// pattern used by the + operator.
type sumAccumulator struct {
	isum    int64
	fsum    float64
	isFloat bool
	has     bool
	scale   int  // most decimals of an added value (see decimalPlaces)
	inexact bool // a value had more than maxExactDecimals decimals
	// exact holds the sum once a Decimal or a BIGINT UNSIGNED past BIGINT
	// was added (catalog_decimal_exact.go): from then on it is exact.
	exact *big.Rat
	// approx: the argument is a DOUBLE (FLOAT/DOUBLE column, double
	// expression): summed and divided in floats, as MySQL does, without
	// the decimal rounding DECIMAL values get (0.1 + 0.2 is
	// 0.30000000000000004).
	approx bool
	// declScale is the argument's declared DECIMAL scale when hasDecl
	// (aggregateArgScale): AVG divides with MySQL's digits for it.
	declScale int
	hasDecl   bool
	// roundArg: each value is first rounded to declScale, as MySQL keeps
	// a window's (or a temporary table's) running sum in a field of the
	// argument's type: AVG(0.1 / b) OVER () adds 0.1 / 949.9 as 0.00011.
	roundArg bool
	// roundResult: a window's SUM is returned at declScale, as MySQL keeps
	// it in a field of its result type: SUM(0.1 / TRUNCATE(1.5, 5))
	// OVER () * 100000000, whose constant argument is added unrounded, is
	// 6667000.00000.
	roundResult bool
	// quiet: the argument is a column MySQL reads as a number without a
	// warning for some values (TEXT/BLOB, short VARCHAR/VARBINARY ones,
	// EvalContext.QuietNumber): SUM(text_col) of 'abc' is quiet there.
	quiet *quietArg
}

// quietArg is a SUM/AVG argument column whose values QuietNumber judges.
type quietArg struct {
	ctx  *EvalContext
	e    query.Expression
	json bool // a JSON column, read by JSONColumnNumber
}

// quietAggregateArg is expr's quietArg over columns, or nil when expr is
// no TEXT, BLOB, VARCHAR or VARBINARY column.
func (c *Catalog) quietAggregateArg(expr query.Expression, columns []ColumnDef) *quietArg {
	var col *ColumnDef
	ctx := &EvalContext{Catalog: c, Columns: columns}
	switch x := expr.(type) {
	case *query.Identifier:
		col = ctx.columnNamed("", x.Name)
	case *query.QualifiedIdentifier:
		col = ctx.columnNamed(x.Table, x.Column)
	}
	if col == nil {
		return nil
	}
	t := strings.ToUpper(col.SQLType)
	if strings.EqualFold(col.Type, "JSON") && !col.jsonExtracted {
		return &quietArg{ctx: ctx, e: expr, json: true}
	}
	if !strings.Contains(t, "TEXT") && !strings.Contains(t, "BLOB") && !strings.HasPrefix(t, "VARCHAR") && !strings.HasPrefix(t, "VARBINARY") {
		return nil
	}
	return &quietArg{ctx: ctx, e: expr}
}

// quietFnArg is quietAggregateArg of fc's first argument.
func (c *Catalog) quietFnArg(fc *query.FunctionCall, columns []ColumnDef) *quietArg {
	if fc == nil || len(fc.Args) == 0 {
		return nil
	}
	return c.quietAggregateArg(fc.Args[0], columns)
}

// add folds one value into the sum. NULLs and non-numeric values are ignored,
// matching the previous float64-only behavior.
func (a *sumAccumulator) add(v interface{}) {
	if v == nil {
		return
	}
	// A string is summed as its leading number and TRUE as 1, like
	// arithmetic (MySQL: SUM('3x') is 3); they used to be skipped.
	if a.quiet != nil && a.quiet.json {
		if n, ok := a.quiet.ctx.JSONColumnNumber(a.quiet.e, v, "DOUBLE"); ok {
			v = n // SUM(j) of true adds 1
		}
	}
	if a.quiet != nil && a.quiet.ctx.QuietNumber(a.quiet.e, v) {
		v = quietArithmeticOperand(v)
	} else {
		v = arithmeticOperand(v)
	}
	if a.roundArg && a.hasDecl && !a.approx {
		v = roundToDeclScale(v, min(a.declScale, 30)) // DECIMAL's largest scale
	}
	if a.exact == nil && (needsExactSum(v) || a.floatSumLosesDigits(v)) {
		a.exact = a.exactSoFar()
	}
	if a.exact != nil {
		if r, ok := exactRat(v); ok {
			a.exact.Add(a.exact, r)
			a.has = true
			if d := exactScale(v, r); d > a.scale {
				a.scale = d
			}
		}
		return
	}
	if !a.isFloat {
		if i, ok := compareAsInt64(v); ok {
			s := a.isum + i
			if (i > 0 && s < a.isum) || (i < 0 && s > a.isum) {
				if !a.approx {
					// Overflow: MySQL's SUM of integers is an exact
					// DECIMAL (SUM of two BIGINTs near 2^63 is
					// 9232379236109516799, not 9.232379236109517e18).
					a.exact = new(big.Rat).SetInt64(a.isum)
					a.exact.Add(a.exact, new(big.Rat).SetInt64(i))
					a.has = true
					return
				}
				a.isFloat = true
				a.fsum = float64(a.isum) + float64(i)
			} else {
				a.isum = s
			}
			a.has = true
			return
		}
		if f, ok := toFloat64(v); ok {
			a.isFloat = true
			a.fsum = float64(a.isum) + f
			a.has = true
			a.noteDecimals(v)
		}
		return
	}
	if f, ok := toFloat64(v); ok {
		a.fsum += f
		a.has = true
		a.noteDecimals(v)
	}
}

// floatSumLosesDigits reports that adding v to a float64 DECIMAL sum would
// take it past the digits a float64 carries at the sum's scale (2^49
// units of the last decimal), where float additions move the last digit:
// DECIMAL(32,12) balances in the thousands summed to ...996 for MySQL's
// ...997. The sum then continues exactly.
func (a *sumAccumulator) floatSumLosesDigits(v interface{}) bool {
	if a.approx {
		return false
	}
	var f float64
	d := 0
	switch x := v.(type) {
	case float64:
		f = x
		if f != math.Trunc(f) {
			var ok bool
			if d, ok = decimalPlaces(f); !ok {
				// A DECIMAL value past a float64's decimals (a product of
				// DECIMAL(65,30) values): MySQL sums it exactly.
				return a.hasDecl
			}
		}
	case int64:
		f = float64(x) // a whole value added to a fractional sum
	default:
		return false
	}
	if a.scale > d {
		d = a.scale
	}
	if d == 0 {
		return false // integers: exact, or exact once they overflow
	}
	sum := math.Abs(f)
	if a.isFloat {
		sum += math.Abs(a.fsum)
	} else {
		sum += math.Abs(float64(a.isum))
	}
	return sum*pow10Table[d] >= 1<<49
}

func (a *sumAccumulator) noteDecimals(v interface{}) {
	if d, ok := decimalPlaces(v); !ok {
		a.inexact = true
	} else if d > a.scale {
		a.scale = d
	}
}

// result returns the accumulated sum: int64 when the accumulation stayed
// integral, float64 otherwise, and nil (SQL NULL) when no value was added.
func (a *sumAccumulator) result() interface{} {
	if !a.has {
		return nil
	}
	v := a.rawResult()
	if a.roundResult && a.hasDecl && !a.approx {
		v = roundToDeclScale(v, min(a.declScale, 30))
	}
	return v
}

func (a *sumAccumulator) rawResult() interface{} {
	if a.exact != nil {
		return query.ExactNumber(a.exact)
	}
	if a.isFloat {
		if !a.inexact && !a.approx {
			// The exact decimal sum, as for DECIMAL values in MySQL.
			return roundToDecimals(a.fsum, a.scale)
		}
		return a.fsum
	}
	return a.isum
}

// reduceBasicAggregate applies basic aggregate functions over the supplied values.
// For unknown function names it returns nil. When distinct is set, COUNT/SUM/AVG
// deduplicate values first (e.g. COUNT(DISTINCT col), SUM(DISTINCT col)).
func reduceBasicAggregate(funcName string, values []interface{}, groupSize int, isCountStar, distinct bool) interface{} {
	return reduceBasicAggregateWithSeparator(funcName, values, groupSize, isCountStar, distinct, ",")
}

func reduceBasicAggregateWithSeparator(funcName string, values []interface{}, groupSize int, isCountStar, distinct bool, separator string) interface{} {
	return reduceBasicAggregateApprox(funcName, values, groupSize, isCountStar, distinct, separator, false)
}

// reduceBasicAggregateApprox is reduceBasicAggregateWithSeparator whose
// SUM/AVG argument is a DOUBLE when approx (sumAccumulator.approx).
func reduceBasicAggregateApprox(funcName string, values []interface{}, groupSize int, isCountStar, distinct bool, separator string, approx bool) interface{} {
	return reduceBasicAggregateScaled(funcName, values, groupSize, isCountStar, distinct, separator, approx, 0, false)
}

// reduceBasicAggregateScaled is reduceBasicAggregateApprox whose AVG knows
// its argument's declared DECIMAL scale (sumAccumulator.declScale).
func reduceBasicAggregateScaled(funcName string, values []interface{}, groupSize int, isCountStar, distinct bool, separator string, approx bool, scale int, scaleOK bool, quiet ...*quietArg) interface{} {
	if distinct && !isCountStar {
		values = distinctNumberValues(funcName, distinctDecimalArgs(funcName, values, scale, scaleOK, approx))
		if funcName == "SUM" || funcName == "AVG" {
			values = sortedDistinctNumbers(values, approx)
		}
	}
	switch funcName {
	case "COUNT":
		if isCountStar && !distinct {
			return int64(groupSize)
		}
		count := int64(0)
		for _, v := range values {
			if v != nil {
				count++
			}
		}
		return count
	case "SUM":
		acc := sumAccumulator{approx: approx, declScale: scale, hasDecl: scaleOK, quiet: firstQuiet(quiet)}
		for _, v := range values {
			acc.add(v)
		}
		return acc.result()
	case "AVG":
		acc := sumAccumulator{approx: approx, declScale: scale, hasDecl: scaleOK, quiet: firstQuiet(quiet)}
		var count int64
		for _, v := range values {
			if v == nil {
				continue
			}
			if _, ok := toFloat64(quietArithmeticOperand(v)); ok {
				acc.add(v)
				count++
			}
		}
		if count > 0 {
			return acc.average(count)
		}
		return nil
	case "MIN":
		var minVal interface{}
		for _, v := range values {
			if v == nil {
				continue
			}
			if minVal == nil || compareValues(v, minVal) < 0 {
				minVal = v
			}
		}
		return minVal
	case "MAX":
		var maxVal interface{}
		for _, v := range values {
			if v == nil {
				continue
			}
			if maxVal == nil || compareValues(v, maxVal) > 0 {
				maxVal = v
			}
		}
		return maxVal
	case "GROUP_CONCAT":
		var parts []string
		for _, v := range values {
			if v != nil {
				parts = append(parts, ValueToStringKey(v))
			}
		}
		if len(parts) > 0 {
			return capGroupConcat(parts, separator)
		}
		return nil
	case "JSON_ARRAYAGG":
		if len(values) == 0 {
			return nil // no rows: NULL, not the JSON null json.Marshal writes
		}
		out, err := json.Marshal(values)
		if err != nil {
			return nil
		}
		return query.MySQLJSONLayout(string(out)) // MySQL's ", " separators
	case "JSON_OBJECTAGG":
		if len(values) == 0 {
			return nil // no rows: NULL, not {}
		}
		obj := make(map[string]interface{})
		for _, v := range values {
			if f, failed := v.(aggregateFailure); failed {
				return f // a NULL (3158) or binary (3144) member name
			}
			pair, ok := v.(jsonObjectAggPair)
			if !ok {
				continue
			}
			obj[pair.key] = pair.value
		}
		out, err := json.Marshal(obj)
		if err != nil {
			return nil
		}
		return query.MySQLJSONLayout(string(out))
	case "STDDEV", "STDDEV_POP", "STDDEV_SAMP", "STD", "VARIANCE", "VAR_POP", "VAR_SAMP", "BIT_AND", "BIT_OR", "BIT_XOR":
		return computeStdevVar(values, funcName, approx)
	case "ST_COLLECT":
		return stCollect(values)
	}
	return nil
}

func (c *Catalog) collectAggregateInput(ci selectColInfo, row []interface{}, columns []ColumnDef, args []interface{}, fallback func() (interface{}, bool)) (interface{}, bool) {
	switch strings.ToUpper(ci.aggregateType) {
	case "COUNT":
		// COUNT(DISTINCT a, b, ...) counts distinct tuples over ALL argument
		// expressions; a row is excluded if ANY argument is NULL (MySQL). The
		// single-arg fallback only reads aggregateArgs[0], so multi-arg COUNT must
		// build a composite distinct-able key here — otherwise the 2nd+ columns
		// are silently ignored and the count is wrong.
		if len(ci.aggregateArgs) >= 2 {
			var sb strings.Builder
			for i, a := range ci.aggregateArgs {
				v, err := evaluateExpression(c, row, columns, a, args)
				if err != nil || v == nil {
					return nil, false
				}
				if i > 0 {
					sb.WriteString("\x00")
				}
				if ci.isDistinct {
					v = c.exprFolds(a, columns).fold(v)
				}
				sb.WriteString(typeTaggedKey(v))
			}
			return sb.String(), true
		}
		// COUNT(DISTINCT x) counts case variants of a case-insensitive x once.
		if ci.isDistinct && len(ci.aggregateArgs) == 1 {
			if k := c.exprFolds(ci.aggregateArgs[0], columns); k.on() {
				v, ok := fallback()
				return k.fold(v), ok
			}
		}
	case "GROUP_CONCAT":
		// A JSON extraction is concatenated as its JSON text ("v").
		if len(ci.aggregateArgs) >= 1 && query.JSONOperandKind(ci.aggregateArgs[0]) == 2 {
			v, ok := fallback()
			return query.JSONExtractionText(ci.aggregateArgs[0], v), ok
		}
		// A DECIMAL is concatenated with its scale (0.000, as CONCAT
		// writes it).
		if len(ci.aggregateArgs) >= 1 {
			if v, ok := fallback(); ok {
				if t, ok := branchFieldText(ci.aggregateArgs[0], v, &EvalContext{Catalog: c, Columns: columns}); ok {
					return t, true
				}
				return query.StringContextText(ci.aggregateArgs[0], v, &EvalContext{Catalog: c, Columns: columns}), true
			} else {
				return v, ok
			}
		}
	case "JSON_OBJECTAGG":
		if len(ci.aggregateArgs) < 2 {
			return nil, false
		}
		key, err := evaluateExpression(c, row, columns, ci.aggregateArgs[0], args)
		if err != nil {
			return nil, false
		}
		if key == nil {
			return aggregateFailure{errJSONNullMemberName}, true
		}
		if updateSetSequential() && jsonArgumentKind(ci.aggregateArgs[0], key, &EvalContext{Catalog: c, Columns: columns}) == jsonArgBinary {
			return aggregateFailure{errJSONFromBinary}, true
		}
		val, err := evaluateJSONValueArg(c, row, columns, ci.aggregateArgs[1], args)
		if err != nil {
			return nil, false
		}
		return jsonObjectAggPair{key: ValueToStringKey(key), value: val}, true
	case "JSON_ARRAYAGG":
		if len(ci.aggregateArgs) > 0 {
			val, err := evaluateJSONValueArg(c, row, columns, ci.aggregateArgs[0], args)
			if err != nil {
				return nil, false
			}
			return val, true
		}
	}
	return fallback()
}

func groupConcatSeparatorFromCall(fc *query.FunctionCall) (string, bool) {
	if fc == nil || !strings.EqualFold(fc.Name, "GROUP_CONCAT") || len(fc.Args) < 2 {
		return "", false
	}
	return literalStringValue(fc.Args[1])
}

func groupConcatSeparatorExpr(fc *query.FunctionCall) query.Expression {
	if fc == nil || !strings.EqualFold(fc.Name, "GROUP_CONCAT") || len(fc.Args) < 2 {
		return nil
	}
	return fc.Args[1]
}

func (c *Catalog) groupConcatSeparatorForRows(fc *query.FunctionCall, rows [][]interface{}, columns []ColumnDef, args []interface{}) string {
	if sep, ok := groupConcatSeparatorFromCall(fc); ok {
		return sep
	}
	sepExpr := groupConcatSeparatorExpr(fc)
	if sepExpr == nil || len(rows) == 0 {
		return ","
	}
	sep, err := evaluateExpression(c, rows[0], columns, sepExpr, args)
	if err != nil {
		return ","
	}
	if sep == nil {
		return ""
	}
	return ValueToStringKey(sep)
}

func (c *Catalog) selectColInfoWithGroupConcatSeparator(ci selectColInfo, groupRows [][]interface{}, columns []ColumnDef, args []interface{}) selectColInfo {
	if !strings.EqualFold(ci.aggregateType, "GROUP_CONCAT") || ci.aggregateSepOK || ci.aggregateSepExpr == nil || len(groupRows) == 0 {
		return ci
	}
	sep, err := evaluateExpression(c, groupRows[0], columns, ci.aggregateSepExpr, args)
	if err != nil {
		return ci
	}
	if sep == nil {
		ci.aggregateSep = ""
	} else {
		ci.aggregateSep = ValueToStringKey(sep)
	}
	ci.aggregateSepOK = true
	return ci
}

func (c *Catalog) groupConcatOrderedRows(orderBy []*query.OrderByExpr, rows [][]interface{}, columns []ColumnDef, args []interface{}) [][]interface{} {
	return c.sortAggregateRows(orderBy, rows, columns, args, true)
}

// sortAggregateRows orders an aggregate's rows by its ORDER BY. With
// mysqlTree (GROUP_CONCAT) the order is that of MySQL's sort tree: a NULL
// key compares as its type's zero value and equal keys come out in
// reverse row order (groupConcatNullKey).
func (c *Catalog) sortAggregateRows(orderBy []*query.OrderByExpr, rows [][]interface{}, columns []ColumnDef, args []interface{}, mysqlTree bool) [][]interface{} {
	if len(orderBy) == 0 || len(rows) < 2 {
		return rows
	}
	ordered := append([][]interface{}(nil), rows...)
	// A case-insensitive ORDER BY item sorts folded, as in MySQL.
	folds := make([]foldKind, len(orderBy))
	for k, ob := range orderBy {
		if ob != nil && c.foldingCollations.Load() {
			folds[k] = c.exprFolds(ob.Expr, columns)
		}
	}
	// Each row's keys are evaluated (and folded) once; row indexes are
	// sorted with the position breaking ties (stable). Evaluating in the
	// comparator made GROUP_CONCAT(x ORDER BY y) O(n log n) evaluations.
	n := len(orderBy)
	keys := make([]interface{}, len(rows)*n)
	bad := make([]bool, len(rows)*n)
	for r, row := range rows {
		for k, ob := range orderBy {
			if ob == nil {
				bad[r*n+k] = true
				continue
			}
			v, err := evaluateExpression(c, row, columns, ob.Expr, args)
			if err != nil {
				bad[r*n+k] = true
				continue
			}
			keys[r*n+k] = folds[k].fold(v)
		}
	}
	if mysqlTree {
		c.zeroNullAggregateKeys(orderBy, keys, bad, columns)
	}
	idx := make([]int, len(rows))
	for i := range idx {
		idx[i] = i
	}
	slices.SortFunc(idx, func(a, b int) int {
		for k, ob := range orderBy {
			if bad[a*n+k] || bad[b*n+k] {
				continue
			}
			if cmp := compareOrderByValues(keys[a*n+k], keys[b*n+k], ob); cmp != 0 {
				return cmp
			}
		}
		if mysqlTree {
			return b - a
		}
		return a - b
	})
	for i, j := range idx {
		ordered[i] = rows[j]
	}
	return ordered
}

func (c *Catalog) aggregateRowsForInfo(ci selectColInfo, rows [][]interface{}, columns []ColumnDef, args []interface{}) ([][]interface{}, error) {
	filtered, err := c.filterAggregateRows(ci.aggregateFilter, rows, columns, args)
	if err != nil {
		return nil, err
	}
	if ci.aggregateType != "GROUP_CONCAT" {
		return c.sortAggregateRows(ci.aggregateOrderBy, filtered, columns, args, false), nil
	}
	if ci.isDistinct && len(ci.aggregateArgs) > 0 && len(ci.aggregateOrderBy) > 0 {
		filtered = c.firstRowPerValue(ci.aggregateArgs[0], filtered, columns, args)
	}
	return c.groupConcatOrderedRows(ci.aggregateOrderBy, filtered, columns, args), nil
}

func (c *Catalog) aggregateRowsForFunction(fc *query.FunctionCall, rows [][]interface{}, columns []ColumnDef, args []interface{}) ([][]interface{}, error) {
	if fc == nil {
		return rows, nil
	}
	filtered, err := c.filterAggregateRows(fc.Filter, rows, columns, args)
	if err != nil {
		return nil, err
	}
	if !strings.EqualFold(fc.Name, "GROUP_CONCAT") {
		return c.sortAggregateRows(fc.OrderBy, filtered, columns, args, false), nil
	}
	if fc.Distinct && len(fc.Args) > 0 && len(fc.OrderBy) > 0 {
		filtered = c.firstRowPerValue(fc.Args[0], filtered, columns, args)
	}
	return c.groupConcatOrderedRows(fc.OrderBy, filtered, columns, args), nil
}

// filterAggregateRows keeps the rows matching an aggregate FILTER (WHERE ...)
// predicate. A predicate that fails to evaluate is an ERROR, not a non-match:
// the FILTER clause is evaluated by the same expression evaluator as WHERE and
// HAVING, and both of those propagate evaluation failures (an unresolvable
// column yields "column not found: x"). Swallowing it here silently downgraded
// the failure to "no rows matched", so e.g.
// SUM(v) FILTER (WHERE nonexistent_col > 0) returned NULL instead of erroring.
func (c *Catalog) filterAggregateRows(filter query.Expression, rows [][]interface{}, columns []ColumnDef, args []interface{}) ([][]interface{}, error) {
	if filter == nil || len(rows) == 0 {
		return rows, nil
	}
	filtered := make([][]interface{}, 0, len(rows))
	for _, row := range rows {
		ok, err := evaluateWhere(c, row, columns, filter, args)
		if err != nil {
			return nil, fmt.Errorf("failed to evaluate aggregate FILTER: %w", err)
		}
		if ok {
			filtered = append(filtered, row)
		}
	}
	return filtered, nil
}

func compareOrderByValues(left, right interface{}, ob *query.OrderByExpr) int {
	if left == nil || right == nil {
		switch {
		case left == nil && right == nil:
			return 0
		case ob.NullsSpecified && ob.NullsFirst:
			if left == nil {
				return -1
			}
			return 1
		case ob.NullsSpecified && !ob.NullsFirst:
			if left == nil {
				return 1
			}
			return -1
		}
	}
	cmp := compareValues(left, right)
	if ob.Desc {
		cmp = -cmp
	}
	return cmp
}

func groupConcatSeparatorFromInfo(ci selectColInfo) string {
	if ci.aggregateSepOK {
		return ci.aggregateSep
	}
	return ","
}

func literalStringValue(expr query.Expression) (string, bool) {
	switch v := expr.(type) {
	case *query.StringLiteral:
		return v.Value, true
	case *query.NumberLiteral:
		if v.Raw != "" {
			return v.Raw, true
		}
		return strconv.FormatFloat(v.Value, 'f', -1, 64), true
	case *query.BooleanLiteral:
		if v.Value {
			return "true", true
		}
		return "false", true
	case *query.NullLiteral:
		return "", true
	default:
		return "", false
	}
}

func (c *Catalog) evaluateExprWithGroupAggregates(expr query.Expression, groupRows [][]interface{}, table *TableDef, args []interface{}) (interface{}, error) {
	if len(groupRows) == 0 && emptyGroupNullItem(expr) {
		return nil, nil
	}
	aggResults, err := c.computeAggregatesForExpr(expr, groupRows, table.Columns, args)
	if err != nil {
		return nil, err
	}

	// Replace aggregate calls in expression with their computed values, then evaluate
	replaced := replaceAggregatesInExpr(expr, aggResults)
	var baseRow []interface{}
	var baseCols []ColumnDef
	if len(groupRows) > 0 {
		baseRow = groupRows[0]
		baseCols = table.Columns
	}
	return evaluateExpression(c, baseRow, baseCols, replaced, args)
}

func (c *Catalog) evaluateExprWithGroupAggregatesJoin(expr query.Expression, groupRows [][]interface{}, allColumns []ColumnDef, args []interface{}) (interface{}, error) {
	if len(groupRows) == 0 && emptyGroupNullItem(expr) {
		return nil, nil
	}
	aggResults, err := c.computeAggregatesForExpr(expr, groupRows, allColumns, args)
	if err != nil {
		return nil, err
	}

	replaced := replaceAggregatesInExpr(expr, aggResults)
	var baseRow []interface{}
	if len(groupRows) > 0 {
		baseRow = groupRows[0]
	}
	return evaluateExpression(c, baseRow, allColumns, replaced, args)
}

func (c *Catalog) applyGroupByOrderBy(rows [][]interface{}, selectCols []selectColInfo, orderBy []*query.OrderByExpr) [][]interface{} {
	return c.applyGroupByOrderByPlan(rows, selectCols, orderBy, nil)
}

func (c *Catalog) applyGroupByOrderByPlan(rows [][]interface{}, selectCols []selectColInfo, orderBy []*query.OrderByExpr, plan *filesortPlan) [][]interface{} {
	if len(rows) == 0 || len(orderBy) == 0 {
		return rows
	}
	o := newGroupRowOrder(selectCols, orderBy)
	n := len(orderBy)
	sorted := make([][]interface{}, len(rows))
	copy(sorted, rows)

	// Keys are read (ENUM positions, folded _ci values) once per row and
	// row indexes sorted, ties by position (see applyOrderBy).
	keys := make([]interface{}, len(rows)*n)
	missing := make([]bool, len(rows)*n)
	for r, row := range sorted {
		o.keysOf(row, keys[r*n:(r+1)*n], missing[r*n:(r+1)*n])
	}
	if plan != nil {
		less := func(a, b int) bool {
			return o.compare(keys[a*n:(a+1)*n], missing[a*n:(a+1)*n], keys[b*n:(b+1)*n], missing[b*n:(b+1)*n]) < 0
		}
		if idx, ok := plan.order(len(rows), less); ok {
			out := make([][]interface{}, len(idx))
			for i, j := range idx {
				out[i] = rows[j]
			}
			return out
		}
	}
	order := make([]int, len(sorted))
	for i := range order {
		order[i] = i
	}
	slices.SortFunc(order, func(a, b int) int {
		if cmp := o.compare(keys[a*n:(a+1)*n], missing[a*n:(a+1)*n], keys[b*n:(b+1)*n], missing[b*n:(b+1)*n]); cmp != 0 {
			return cmp
		}
		return a - b // ties keep their order
	})
	for i, j := range order {
		sorted[i] = rows[j]
	}

	return sorted
}

// groupRowOrder is the order applyGroupByOrderBy sorts grouped result
// rows in (ties aside).
type groupRowOrder struct {
	orderBy    []*query.OrderByExpr
	selectCols []selectColInfo
	idx        []int // each item's result column (-1: none, the item is skipped)
	jsonKinds  []int // items compared in MySQL's JSON order
}

func newGroupRowOrder(selectCols []selectColInfo, orderBy []*query.OrderByExpr) *groupRowOrder {
	nameToIndex := groupByResultNameIndex(selectCols)
	// Resolve each ORDER BY expression to a column index ONCE before sorting.
	// Building the aggregate signature string and scanning selectCols inside
	// the comparator repeated that work O(n log n) times.
	o := &groupRowOrder{orderBy: orderBy, selectCols: selectCols, idx: make([]int, len(orderBy)), jsonKinds: make([]int, len(orderBy))}
	for k, ob := range orderBy {
		o.idx[k] = groupByOrderIndex(selectCols, nameToIndex, ob, k)
		// A JSON sort column orders in MySQL's JSON order (numbers before
		// strings), as applyOrderBy does for ungrouped results.
		o.jsonKinds[k] = query.JSONOperandKind(ob.Expr)
		if idx := o.idx[k]; o.jsonKinds[k] == 0 && idx >= 0 && idx < len(selectCols) {
			if selectCols[idx].originalExpr != nil {
				o.jsonKinds[k] = query.JSONOperandKind(selectCols[idx].originalExpr)
			}
			if o.jsonKinds[k] == 0 {
				o.jsonKinds[k] = selectCols[idx].jsonKind
			}
		}
	}
	return o
}

// keysOf reads row's sort keys into keys (missing marks items without a
// column).
func (o *groupRowOrder) keysOf(row []interface{}, keys []interface{}, missing []bool) {
	for k, idx := range o.idx {
		if idx < 0 || idx >= len(row) {
			missing[k] = true
			continue
		}
		missing[k] = false
		v := row[idx]
		if o.jsonKinds[k] != 0 {
			keys[k] = v // compared in JSON order
			continue
		}
		if idx < len(o.selectCols) {
			if e := o.selectCols[idx].enum; e != nil && v != nil {
				v = enumOrdinal(e, v)
			} else if o.selectCols[idx].folds.on() {
				v = o.selectCols[idx].folds.fold(v) // a case-insensitive column (markOrderByFolds)
			}
		}
		keys[k] = v
	}
}

// compare orders two rows by their keys.
func (o *groupRowOrder) compare(ka []interface{}, ma []bool, kb []interface{}, mb []bool) int {
	for k, ob := range o.orderBy {
		if ma[k] || mb[k] {
			continue
		}
		if o.jsonKinds[k] != 0 && ka[k] != nil && kb[k] != nil {
			if cmp, ok := query.CompareJSONOperands(ka[k], kb[k], o.jsonKinds[k]); ok {
				if cmp != 0 {
					if ob.Desc {
						return -cmp
					}
					return cmp
				}
				continue
			}
		}
		if idx := o.idx[k]; idx >= 0 && idx < len(o.selectCols) && o.selectCols[idx].text && ka[k] != nil && kb[k] != nil {
			// A character column compares as strings (markGroupOrderByFolds).
			if cmp := compareTextValues(ka[k], kb[k]); cmp != 0 {
				if ob.Desc {
					return -cmp
				}
				return cmp
			}
			continue
		}
		if cmp := compareOrderByValues(ka[k], kb[k], ob); cmp != 0 {
			return cmp
		}
	}
	return 0
}

// markGroupOrderByFolds is markOrderByFolds for a grouped result: the
// sort column of each ORDER BY item is found as applyGroupByOrderBy finds
// it (groupByOrderIndex; ORDER BY 1 or an expression may name a hidden
// column), so GROUP BY LOWER(s) ORDER BY 1 sorts 'çiğdem' among the c's.
func (c *Catalog) markGroupOrderByFolds(stmt *query.SelectStmt, selectCols []selectColInfo, columns []ColumnDef) {
	if len(stmt.OrderBy) == 0 {
		return
	}
	folding := c.foldingCollations.Load()
	exprs := stmt.Columns
	for _, e := range exprs {
		if _, star := e.(*query.StarExpr); star {
			exprs = nil
			break
		}
	}
	nameToIndex := groupByResultNameIndex(selectCols)
	ctx := &EvalContext{Catalog: c, Columns: columns}
	for k, ob := range stmt.OrderBy {
		idx := groupByOrderIndex(selectCols, nameToIndex, ob, k)
		if idx < 0 || idx >= len(selectCols) || selectCols[idx].isAggregate || selectCols[idx].isWindow {
			continue
		}
		expr := ob.Expr
		if idx < len(exprs) {
			expr = exprs[idx]
		}
		// Character columns compare as strings (compareTextValues).
		selectCols[idx].text = selectCols[idx].text || ctx.characterOperand(expr)
		if !folding {
			continue
		}
		if _, folds := ctx.operandCollation(expr); folds.on() {
			selectCols[idx].folds = folds
		}
	}
}

// groupByResultNameIndex maps the names of a grouped query's result columns
// (and, for aggregates, their "FUNC(col)" signatures) to their positions.
func groupByResultNameIndex(selectCols []selectColInfo) map[string]int {
	nameToIndex := make(map[string]int)
	for i, ci := range selectCols {
		nameToIndex[toUpperFast(ci.name)] = i
		// For aggregates, also add the signature format
		if ci.isAggregate {
			sig := toUpperFast(ci.aggregateType + "(" + ci.aggregateCol + ")")
			nameToIndex[sig] = i
		}
	}
	return nameToIndex
}

// hiddenGroupOrderByName names the hidden result column that holds the value
// of the k-th ORDER BY item of a grouped query.
func hiddenGroupOrderByName(k int) string {
	return "__group_orderby_" + strconv.Itoa(k)
}

// groupByOrderIndex resolves the k-th ORDER BY item of a grouped query to
// the result column holding its value, or -1 when no column does.
func groupByOrderIndex(selectCols []selectColInfo, nameToIndex map[string]int, ob *query.OrderByExpr, k int) int {
	// A position resolvePositionalRefs rewrote to its select item's node is
	// that item (#65): looked up by name, SELECT v AS w, w AS v ... GROUP BY
	// v, w ORDER BY 1 found the alias v of w (#81). A bare name is its own
	// node and keeps the name lookup below (aliases first).
	if idx := selectItemOfNode(ob.Expr, selectCols); idx >= 0 {
		return idx
	}
	// Get the column name from the ORDER BY expression
	var colName string
	var exprArgMatch query.Expression // for expression-arg aggregates
	switch e := ob.Expr.(type) {
	case *query.Identifier:
		colName = e.Name
	case *query.FunctionCall:
		// Handle aggregate in ORDER BY
		colName = e.Name + "("
		if len(e.Args) > 0 {
			switch arg := e.Args[0].(type) {
			case *query.Identifier:
				colName += arg.Name + ")"
			case *query.QualifiedIdentifier:
				colName += arg.Column + ")"
			case *query.StarExpr:
				colName += "*)"
			default:
				// Expression argument (e.g., SUM(price * quantity))
				// Use "*)" for name matching but also store for direct comparison
				colName += "*)"
				exprArgMatch = e.Args[0]
			}
		} else {
			colName += "*)"
		}
	case *query.QualifiedIdentifier:
		// A qualified name is the table's column, never a select alias
		// (#85): SELECT v AS w, w AS v ... GROUP BY t.v, t.w ORDER BY t.w
		// sorts by the groups' w. A select item reading that column
		// provides it under any name.
		for i, ci := range selectCols {
			if !ci.isAggregate && ci.sourceExpr != nil && readsQualifiedColumn(ci.sourceExpr, e) {
				return i
			}
		}
		// Same-named columns of different tables (t1.s, t2.s) share one
		// name in nameToIndex; match the table first.
		for i, ci := range selectCols {
			if !ci.isAggregate && strings.EqualFold(ci.name, e.Column) && strings.EqualFold(ci.tableName, e.Table) && ci.sourceExpr == nil {
				return i
			}
		}
		// A column named like the key but read from another expression
		// is an alias: the key reads the hidden column computed per group.
		if idx, ok := nameToIndex[toUpperFast(e.Column)]; ok && selectCols[idx].sourceExpr != nil && !readsQualifiedColumn(selectCols[idx].sourceExpr, e) {
			if idx, ok := nameToIndex[toUpperFast(hiddenGroupOrderByName(k))]; ok {
				return idx
			}
			return -1
		}
		colName = e.Column
	case *query.NumberLiteral:
		// Positional ORDER BY (ORDER BY 1, 2, etc.)
		if pos := int(e.Value) - 1; pos >= 0 && pos < len(selectCols) {
			return pos
		}
		return -1
	}

	idx, ok := nameToIndex[toUpperFast(colName)]
	if !ok || colName == "" {
		// Any other expression (ORDER BY -x, SUM(x) * 2, a column not in
		// the SELECT list) reads the hidden column computed per group.
		if idx, ok := nameToIndex[toUpperFast(hiddenGroupOrderByName(k))]; ok {
			return idx
		}
		return -1
	}

	// For expression-arg aggregates, verify we found the right one
	// (multiple aggregates could share "SUM(*)" name but have different expressions)
	if exprArgMatch != nil {
		for ci2Idx, ci := range selectCols {
			if ci.isAggregate && ci.aggregateExpr == exprArgMatch {
				return ci2Idx
			}
		}
	}
	return idx
}

// readsQualifiedColumn reports whether a select item (alias removed) is a
// reference to the column key names: the same column, qualified by the
// same table or not qualified.
func readsQualifiedColumn(item query.Expression, key *query.QualifiedIdentifier) bool {
	switch src := item.(type) {
	case *query.Identifier:
		return strings.EqualFold(src.Name, key.Column)
	case *query.QualifiedIdentifier:
		return strings.EqualFold(src.Column, key.Column) && strings.EqualFold(src.Table, key.Table)
	}
	return false
}

// addHiddenGroupOrderByExprs adds a hidden result column for every ORDER BY
// item of a grouped query that no result column provides, evaluated per
// group like a SELECT expression with embedded aggregates. Without it such
// items (ORDER BY -x, ORDER BY SUM(v) * -1, ORDER BY 1 on an expression
// column) were silently ignored and the groups came back unsorted.
func addHiddenGroupOrderByExprs(orderBy []*query.OrderByExpr, selectCols []selectColInfo) ([]selectColInfo, int) {
	if len(orderBy) == 0 {
		return selectCols, 0
	}
	nameToIndex := groupByResultNameIndex(selectCols)
	added := 0
	for k, ob := range orderBy {
		if ob == nil || ob.Expr == nil {
			continue
		}
		if _, positional := ob.Expr.(*query.NumberLiteral); positional {
			continue
		}
		if groupByOrderIndex(selectCols, nameToIndex, ob, k) >= 0 {
			continue
		}
		selectCols = append(selectCols, selectColInfo{
			name:           hiddenGroupOrderByName(k),
			index:          -1,
			hasEmbeddedAgg: true,
			originalExpr:   ob.Expr,
		})
		added++
	}
	return selectCols, added
}

// addHiddenWindowGroupColumns adds the grouped columns a window function
// reads (PARTITION BY / ORDER BY / argument) that the SELECT list leaves
// out as hidden group columns named after the column, which is how the
// window evaluation finds them (evalWindowExprOnRow scans selectCols by
// name). A select alias of another expression does not provide the
// column when a source has it (sourceHas): SELECT w AS v, SUM(v) OVER ()
// ... GROUP BY w, v sums the groups' v in MySQL, so v is computed per group
// under windowSourceColumnName (#64), which other name lookups (ORDER BY v,
// HAVING) never match.
func addHiddenWindowGroupColumns(refs []*query.OrderByExpr, selectCols []selectColInfo, sourceHas func(string) bool) ([]selectColInfo, int) {
	added := 0
	for _, ref := range refs {
		if ref == nil {
			continue
		}
		var name string
		switch e := ref.Expr.(type) {
		case *query.Identifier:
			name = e.Name
		case *query.QualifiedIdentifier:
			name = e.Column
		case *query.NumberLiteral, *query.StringLiteral, *query.NullLiteral, *query.BooleanLiteral, *query.PlaceholderExpr, *query.StarExpr:
			continue // COUNT(*) OVER (): nothing to compute
		default:
			// A group expression a window orders or partitions by
			// (OVER (ORDER BY YEAR(d)) with GROUP BY YEAR(d)): a hidden
			// group column holds it, read by evalWindowExprOnRow, which
			// had no table row to evaluate it on (every row was a peer).
			var aggs []*query.FunctionCall
			collectAggregatesFromExpr(ref.Expr, &aggs)
			if len(aggs) > 0 {
				continue // aggregates: addHiddenOrderByAggregates
			}
			if _, isWin := ref.Expr.(*query.WindowExpr); isWin {
				continue
			}
			dup := false
			for _, ci := range selectCols {
				if ci.originalExpr == ref.Expr {
					dup = true
					break
				}
			}
			if dup {
				continue
			}
			selectCols = append(selectCols, selectColInfo{
				name:           exprToSQL(ref.Expr),
				index:          -1,
				hasEmbeddedAgg: true,
				originalExpr:   ref.Expr,
			})
			added++
			continue
		}
		found, aliased := false, false
		for _, ci := range selectCols {
			if strings.EqualFold(ci.name, name) {
				if ci.aliasesOther(name) && sourceHas != nil && sourceHas(name) {
					aliased = true
					continue
				}
				found = true
				break
			}
		}
		if found {
			continue
		}
		if aliased {
			hidden := windowSourceColumnName(ref.Expr)
			dup := false
			for _, ci := range selectCols {
				if ci.name == hidden {
					dup = true
					break
				}
			}
			if !dup {
				selectCols = append(selectCols, selectColInfo{
					name:           hidden,
					index:          -1,
					hasEmbeddedAgg: true,
					originalExpr:   ref.Expr,
				})
				added++
			}
			continue
		}
		selectCols = append(selectCols, selectColInfo{
			name:           name,
			index:          -1,
			hasEmbeddedAgg: true,
			originalExpr:   ref.Expr,
		})
		added++
	}
	return selectCols, added
}

// windowSourceColumnName names the hidden group column holding a source
// column a window reads under a select alias of another expression
// (addHiddenWindowGroupColumns): the bare name, or table.column for a
// qualified one.
func windowSourceColumnName(ref query.Expression) string {
	switch e := ref.(type) {
	case *query.Identifier:
		return "\x00window:" + strings.ToLower(e.Name)
	case *query.QualifiedIdentifier:
		return "\x00window:" + strings.ToLower(e.Table) + "." + strings.ToLower(e.Column)
	}
	return ""
}

func addHiddenOrderByCols(orderBy []*query.OrderByExpr, selectCols []selectColInfo, table *TableDef) ([]selectColInfo, int) {
	if len(orderBy) == 0 || table == nil {
		return selectCols, 0
	}

	added := 0
	for obIdx, ob := range orderBy {
		switch expr := ob.Expr.(type) {
		case *query.Identifier:
			found := false
			for _, ci := range selectCols {
				if strings.EqualFold(ci.name, expr.Name) {
					found = true
					break
				}
			}
			if !found {
				colIdx := table.GetColumnIndex(expr.Name)
				if colIdx >= 0 {
					selectCols = append(selectCols, selectColInfo{
						name:  expr.Name,
						index: colIdx,
					})
					added++
				}
			}
		case *query.NumberLiteral:
			// Positional ORDER BY - always in selectCols
		default:
			// Expression - add as hidden column to be evaluated per-row
			// Use obIdx so applyOrderBy can match by ORDER BY position
			exprName := "__orderby_" + strconv.Itoa(obIdx)
			hidden := selectColInfo{
				name:       exprName,
				index:      -1, // Will be evaluated per row
				orderByKey: obIdx + 1,
			}
			// A window function in ORDER BY is computed with the SELECT
			// list's window columns; evaluated per row it was NULL and the
			// ORDER BY item was silently a no-op.
			if we, ok := expr.(*query.WindowExpr); ok {
				hidden.isWindow = true
				hidden.windowExpr = we
			} else {
				var ews []*query.WindowExpr
				query.CollectWindowExprs(expr, &ews)
				if len(ews) > 0 {
					hidden.originalExpr = expr
					hidden.embeddedWindows = ews
				}
			}
			selectCols = append(selectCols, hidden)
			added++
		}
	}
	return selectCols, added
}

// tryCountStarFastPath detects SELECT COUNT(*) FROM table and counts rows
// without decoding row data. Returns (cols, rows, true) if fast path used.
func stripHiddenCols(rows [][]interface{}, totalCols int, hiddenCount int) [][]interface{} {
	if hiddenCount <= 0 {
		return rows
	}
	visibleCount := totalCols - hiddenCount
	for i, row := range rows {
		if len(row) > visibleCount {
			rows[i] = row[:visibleCount]
		}
	}
	return rows
}

// sameAggregateCall reports whether select column sc computes the aggregate
// fc (of funcName over column colName, or over the expression aggExpr):
// same function, DISTINCT and FILTER, and the same argument - a column of
// the same table when fc names one, or the same expression. Matching by
// function and column name only made SUM(y.v <= x.v) and SUM(y.v >= x.v)
// (both "SUM(*)") one column, and SUM(x.v) and SUM(y.v) too.
func sameAggregateCall(sc selectColInfo, fc *query.FunctionCall, funcName, colName string, aggExpr query.Expression) bool {
	if !sc.isAggregate || !strings.EqualFold(sc.aggregateType, funcName) || sc.isDistinct != fc.Distinct ||
		!aggregateFiltersMatch(sc.aggregateFilter, fc.Filter) {
		return false
	}
	if aggExpr != nil || sc.aggregateExpr != nil {
		return aggExpr != nil && sc.aggregateExpr != nil && strings.EqualFold(exprToSQL(aggExpr), exprToSQL(sc.aggregateExpr))
	}
	if !strings.EqualFold(sc.aggregateCol, colName) {
		return false
	}
	if len(fc.Args) > 0 {
		if qi, ok := fc.Args[0].(*query.QualifiedIdentifier); ok && sc.tableName != "" && !strings.EqualFold(sc.tableName, qi.Table) {
			return false
		}
	}
	return true
}

func addHiddenHavingAggregates(having query.Expression, selectCols []selectColInfo, mainTableRef string) ([]selectColInfo, int) {
	if having == nil {
		return selectCols, 0
	}
	// Collect all aggregate function calls from HAVING
	var aggCalls []*query.FunctionCall
	collectAggregatesFromExpr(having, &aggCalls)

	added := 0
	for _, fc := range aggCalls {
		funcName := toUpperFast(fc.Name)
		colName := "*"
		aggTableName := mainTableRef
		var aggExpr query.Expression
		if len(fc.Args) > 0 {
			switch arg := fc.Args[0].(type) {
			case *query.Identifier:
				colName = arg.Name
			case *query.QualifiedIdentifier:
				colName = arg.Column
				aggTableName = arg.Table
			case *query.StarExpr:
			default:
				// An expression argument is named by its text, as in the
				// select list ("*" read as COUNT(*)'s star).
				colName = fmt.Sprintf("%v", arg)
				aggExpr = fc.Args[0]
			}
		}
		sep, sepOK := groupConcatSeparatorFromCall(fc)
		sepExpr := groupConcatSeparatorExpr(fc)
		// Check if this aggregate is already in selectCols
		found := false
		for _, sc := range selectCols {
			if sameAggregateCall(sc, fc, funcName, colName, aggExpr) {
				found = true
				break
			}
		}
		if !found {
			displayName := funcName + "(" + colName + ")"
			if fc.Distinct {
				displayName = funcName + "(DISTINCT " + colName + ")"
			}
			selectCols = append(selectCols, selectColInfo{
				name:             displayName,
				tableName:        aggTableName,
				index:            -1,
				isAggregate:      true,
				aggregateType:    funcName,
				aggregateCol:     colName,
				aggregateExpr:    aggExpr,
				aggregateArgs:    fc.Args,
				aggregateSep:     sep,
				aggregateSepOK:   sepOK,
				aggregateSepExpr: sepExpr,
				aggregateOrderBy: fc.OrderBy,
				aggregateFilter:  fc.Filter,
				isDistinct:       fc.Distinct,
			})
			added++
		}
	}
	return selectCols, added
}

func addHiddenOrderByAggregates(orderBy []*query.OrderByExpr, selectCols []selectColInfo, mainTableRef string) ([]selectColInfo, int) {
	if len(orderBy) == 0 {
		return selectCols, 0
	}
	var aggCalls []*query.FunctionCall
	for _, ob := range orderBy {
		collectAggregatesFromExpr(ob.Expr, &aggCalls)
	}
	added := 0
	for _, fc := range aggCalls {
		funcName := toUpperFast(fc.Name)
		colName := "*"
		aggTableName := mainTableRef
		var aggExpr query.Expression
		if len(fc.Args) > 0 {
			switch arg := fc.Args[0].(type) {
			case *query.Identifier:
				colName = arg.Name
			case *query.QualifiedIdentifier:
				colName = arg.Column
				aggTableName = arg.Table
			case *query.StarExpr:
			default:
				// An expression argument is named by its text, as in the
				// select list ("*" read as COUNT(*)'s star).
				colName = fmt.Sprintf("%v", arg)
				aggExpr = fc.Args[0]
			}
		}
		sep, sepOK := groupConcatSeparatorFromCall(fc)
		sepExpr := groupConcatSeparatorExpr(fc)
		// Check if this aggregate is already in selectCols
		found := false
		for _, sc := range selectCols {
			if sameAggregateCall(sc, fc, funcName, colName, aggExpr) {
				found = true
				break
			}
		}
		if !found {
			displayName := funcName + "(" + colName + ")"
			if fc.Distinct {
				displayName = funcName + "(DISTINCT " + colName + ")"
			}
			selectCols = append(selectCols, selectColInfo{
				name:             displayName,
				tableName:        aggTableName,
				index:            -1,
				isAggregate:      true,
				aggregateType:    funcName,
				aggregateCol:     colName,
				aggregateExpr:    aggExpr,
				aggregateArgs:    fc.Args,
				aggregateSep:     sep,
				aggregateSepOK:   sepOK,
				aggregateSepExpr: sepExpr,
				aggregateOrderBy: fc.OrderBy,
				aggregateFilter:  fc.Filter,
				isDistinct:       fc.Distinct,
			})
			added++
		}
	}
	return selectCols, added
}

// exprHasAggregate reports whether an expression contains an aggregate call.
func exprHasAggregate(expr query.Expression) bool {
	if expr == nil {
		return false
	}
	var aggs []*query.FunctionCall
	collectAggregatesFromExpr(expr, &aggs)
	return len(aggs) > 0
}

func collectAggregatesFromExpr(expr query.Expression, result *[]*query.FunctionCall) {
	if expr == nil {
		return
	}
	switch e := expr.(type) {
	case *query.FunctionCall:
		if isAggregateCall(e) {
			*result = append(*result, e)
		}
		for _, arg := range e.Args {
			collectAggregatesFromExpr(arg, result)
		}
		for _, ob := range e.OrderBy {
			if ob != nil {
				collectAggregatesFromExpr(ob.Expr, result)
			}
		}
		collectAggregatesFromExpr(e.Filter, result)
	case *query.BinaryExpr:
		collectAggregatesFromExpr(e.Left, result)
		collectAggregatesFromExpr(e.Right, result)
	case *query.UnaryExpr:
		collectAggregatesFromExpr(e.Expr, result)
	case *query.AliasExpr:
		collectAggregatesFromExpr(e.Expr, result)
	case *query.UserVarAssign:
		collectAggregatesFromExpr(e.Value, result)
	case *query.BetweenExpr:
		collectAggregatesFromExpr(e.Expr, result)
		collectAggregatesFromExpr(e.Lower, result)
		collectAggregatesFromExpr(e.Upper, result)
	case *query.RowExpr:
		for _, item := range e.Items {
			collectAggregatesFromExpr(item, result)
		}
	case *query.InExpr:
		collectAggregatesFromExpr(e.Expr, result)
		for _, v := range e.List {
			collectAggregatesFromExpr(v, result)
		}
		collectOuterAggregates(e.Subquery, result)
	case *query.SubqueryExpr:
		// Aggregates of this query inside the subquery
		// (catalog_outer_aggregate_nested.go).
		collectOuterAggregates(e.Query, result)
	case *query.ExistsExpr:
		collectOuterAggregates(e.Subquery, result)
	case *query.IsNullExpr:
		collectAggregatesFromExpr(e.Expr, result)
	case *query.CaseExpr:
		if e.Expr != nil {
			collectAggregatesFromExpr(e.Expr, result)
		}
		for _, w := range e.Whens {
			collectAggregatesFromExpr(w.Condition, result)
			collectAggregatesFromExpr(w.Result, result)
		}
		if e.Else != nil {
			collectAggregatesFromExpr(e.Else, result)
		}
	case *query.LikeExpr:
		collectAggregatesFromExpr(e.Expr, result)
		collectAggregatesFromExpr(e.Pattern, result)
	case *query.CastExpr:
		// CAST(SUM(hours) AS DECIMAL(10,2)) (Leantime's timesheet totals)
		// is an aggregate query; the SUM was evaluated as a scalar
		// function ("unknown function: SUM").
		collectAggregatesFromExpr(e.Expr, result)
	case *query.IntervalExpr:
		collectAggregatesFromExpr(e.Value, result)
	case *query.JSONPathExpr:
		collectAggregatesFromExpr(e.Column, result)
	case *query.JSONContainsExpr:
		collectAggregatesFromExpr(e.Column, result)
		collectAggregatesFromExpr(e.Value, result)
	}
}

func aggregateFiltersMatch(left, right query.Expression) bool {
	return strings.EqualFold(query.ExprToString(left), query.ExprToString(right))
}

// evaluateHaving evaluates HAVING for one group: row holds the group's
// result columns (selectCols, aggregates included), and on the
// single-table paths groupRow is one of the group's table rows (columns),
// so HAVING can name a grouped column the SELECT list leaves out
// (`SELECT COUNT(*) ... GROUP BY id HAVING id > 1`). The result row used
// to be evaluated with the table's columns, so such a name read the
// result value at the table column's position: the wrong value, or
// "Unknown column" past the end (Shlink's domain list).
func evaluateHaving(c *Catalog, row []interface{}, selectCols []selectColInfo, columns []ColumnDef, groupRow []interface{}, having query.Expression, args []interface{}) (bool, error) {
	if having == nil {
		return true, nil
	}

	// Aggregate calls are replaced by their values in row.
	havingExpr := resolveAggregateInExpr(having, selectCols, row)

	// Names resolve to result columns (SELECT aliases) first, then to the
	// group's table row.
	evalCols := make([]ColumnDef, len(selectCols), len(selectCols)+len(columns))
	for i, sc := range selectCols {
		evalCols[i] = ColumnDef{Name: sc.name}
		if sc.tableName != "" {
			evalCols[i].sourceTbl = sc.tableName
		}
	}
	evalRow := row
	if groupRow != nil && len(columns) > 0 {
		evalRow = make([]interface{}, 0, len(row)+len(columns))
		evalRow = append(evalRow, row...)
		for len(evalRow) < len(selectCols) {
			evalRow = append(evalRow, nil)
		}
		evalRow = append(evalRow, groupRow...)
		for len(evalRow) < len(selectCols)+len(columns) {
			evalRow = append(evalRow, nil)
		}
		evalCols = append(evalCols, columns...)
	}

	result, err := evaluateExpression(c, evalRow, evalCols, havingExpr, args)
	if err != nil {
		return false, err
	}

	if result == nil {
		return false, nil
	}

	switch v := result.(type) {
	case bool:
		return v, nil
	case int, int64, float64:
		switch n := v.(type) {
		case int:
			return n != 0, nil
		case int64:
			return n != 0, nil
		case float64:
			return n != 0, nil
		}
	}
	return true, nil
}

// aggregateLiteral is an aggregate's result substituted into its select
// expression; a float keeps the call (NumberLiteral.Source) so DECIMAL
// arguments keep their scale in text (CONCAT(MAX(price)) is '10.00').
func aggregateLiteral(call *query.FunctionCall, v interface{}) query.Expression {
	if name := toUpperFast(call.Name); name == "JSON_ARRAYAGG" || name == "JSON_OBJECTAGG" {
		// A JSON aggregate's result stays JSON-typed, so the JSON function
		// around it embeds it as a document: JSON_OBJECT('k',
		// JSON_ARRAYAGG(n)) is {"k": [1, 2]}, not {"k": "[1, 2]"}.
		if text, ok := v.(string); ok {
			return &query.CastExpr{Expr: &query.StringLiteral{Value: text}, DataType: query.TokenJSON, TypeName: "JSON", Length: -1, Scale: -1, KeepJSON: true}
		}
	}
	lit := valueToLiteral(v)
	switch l := lit.(type) {
	case *query.NumberLiteral:
		l.Source = call
	case *query.StringLiteral:
		l.Source = call
	}
	return lit
}

func resolveAggregateInExpr(expr query.Expression, selectCols []selectColInfo, row []interface{}) query.Expression {
	if expr == nil {
		return nil
	}

	switch e := expr.(type) {
	case *query.BinaryExpr:
		return &query.BinaryExpr{
			Left:     resolveAggregateInExpr(e.Left, selectCols, row),
			Operator: e.Operator,
			Right:    resolveAggregateInExpr(e.Right, selectCols, row),
		}
	case *query.FunctionCall:
		// Check if this is an aggregate function
		funcName := toUpperFast(e.Name)
		if isAggregateCall(e) {
			// Find the column name for this aggregate
			colName := "*"
			hasExprArg := false
			if len(e.Args) > 0 {
				if ident, ok := e.Args[0].(*query.Identifier); ok {
					colName = ident.Name
				} else if qi, ok := e.Args[0].(*query.QualifiedIdentifier); ok {
					colName = qi.Column
				} else if _, ok := e.Args[0].(*query.StarExpr); ok {
					colName = "*"
				} else {
					// Expression argument like SUM(quantity * price)
					colName = fmt.Sprintf("%v", e.Args[0])
					hasExprArg = true
				}
			}
			aggSignature := funcName + "(" + colName + ")"
			isDistinct := e.Distinct
			if isDistinct {
				aggSignature = funcName + "(DISTINCT " + colName + ")"
			}

			// Find the index in selectCols - match by aggregate type/col or by name/alias
			exprCandidate, exprCandidates := -1, 0
			for i, sc := range selectCols {
				if !sc.isAggregate || i >= len(row) {
					continue
				}
				// Match by aggregate function signature
				scSignature := sc.aggregateType + "(" + sc.aggregateCol + ")"
				if sc.isDistinct {
					scSignature = sc.aggregateType + "(DISTINCT " + sc.aggregateCol + ")"
				}
				if !hasExprArg && aggregateFiltersMatch(sc.aggregateFilter, e.Filter) && (strings.EqualFold(aggSignature, scSignature) || sc.name == aggSignature) &&
					sameAggregateCall(sc, e, funcName, colName, nil) {
					return aggregateLiteral(e, row[i])
				}
				// An expression argument matches the aggregate of the same
				// expression: SUM(y.v <= x.v) and SUM(y.v >= x.v) are two
				// columns (the first of the type was taken for both, so a
				// HAVING testing both tested the first twice).
				if hasExprArg && sc.aggregateExpr != nil && strings.EqualFold(funcName, sc.aggregateType) &&
					sc.isDistinct == isDistinct && aggregateFiltersMatch(sc.aggregateFilter, e.Filter) {
					if strings.EqualFold(exprToSQL(sc.aggregateExpr), exprToSQL(e.Args[0])) {
						return aggregateLiteral(e, row[i])
					}
					exprCandidate, exprCandidates = i, exprCandidates+1
				}
			}
			if exprCandidates == 1 {
				// The only aggregate of its kind over an expression: the
				// texts may differ only in form (qualification, spacing).
				return aggregateLiteral(e, row[exprCandidate])
			}
			return e
		}
		// A function around aggregates (HAVING ABS(SUM(x)) > 3,
		// JSON_LENGTH(JSON_ARRAYAGG(s)) > 1): its aggregate arguments are
		// resolved too; they were left as calls, which failed with
		// "FUNCTION sum does not exist".
		var newArgs []query.Expression
		for i, arg := range e.Args {
			r := arg
			if exprHasAggregate(arg) {
				r = resolveAggregateInExpr(arg, selectCols, row)
			}
			if r != arg && newArgs == nil {
				newArgs = append(make([]query.Expression, 0, len(e.Args)), e.Args[:i]...)
			}
			if newArgs != nil {
				newArgs = append(newArgs, r)
			}
		}
		if newArgs != nil {
			call := *e
			call.Args = newArgs
			return &call
		}
		return e
	case *query.Identifier:
		// Try to find identifier in selectCols (works for both aggregate aliases and regular columns)
		for i, sc := range selectCols {
			if strings.EqualFold(sc.name, e.Name) && i < len(row) {
				return valueToLiteral(row[i])
			}
		}
		return e
	case *query.UnaryExpr:
		return &query.UnaryExpr{
			Operator: e.Operator,
			Expr:     resolveAggregateInExpr(e.Expr, selectCols, row),
		}
	case *query.BetweenExpr:
		return &query.BetweenExpr{
			Expr:  resolveAggregateInExpr(e.Expr, selectCols, row),
			Lower: resolveAggregateInExpr(e.Lower, selectCols, row),
			Upper: resolveAggregateInExpr(e.Upper, selectCols, row),
			Not:   e.Not,
		}
	case *query.RowExpr:
		return query.MapRow(e, func(x query.Expression) query.Expression {
			return resolveAggregateInExpr(x, selectCols, row)
		})
	case *query.SubqueryExpr:
		if q := resolveOuterAggregatesIn(e.Query, selectCols, row); q != e.Query {
			return &query.SubqueryExpr{Query: q}
		}
		return e
	case *query.ExistsExpr:
		if q := resolveOuterAggregatesIn(e.Subquery, selectCols, row); q != e.Subquery {
			return &query.ExistsExpr{Subquery: q, Not: e.Not}
		}
		return e
	case *query.InExpr:
		resolved := &query.InExpr{
			Expr:     resolveAggregateInExpr(e.Expr, selectCols, row),
			Not:      e.Not,
			Subquery: resolveOuterAggregatesIn(e.Subquery, selectCols, row),
			Compare:  e.Compare,
			All:      e.All,
		}
		if len(e.List) > 0 {
			resolved.List = make([]query.Expression, len(e.List))
			for i, v := range e.List {
				resolved.List[i] = resolveAggregateInExpr(v, selectCols, row)
			}
		}
		return resolved
	case *query.CaseExpr:
		resolved := &query.CaseExpr{}
		if e.Expr != nil {
			resolved.Expr = resolveAggregateInExpr(e.Expr, selectCols, row)
		}
		for _, w := range e.Whens {
			resolved.Whens = append(resolved.Whens, &query.WhenClause{
				Condition: resolveAggregateInExpr(w.Condition, selectCols, row),
				Result:    resolveAggregateInExpr(w.Result, selectCols, row),
			})
		}
		if e.Else != nil {
			resolved.Else = resolveAggregateInExpr(e.Else, selectCols, row)
		}
		return resolved
	case *query.IsNullExpr:
		return &query.IsNullExpr{
			Expr: resolveAggregateInExpr(e.Expr, selectCols, row),
			Not:  e.Not,
		}
	case *query.UserVarAssign:
		return &query.UserVarAssign{Name: e.Name, Value: resolveAggregateInExpr(e.Value, selectCols, row), Store: e.Store}
	case *query.CastExpr:
		cast := *e // ORDER BY / HAVING CAST(SUM(x) AS SIGNED)
		cast.Expr = resolveAggregateInExpr(e.Expr, selectCols, row)
		return &cast
	default:
		return e
	}
}

func replaceAggregatesInExpr(expr query.Expression, aggResults map[*query.FunctionCall]interface{}) query.Expression {
	if expr == nil {
		return nil
	}
	switch e := expr.(type) {
	case *query.FunctionCall:
		if val, ok := aggResults[e]; ok {
			return aggregateLiteral(e, val)
		}
		// Recurse into function arguments (for COALESCE(SUM(x), 0) etc.)
		newArgs := make([]query.Expression, len(e.Args))
		changed := false
		for i, arg := range e.Args {
			newArgs[i] = replaceAggregatesInExpr(arg, aggResults)
			if newArgs[i] != arg {
				changed = true
			}
		}
		newOrderBy := make([]*query.OrderByExpr, len(e.OrderBy))
		for i, ob := range e.OrderBy {
			if ob == nil {
				continue
			}
			copied := *ob
			copied.Expr = replaceAggregatesInExpr(ob.Expr, aggResults)
			if copied.Expr != ob.Expr {
				changed = true
			}
			newOrderBy[i] = &copied
		}
		newFilter := replaceAggregatesInExpr(e.Filter, aggResults)
		if newFilter != e.Filter {
			changed = true
		}
		if changed {
			return &query.FunctionCall{
				Name:     e.Name,
				Args:     newArgs,
				Distinct: e.Distinct,
				OrderBy:  newOrderBy,
				Filter:   newFilter,
			}
		}
		return e
	case *query.CaseExpr:
		newCase := &query.CaseExpr{}
		if e.Expr != nil {
			newCase.Expr = replaceAggregatesInExpr(e.Expr, aggResults)
		}
		for _, w := range e.Whens {
			newCase.Whens = append(newCase.Whens, &query.WhenClause{
				Condition: replaceAggregatesInExpr(w.Condition, aggResults),
				Result:    replaceAggregatesInExpr(w.Result, aggResults),
			})
		}
		if e.Else != nil {
			newCase.Else = replaceAggregatesInExpr(e.Else, aggResults)
		}
		return newCase
	case *query.BinaryExpr:
		return &query.BinaryExpr{
			Left:     replaceAggregatesInExpr(e.Left, aggResults),
			Operator: e.Operator,
			Right:    replaceAggregatesInExpr(e.Right, aggResults),
		}
	case *query.UnaryExpr:
		return &query.UnaryExpr{
			Operator: e.Operator,
			Expr:     replaceAggregatesInExpr(e.Expr, aggResults),
		}
	case *query.AliasExpr:
		return &query.AliasExpr{
			Expr:  replaceAggregatesInExpr(e.Expr, aggResults),
			Alias: e.Alias,
		}
	case *query.UserVarAssign:
		return &query.UserVarAssign{Name: e.Name, Value: replaceAggregatesInExpr(e.Value, aggResults), Store: e.Store}
	// Predicates over aggregates (COUNT(*) BETWEEN 2 AND 6, SUM(x) IS NULL,
	// COUNT(*) IN (1, 2), MAX(s) LIKE 'a%') failed with "invalid use of
	// star expression": the aggregate inside them was evaluated per row.
	case *query.BetweenExpr:
		return &query.BetweenExpr{Expr: replaceAggregatesInExpr(e.Expr, aggResults),
			Lower: replaceAggregatesInExpr(e.Lower, aggResults), Upper: replaceAggregatesInExpr(e.Upper, aggResults), Not: e.Not}
	case *query.IsNullExpr:
		return &query.IsNullExpr{Expr: replaceAggregatesInExpr(e.Expr, aggResults), Not: e.Not}
	case *query.LikeExpr:
		return &query.LikeExpr{Expr: replaceAggregatesInExpr(e.Expr, aggResults),
			Pattern: replaceAggregatesInExpr(e.Pattern, aggResults), Not: e.Not, Escape: e.Escape}
	case *query.InExpr:
		cp := *e
		cp.Expr = replaceAggregatesInExpr(e.Expr, aggResults)
		cp.List = make([]query.Expression, len(e.List))
		for i, item := range e.List {
			cp.List[i] = replaceAggregatesInExpr(item, aggResults)
		}
		cp.Subquery = replaceOuterAggregates(e.Subquery, aggResults)
		return &cp
	case *query.SubqueryExpr:
		if q := replaceOuterAggregates(e.Query, aggResults); q != e.Query {
			cp := *e
			cp.Query = q
			return &cp
		}
		return e
	case *query.ExistsExpr:
		if q := replaceOuterAggregates(e.Subquery, aggResults); q != e.Subquery {
			cp := *e
			cp.Subquery = q
			return &cp
		}
		return e
	case *query.CastExpr:
		cp := *e
		cp.Expr = replaceAggregatesInExpr(e.Expr, aggResults)
		return &cp
	case *query.RowExpr:
		return query.MapRow(e, func(x query.Expression) query.Expression { return replaceAggregatesInExpr(x, aggResults) })
	default:
		return e
	}
}

// MIN and MAX of a case-insensitive argument compare folded values and
// return the value found, as MySQL does: MAX(name) over 'apple' and
// 'Banana' is 'Banana', where a byte-wise comparison gave 'apple'.

// minMaxCompare is compareValues, on values folded by fold.
func minMaxCompare(fold foldKind, a, b interface{}) int {
	if fold.on() {
		return compareValues(fold.fold(a), fold.fold(b))
	}
	return compareValues(a, b)
}

// minMaxFolded reduces values to their MIN or MAX under fold.
func minMaxFolded(fn string, values []interface{}, fold foldKind) interface{} {
	var best interface{}
	for _, v := range values {
		if v == nil {
			continue
		}
		cmp := 0
		if best != nil {
			cmp = minMaxCompare(fold, v, best)
		}
		if best == nil || (fn == "MIN" && cmp < 0) || (fn == "MAX" && cmp > 0) {
			best = v
		}
	}
	return best
}

// firstQuiet is quiet's first element, or nil.
func firstQuiet(quiet []*quietArg) *quietArg {
	if len(quiet) == 0 {
		return nil
	}
	return quiet[0]
}

// approxAggregateArg reports a SUM/AVG whose argument is a DOUBLE over
// columns (sumAccumulator.approx).
func (c *Catalog) approxAggregateArg(fc *query.FunctionCall, columns []ColumnDef) bool {
	if fc == nil || len(fc.Args) == 0 {
		return false
	}
	switch strings.ToUpper(fc.Name) {
	case "SUM", "AVG", "BIT_AND", "BIT_OR", "BIT_XOR":
		return query.ApproximateExpr(fc.Args[0], &EvalContext{Catalog: c, Columns: columns})
	}
	return false
}

// argFolds is the fold fc's first argument compares under over columns.
func (c *Catalog) argFolds(fc *query.FunctionCall, columns []ColumnDef) foldKind {
	if fc == nil || len(fc.Args) == 0 || !c.foldingCollations.Load() {
		return foldNone
	}
	_, folds := (&EvalContext{Catalog: c, Columns: columns}).operandCollation(fc.Args[0])
	return folds
}

// withMinMaxFold marks a MIN/MAX or GROUP_CONCAT(DISTINCT) aggregate
// column folding when its argument has a case-insensitive collation
// (computeAggregateValue): GROUP_CONCAT(DISTINCT s) lists 'A' and 'a'
// once, keeping the first met.
func (c *Catalog) withMinMaxFold(ci selectColInfo, columns []ColumnDef) selectColInfo {
	switch ci.aggregateType {
	case "BIT_AND", "BIT_OR", "BIT_XOR":
		// A DOUBLE argument rounds half to even (computeStdevVarApprox).
		expr := ci.aggregateExpr
		if expr == nil && ci.aggregateCol != "" && ci.aggregateCol != "*" {
			expr = &query.Identifier{Name: ci.aggregateCol}
		}
		ci.approxArg = expr != nil && query.ApproximateExpr(expr, &EvalContext{Catalog: c, Columns: columns})
		ci.bitBytes, ci.bitBinary = c.binaryBitAggregateLen(expr, columns)
		return ci
	}
	if ci.aggregateType == "SUM" || ci.aggregateType == "AVG" {
		// A DOUBLE argument sums in floats (sumAccumulator.approx).
		expr := ci.aggregateExpr
		if expr == nil && ci.aggregateCol != "" && ci.aggregateCol != "*" {
			expr = &query.Identifier{Name: ci.aggregateCol}
		}
		ci.approxArg = expr != nil && query.ApproximateExpr(expr, &EvalContext{Catalog: c, Columns: columns})
		ci.argScale, ci.argScaleOK = c.aggregateArgScale(expr, columns)
		if expr != nil {
			ci.quietArg = c.quietAggregateArg(expr, columns)
		}
		return ci
	}
	groupConcatDistinct := ci.aggregateType == "GROUP_CONCAT" && ci.isDistinct
	if (ci.aggregateType != "MIN" && ci.aggregateType != "MAX" && !groupConcatDistinct) || !c.foldingCollations.Load() {
		return ci
	}
	if groupConcatDistinct && len(ci.aggregateArgs) > 0 {
		_, ci.folds = (&EvalContext{Catalog: c, Columns: columns}).operandCollation(ci.aggregateArgs[0])
		return ci
	}
	expr := ci.aggregateExpr
	if expr == nil && ci.aggregateCol != "" && ci.aggregateCol != "*" {
		expr = &query.Identifier{Name: ci.aggregateCol}
	}
	if expr != nil {
		_, ci.folds = (&EvalContext{Catalog: c, Columns: columns}).operandCollation(expr)
	}
	return ci
}

// computeBitAggregate is MySQL's BIT_AND, BIT_OR and BIT_XOR: the values
// (NULLs skipped, strings by their leading number) as unsigned 64-bit
// integers; with no value BIT_AND is all ones and the others 0.
func computeBitAggregate(values []interface{}, funcName string) interface{} {
	var acc uint64
	if funcName == "BIT_AND" {
		acc = math.MaxUint64
	}
	for _, v := range values {
		if v == nil {
			continue
		}
		// Integers exactly (a float64 holds 53 bits): bitOperand. Text
		// is its leading integer there, as in MySQL (BIT_XOR('2.5') is 2).
		switch x := v.(type) {
		case string:
		case StringBox:
			v = x.String()
		case []byte:
			v = string(x)
		default:
			v = quietArithmeticOperand(v)
		}
		u, ok := bitOperand(v)
		if !ok {
			continue
		}
		switch funcName {
		case "BIT_AND":
			acc &= u
		case "BIT_OR":
			acc |= u
		default:
			acc ^= u
		}
	}
	if acc <= math.MaxInt64 {
		return int64(acc)
	}
	return acc
}

// roundToDeclScale is v rounded half away from zero to scale decimals,
// as a DECIMAL(p,scale) field stores it (sumAccumulator.roundArg); v
// itself when it has no more decimals or is no decimal number.
func roundToDeclScale(v interface{}, scale int) interface{} {
	switch x := v.(type) {
	case float64:
		if d, ok := decimalPlaces(x); ok && d <= scale {
			return v
		}
		return query.RoundFloatDecimal(x, scale)
	case query.Decimal:
		// A Decimal's text is canonical: its fraction digits are its
		// scale, and it has more digits than a float64 holds, so one
		// already at the scale is its own rounding (ExactFraction would
		// give the same text back).
		if n, ok := decimalTextScale(x); ok && n <= scale {
			if digits, _ := query.SignificantDigits(string(x)); digits > 15 {
				return v
			}
		}
		return query.ExactFraction(query.RoundRat(x.Rat(), scale))
	}
	return v
}

// branchFieldText is the text of an IF/CASE/IFNULL/COALESCE value whose
// branches are all exact numbers, as GROUP_CONCAT reads it: MySQL stores
// its argument in a field of the expression's type, a DECIMAL of the
// widest branch's scale, so GROUP_CONCAT(IF(a, 0, 2.5)) writes 0.0 where
// CONCAT writes the branch's own 0.
func branchFieldText(e query.Expression, v interface{}, ev *EvalContext) (string, bool) {
	switch x := e.(type) {
	case *query.CaseExpr:
	case *query.FunctionCall:
		switch strings.ToUpper(x.Name) {
		case "IF", "IFNULL", "COALESCE":
		default:
			return "", false
		}
	default:
		return "", false
	}
	scale, ok := query.DecimalScale(e, ev)
	if !ok {
		scale = query.WidestBranchScale(e, ev)
	}
	if scale <= 0 {
		return "", false
	}
	switch n := v.(type) {
	case int64:
		return query.FormatDecimalText(strconv.FormatInt(n, 10), scale)
	case float64:
		return query.DecimalFloatText(n, scale)
	case query.Decimal:
		r := query.RoundRat(n.Rat(), scale)
		return r.FloatString(scale), true
	}
	return "", false
}
