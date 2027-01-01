package catalog

import (
	"context"
	"errors"
	"fmt"
	"hash/maphash"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/fdw"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// tableOffset tracks column offsets for each table in a JOIN
type tableOffset struct {
	name   string
	offset int
	count  int
}

// Select executes a SELECT statement and returns column names and matching rows.
func (cat *Catalog) Select(stmt *query.SelectStmt, args []interface{}) ([]string, [][]interface{}, error) {
	cols, rows, err := cat.selectHoldingLock(stmt, args)
	// Rows a join spooled for a bound sink go to it now, without the lock
	// (catalog_join_stream.go).
	return cols, rows, cat.replayRowSpool(stmt, err)
}

func (cat *Catalog) selectHoldingLock(stmt *query.SelectStmt, args []interface{}) ([]string, [][]interface{}, error) {
	defer cat.bindSelectSubqueryCache(stmt)()
	defer cat.lockForSelect(stmt, isForUpdate(stmt))()
	if cat.prepareProbeRefused(stmt) { // catalog_prepare_bind.go
		return nil, nil, ErrPrepareProbeSourceChanged
	}

	// Check if this query can be cached. Load the pointer atomically: Close()
	// may disable the cache while this query is in flight (the proven data
	// race between DisableQueryCache and in-flight statements).
	// Never read from or populate the global query cache during an active
	// transaction: uncommitted buffered writes must neither be hidden by stale
	// cached rows nor leak into the shared cache for other sessions.
	qc := cat.queryCache.Load()
	if qc != nil && !cat.isCurrentTxnActive() && query.IsCacheableQuery(stmt) {
		// Generate cache key from query and args using the same logic as cache.Cache
		sql := query.QueryToSQL(stmt)

		// A key containing unserializable expression nodes must not be cached:
		// distinct predicates could collide on the same key.
		if query.ContainsUncacheableExpr(sql) {
			return cat.selectLockedInternal(stmt, args, true)
		}

		// Resolve view references to their base tables so writes to those
		// tables invalidate the cached result. Unresolvable dependencies
		// (materialized views, foreign tables) make the query uncacheable.
		tables, cacheable := cat.resolveCacheTableDeps(query.ExtractTablesFromQuery(stmt))
		if !cacheable {
			return cat.selectLockedInternal(stmt, args, true)
		}

		// Try to get from cache
		if entry, found := qc.Get(sql, args); found {
			return entry.Columns, entry.Rows, nil
		}

		// The scan below may release cat.mu, so a concurrent write can commit
		// and invalidate the cache mid-query. Capture the invalidation epoch
		// now and skip Set if it moved, so stale rows are not re-inserted
		// after the invalidation.
		epoch := cat.cacheEpoch.Load()

		// Execute query (outermost path may release lock during scan)
		columns, rows, err := cat.selectLockedInternal(stmt, args, true)
		if err != nil {
			return nil, nil, err
		}

		// Store in cache unless an invalidation raced with the scan
		if cat.cacheEpoch.Load() == epoch {
			qc.Set(sql, args, columns, rows, tables)
		}

		return columns, rows, nil
	}

	return cat.selectLockedInternal(stmt, args, true)
}

// isForUpdate reports a SELECT ... FOR UPDATE or FOR SHARE statement
// (see forUpdateMu): both lock and record the rows they read.
func isForUpdate(stmt *query.SelectStmt) bool {
	return isLockingRead(stmt)
}

// isLockingRead reports SELECT ... FOR UPDATE / FOR SHARE (LOCK IN SHARE
// MODE).
func isLockingRead(stmt *query.SelectStmt) bool {
	return stmt != nil && stmt.Locking != nil && (stmt.Locking.Mode == "UPDATE" || stmt.Locking.Mode == "SHARE")
}

// SetRLSContext sets the context used for RLS user/role extraction in SELECT queries.
//
// The write is synchronized with cat.mu so it cannot race the readers of the
// shared rlsCtx field. SelectWithContext already takes this lock for the same
// reason; this setter did not, so a concurrent SetRLSContext/SELECT pair was a
// genuine data race (proven under -race by the probe in
// setrlscontext_race_probe_test.go).
//
// The value is deliberately PERSISTENT rather than scoped. This is a setter,
// not a scope: callers rely on the context applying to subsequent SELECTs
// until they replace it. Saving and restoring the previous value on return
// would restore it before any query could observe it, turning this into a
// no-op. To scope a context to one statement, use SelectWithContext.
func (cat *Catalog) SetRLSContext(ctx context.Context) {
	cat.defaultRLSCtx.Store(&rlsCtxBox{ctx: ctx})
}

// SelectWithContext runs a SELECT with the per-query context used for row-level
// security user/role extraction. The RLS context is bound per-goroutine via
// bindRLSCtx so concurrent RLS SELECTs run in parallel under cat.mu.RLock()
// with zero cross-user identity leakage.
func (cat *Catalog) SelectWithContext(ctx context.Context, stmt *query.SelectStmt, args []interface{}) ([]string, [][]interface{}, error) {
	defer cat.bindSelectSubqueryCache(stmt)()
	defer cat.bindRLSCtx(ctx)()
	defer cat.lockForSelect(stmt, isForUpdate(stmt))()
	if cat.prepareProbeRefused(stmt) { // catalog_prepare_bind.go
		return nil, nil, ErrPrepareProbeSourceChanged
	}
	return cat.selectLockedInternal(stmt, args, true)
}

func (c *Catalog) executeScalarSelect(stmt *query.SelectStmt, args []interface{}) ([]string, [][]interface{}, error) {
	// SELECT without FROM - evaluate each expression
	var returnColumns []string
	var rows [][]interface{}

	// Handle each column in the SELECT clause
	if len(stmt.Columns) == 0 {
		return nil, nil, errors.New("no columns specified")
	}

	// Check if this is a simple expression or contains aggregates/window functions
	hasAggregate := false
	hasWindowFunc := false

	for _, col := range stmt.Columns {
		actual := col
		if ae, ok := col.(*query.AliasExpr); ok {
			actual = ae.Expr
		}
		if fc, ok := actual.(*query.FunctionCall); ok {
			if isAggregateCall(fc) {
				hasAggregate = true
			}
		}
		if _, ok := actual.(*query.WindowExpr); ok {
			hasWindowFunc = true
		} else if !hasWindowFunc {
			// A window inside an expression (CONCAT(ROW_NUMBER() OVER (),
			// 1)) also needs the one-row DUAL path; evaluated as a scalar
			// it was NULL.
			var ews []*query.WindowExpr
			query.CollectWindowExprs(actual, &ews)
			hasWindowFunc = len(ews) > 0
		}
	}

	if !hasAggregate {
		for _, col := range stmt.Columns {
			if exprHasAggregate(col) {
				hasAggregate = true
				break
			}
		}
	}
	if hasAggregate || hasWindowFunc || stmt.Having != nil || len(stmt.GroupBy) > 0 {
		// Aggregates, windows and grouping without FROM run over one row,
		// as MySQL's implicit DUAL: SELECT 'x', COUNT(*) + 1, MAX(0) works,
		// and constant items keep their values.
		return c.selectLockedInternal(selectOverDual(stmt), args, false)
	}

	// Check WHERE clause (e.g., SELECT 1 WHERE 1 = 1)
	if stmt.Where != nil {
		matched, err := evaluateWhere(c, nil, nil, stmt.Where, args)
		if err != nil {
			return nil, nil, err
		}
		if !matched {
			// WHERE is false — return empty result with column names
			for i, col := range stmt.Columns {
				colName := "column_" + strconv.Itoa(i)
				if ae, ok := col.(*query.AliasExpr); ok {
					colName = ae.Alias
				} else if ident, ok := col.(*query.Identifier); ok {
					colName = ident.Name
				} else if fc, ok := col.(*query.FunctionCall); ok {
					colName = fc.Name
				} else if emptyStringItem(col) {
					colName = "" // SELECT '' names its column '', as MySQL does
				}
				returnColumns = append(returnColumns, colName)
			}
			return returnColumns, nil, nil
		}
	}

	// Simple scalar expression - evaluate each column expression once
	row := make([]interface{}, len(stmt.Columns))
	for i, col := range stmt.Columns {
		val, err := evaluateExpression(c, nil, nil, col, args)
		if err != nil {
			return nil, nil, err
		}

		// Build column name
		colName := "column_" + strconv.Itoa(i)
		if ae, ok := col.(*query.AliasExpr); ok {
			colName = ae.Alias
		} else if ident, ok := col.(*query.Identifier); ok {
			colName = ident.Name
		} else if fc, ok := col.(*query.FunctionCall); ok {
			colName = fc.Name
		} else if emptyStringItem(col) {
			colName = "" // SELECT '' names its column '', as MySQL does
		}
		returnColumns = append(returnColumns, colName)
		row[i] = val
	}

	rows = append(rows, row)

	// Handle DISTINCT
	if stmt.Distinct {
		rows = c.applyDistinct(rows)
	}

	// Handle LIMIT
	if stmt.Limit != nil {
		limitVal, err := evaluateExpression(c, nil, nil, stmt.Limit, args)
		if err == nil {
			if limit, ok := toInt(limitVal); ok && limit >= 0 && int(limit) <= len(rows) {
				rows = rows[:limit]
			}
		}
	}

	// Handle OFFSET (mirrors applyOffsetLimit: every other SELECT path —
	// the main, fast, and retained shared helpers — applies OFFSET; the
	// FROM-less path silently ignored it).
	if stmt.Offset != nil {
		offsetVal, err := evaluateExpression(c, nil, nil, stmt.Offset, args)
		if err == nil {
			if off, ok := toInt(offsetVal); ok && off > 0 {
				if int(off) < len(rows) {
					rows = rows[off:]
				} else {
					rows = nil
				}
			}
		}
	}

	return returnColumns, rows, nil
}

func firstArg(fc *query.FunctionCall) query.Expression {
	if len(fc.Args) == 0 {
		return nil
	}
	return fc.Args[0]
}

// selectOverDual returns a copy of a FROM-less SELECT that reads a one-row
// derived table instead.
func selectOverDual(stmt *query.SelectStmt) *query.SelectStmt {
	cp := *stmt
	cp.From = &query.TableRef{Name: "__dual", Alias: "__dual", Subquery: &query.SelectStmt{
		Columns: []query.Expression{&query.AliasExpr{Expr: &query.NumberLiteral{Value: 1, Raw: "1"}, Alias: "__dual"}},
	}}
	return &cp
}

// loadMainTableRows resolves the main FROM table reference to column definitions
// and row data, checking CTE results and B-tree scans.
//
//lint:ignore U1000 retained for older planner entry points and coverage fixtures.
func (c *Catalog) loadMainTableRows(from *query.TableRef) ([]ColumnDef, [][]interface{}, error) {
	return c.loadMainTableRowsWithFDWOptions(from, fdw.ScanOptions{})
}

func (c *Catalog) loadMainTableRowsWithFDWOptions(from *query.TableRef, scanOptions fdw.ScanOptions) ([]ColumnDef, [][]interface{}, error) {
	return c.loadMainTableRowsFiltered(from, scanOptions, nil, nil)
}

// loadMainTableRowsFiltered reads the main FROM table's live rows (RLS
// applied) that cond keeps (all for nil; joinTableFilters), one row at a
// time: rows cond drops are never held.
func (c *Catalog) loadMainTableRowsFiltered(from *query.TableRef, scanOptions fdw.ScanOptions, cond query.Expression, args []interface{}) ([]ColumnDef, [][]interface{}, error) {
	// Check if main table is a CTE result (per-query overlay first)
	if cteRes, ok := c.lookupCTEResult(from.Name); ok {
		mainTableCols := columnsWithCollations(cteRes.columns, cteRes.collations)
		intermediateRows := make([][]interface{}, len(cteRes.rows))
		copy(intermediateRows, cteRes.rows)
		return mainTableCols, intermediateRows, nil
	}
	var rows [][]interface{}
	cols, err := c.scanMainTableRows(from, scanOptions, cond, args, 0, func(batch [][]interface{}) error {
		rows = batch
		return nil
	})
	return cols, rows, err
}

// scanMainTableRows passes the main FROM table's live rows (RLS applied,
// screened by cond) to emit batch rows at a time (batch 0: all at once),
// in key order with the transaction's version of a row in its place and
// the rows it inserted last. Rows are copied out of the scan's blocks when
// cond drops some of them.
func (c *Catalog) scanMainTableRows(from *query.TableRef, scanOptions fdw.ScanOptions, cond query.Expression, args []interface{}, batch int, emit func([][]interface{}) error) ([]ColumnDef, error) {

	// Get the main table
	mainTable, err := c.getTableLocked(from.Name)
	if err != nil {
		return nil, fmt.Errorf("table '%s' not found: %w", from.Name, err)
	}
	c.selectScans.Add(1)

	// Get trees for scanning (pruning provably irrelevant partitions when partitioned)
	trees, err := c.getTableTreesForWhere(mainTable, refAlias(from), cond, args, scanOptions)
	if err != nil {
		return mainTable.Columns, fmt.Errorf("select: failed to get scan trees for table %s: %w", mainTable.Name, err)
	}

	filter := c.mainTableRowFilter(mainTable, refAlias(from), cond, args)
	keep := bothFilters(c.rlsRowCheck(mainTable), filter)
	// Read-your-writes: the transaction's version of a row replaces the
	// table's in place; rows it inserted follow the table's, in key order.
	var pending *pendingTreeWrites
	if ts := c.getCurrentTxn(); ts != nil {
		pending = ts.getPendingWriteMap()[mainTable.Name]
	}
	handled := map[string]bool{}
	cc := c.newCancelCheck()
	var rows [][]interface{}
	take := func(row []interface{}, detach bool) error {
		if keep != nil {
			ok, err := keep(row)
			if err != nil || !ok {
				return err
			}
		}
		if detach {
			// Kept values must not hold the scan's 16 KiB blocks: a
			// selective condition would keep every block alive.
			row = detachRow(row, nil)
		}
		rows = append(rows, row)
		if batch > 0 && len(rows) >= batch {
			err := emit(rows)
			rows = nil
			return err
		}
		return nil
	}
	takePending := func(pw PendingWrite) error {
		rowData, _, ok, err := decodeLiveRowFull(pw.Value, len(mainTable.Columns))
		if err != nil {
			return fmt.Errorf("select: failed to decode pending row in table %s: %w", mainTable.Name, err)
		}
		if !ok {
			return nil
		}
		return take(rowData, false)
	}
	for _, tree := range trees {
		mainIter, err := tree.Scan(nil, nil)
		if err != nil {
			return mainTable.Columns, fmt.Errorf("select: failed to scan table %s: %w", mainTable.Name, err)
		}
		for mainIter.HasNext() {
			if cc.canceled() {
				mainIter.Close()
				return mainTable.Columns, cc.err()
			}
			key, data, err := mainIter.NextString()
			if err != nil {
				mainIter.Close()
				return mainTable.Columns, fmt.Errorf("select: failed to read table %s: %w", mainTable.Name, err)
			}
			if pw, own := pending.get(key); own {
				handled[key] = true
				if err := takePending(pw); err != nil {
					mainIter.Close()
					return mainTable.Columns, err
				}
				continue
			}
			row, live, err := decodeLiveRow(data, len(mainTable.Columns))
			if err != nil {
				mainIter.Close()
				return mainTable.Columns, fmt.Errorf("select: failed to decode row in table %s: %w", mainTable.Name, err)
			}
			if !live {
				continue
			}
			if err := take(row, filter != nil); err != nil {
				mainIter.Close()
				return mainTable.Columns, err
			}
		}
		mainIter.Close()
	}
	if pending.size() > len(handled) {
		pendingKeys := make([]string, 0, pending.size()-len(handled))
		for k := range pending.keys() {
			if !handled[k] {
				pendingKeys = append(pendingKeys, k)
			}
		}
		sort.Strings(pendingKeys)
		for _, k := range pendingKeys {
			if err := takePending(pending.at(k)); err != nil {
				return mainTable.Columns, err
			}
		}
	}
	if len(rows) > 0 || batch == 0 {
		if err := emit(rows); err != nil {
			return mainTable.Columns, err
		}
	}
	return mainTable.Columns, nil
}

// joinChainRows joins the main table's rows (all of them, or a batch)
// through stmt's joins, returning the joined rows, their columns and each
// table's place in them.
func (c *Catalog) joinChainRows(stmt *query.SelectStmt, pushed joinFilters, mainTableCols []ColumnDef, intermediateRows [][]interface{}, args []interface{}, cache *joinRightCache) ([][]interface{}, []ColumnDef, []tableOffset, error) {
	// Track combined columns and table offsets for projection
	combinedColumns := make([]ColumnDef, len(mainTableCols))
	copy(combinedColumns, mainTableCols)
	// Set source table name for column disambiguation in JOINs
	mainAlias := refAlias(stmt.From)
	for i := range combinedColumns {
		combinedColumns[i].sourceTbl = mainAlias
	}

	tableOffsets := []tableOffset{{
		name:   mainAlias,
		offset: 0,
		count:  len(mainTableCols),
	}}

	// Chain through each JOIN
	for ji, join := range stmt.Joins {
		joinTableCols, joinRows, memo, err := c.joinTableRows(join, pushed.join(ji), intermediateRows, combinedColumns, args, cache, ji)
		if err != nil {
			return nil, nil, nil, err
		}

		isLeftJoin := join.Type == query.TokenLeft || join.Type == query.TokenFull
		isRightJoin := join.Type == query.TokenRight || join.Type == query.TokenFull
		isCrossJoin := join.Type == query.TokenCross

		// Build combined columns for evaluating ON condition
		newCombinedColumns := make([]ColumnDef, len(combinedColumns)+len(joinTableCols))
		copy(newCombinedColumns, combinedColumns)
		copy(newCombinedColumns[len(combinedColumns):], joinTableCols)
		// Set source table name for join table columns
		joinAlias := join.Table.Name
		if join.Table.Alias != "" {
			joinAlias = join.Table.Alias
		}
		for i := len(combinedColumns); i < len(newCombinedColumns); i++ {
			newCombinedColumns[i].sourceTbl = joinAlias
		}

		var newIntermediate [][]interface{}

		// Convert USING clause to join condition if present
		joinCondition := join.Condition

		// Handle NATURAL JOIN - find common column names between tables
		if join.Natural {
			var commonCols []string
			leftTableName := ""
			if len(tableOffsets) > 0 {
				leftTableName = tableOffsets[len(tableOffsets)-1].name
			}
			// Find columns common to both tables
			for _, leftCol := range combinedColumns {
				if leftCol.sourceTbl == leftTableName {
					for _, rightCol := range joinTableCols {
						if strings.EqualFold(leftCol.Name, rightCol.Name) {
							commonCols = append(commonCols, leftCol.Name)
							break
						}
					}
				}
			}
			join.Using = commonCols
		}

		if joinCondition == nil && len(join.Using) > 0 {
			// Build condition from USING columns: left.col = right.col for each column
			joinTableName := join.Table.Name
			if join.Table.Alias != "" {
				joinTableName = join.Table.Alias
			}
			joinCondition = c.buildUsingCondition(join.Using, tableOffsets, len(combinedColumns), joinTableCols, joinTableName)
		}

		// joinRows is already populated above (from CTE result or B-tree scan)
		rightRows := joinRows

		var joinErr error
		if spool := cache.spoolAt(ji); spool != nil {
			newIntermediate, joinErr = c.executeSpilledJoinPass(intermediateRows, spool, joinTableCols, combinedColumns, newCombinedColumns, joinCondition, args, isLeftJoin, isCrossJoin, joinAlias)
		} else {
			newIntermediate, joinErr = c.executeJoinPass(intermediateRows, rightRows, memo, joinTableCols, combinedColumns, newCombinedColumns, joinCondition, args, isLeftJoin, isRightJoin, isCrossJoin, joinAlias)
		}
		if joinErr != nil {
			return nil, nil, nil, joinErr
		}

		intermediateRows = newIntermediate
		combinedColumns = newCombinedColumns
		tableOffsets = append(tableOffsets, tableOffset{
			name:   joinAlias,
			offset: tableOffsets[len(tableOffsets)-1].offset + tableOffsets[len(tableOffsets)-1].count,
			count:  len(joinTableCols),
		})
	}

	return intermediateRows, combinedColumns, tableOffsets, nil
}

// filterJoinedRows keeps the joined rows the WHERE holds for.
func (c *Catalog) filterJoinedRows(rows [][]interface{}, cols []ColumnDef, where query.Expression, args []interface{}) ([][]interface{}, error) {
	if where == nil {
		return rows, nil
	}
	var kept [][]interface{}
	for _, row := range rows {
		matched, err := evaluateWhere(c, row, cols, where, args)
		if err != nil {
			return nil, err
		}
		if matched {
			kept = append(kept, row)
		}
	}
	return kept, nil
}

func (c *Catalog) executeSelectWithJoin(stmt *query.SelectStmt, args []interface{}, selectCols []selectColInfo) ([]string, [][]interface{}, error) {
	// Conditions over one table screen that table's read
	// (joinTableFilters); the WHERE and ON still run on the joined rows.
	pushed := c.joinTableFilters(stmt)
	mainAlias := refAlias(stmt.From)
	chain := func(mainCols []ColumnDef, rows [][]interface{}, cache *joinRightCache) ([][]interface{}, []ColumnDef, []tableOffset, error) {
		return c.joinChainRows(stmt, pushed, mainCols, rows, args, cache)
	}
	mainTableCols, intermediateRows, combinedColumns, tableOffsets, err := c.joinedRows(stmt, pushed, args, c.joinRowsWanted(stmt, selectCols, args), chain)
	if err != nil {
		return nil, nil, err
	}

	selectCols, hiddenOrderByCols := c.resolveHiddenJoinOrderByCols(stmt, selectCols, mainTableCols, mainAlias, combinedColumns, tableOffsets)

	// Also resolve hidden columns for window function ORDER BY / PARTITION BY
	// in JOIN contexts so evalWindowExprOnRow can resolve them from projected rows.
	hiddenWindowCols := c.resolveHiddenWindowCols(stmt, &selectCols, mainTableCols, mainAlias, combinedColumns, tableOffsets)
	hiddenOrderByCols += hiddenWindowCols

	resultRows, err := c.projectJoinSelectCols(stmt, intermediateRows, selectCols, combinedColumns, tableOffsets, args)
	if err != nil {
		return nil, nil, err
	}

	// Evaluate window functions on projected rows
	hasWindowFuncs := false
	for _, ci := range selectCols {
		// Mirror the single-table gate in selectLockedInternal: a window
		// EMBEDDED inside a larger expression (SUM(x) OVER () + 1) sets
		// embeddedWindows but NOT isWindow. Checking ci.isWindow alone left the
		// gate false for those columns, so evaluateWindowFunctions was never
		// called over a JOIN and the column kept the NULL that
		// projectJoinSelectCols wrote.
		if ci.isWindow || len(ci.embeddedWindows) > 0 {
			hasWindowFuncs = true
			break
		}
	}
	if hasWindowFuncs {
		c.markResultColumnFolds(stmt, selectCols, combinedColumns)
		resultRows = c.evaluateWindowFunctions(resultRows, selectCols, nil, stmt, args, nil)
	}

	// Build return columns
	visibleCols := len(selectCols) - hiddenOrderByCols
	returnColumns := make([]string, visibleCols)
	for i := 0; i < visibleCols; i++ {
		returnColumns[i] = selectCols[i].name
	}

	// Apply ORDER BY to projected rows
	if len(stmt.OrderBy) > 0 {
		c.markOrderByFolds(stmt, selectCols, combinedColumns)
		resultRows = c.applyOrderBy(resultRows, selectCols, stmt.OrderBy)
	}

	// Strip hidden ORDER BY columns
	if hiddenOrderByCols > 0 {
		resultRows = stripHiddenCols(resultRows, len(selectCols), hiddenOrderByCols)
	}

	// Apply DISTINCT (case-insensitive columns compare folded)
	if stmt.Distinct {
		c.markResultColumnFolds(stmt, selectCols, combinedColumns)
		resultRows = c.applyDistinctFolding(resultRows, selectColFolds(selectCols, visibleCols))
	}

	// Apply OFFSET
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

	// Apply LIMIT
	if stmt.Limit != nil {
		limitVal, err := evaluateExpression(c, nil, nil, stmt.Limit, args)
		if err == nil {
			if limit, ok := toInt(limitVal); ok && limit >= 0 && int(limit) <= len(resultRows) {
				resultRows = resultRows[:limit]
			}
		}
	}

	return returnColumns, resultRows, nil
}

// resolveHiddenJoinOrderByCols adds hidden ORDER BY columns from joined tables.
func (c *Catalog) resolveHiddenJoinOrderByCols(stmt *query.SelectStmt, selectCols []selectColInfo, mainTableCols []ColumnDef, mainAlias string, combinedColumns []ColumnDef, tableOffsets []tableOffset) ([]selectColInfo, int) {
	hiddenOrderByCols := 0
	if len(stmt.OrderBy) > 0 {
		for obIdx, ob := range stmt.OrderBy {
			var colName, tblName string
			switch expr := ob.Expr.(type) {
			case *query.QualifiedIdentifier:
				colName = expr.Column
				tblName = expr.Table
			case *query.Identifier:
				if dotIdx := strings.IndexByte(expr.Name, '.'); dotIdx > 0 && dotIdx < len(expr.Name)-1 {
					tblName = expr.Name[:dotIdx]
					colName = expr.Name[dotIdx+1:]
				} else {
					colName = expr.Name
				}
			case *query.NumberLiteral:
				continue
			default:
				// An expression (ORDER BY b.x - a.x, or ORDER BY 1 on an
				// expression column, which the parser rewrites to the
				// expression) gets a hidden column evaluated on the joined
				// row; without one applyOrderBy found no column and the
				// ORDER BY item was silently ignored.
				hidden := selectColInfo{name: "__orderby_" + strconv.Itoa(obIdx), index: -1, originalExpr: expr, orderByKey: obIdx + 1}
				if we, ok := expr.(*query.WindowExpr); ok {
					hidden.isWindow = true
					hidden.windowExpr = we
				} else {
					query.CollectWindowExprs(expr, &hidden.embeddedWindows)
				}
				selectCols = append(selectCols, hidden)
				hiddenOrderByCols++
				continue
			}
			found := false
			colLower := toLowerFast(colName)
			tblLower := toLowerFast(tblName)
			aliased := false
			for _, ci := range selectCols {
				if toLowerFast(ci.name) == colLower {
					if tblName == "" || toLowerFast(ci.tableName) == tblLower {
						if tblName != "" && ci.aliasesOther(colName) {
							// A qualified key names a column, never a
							// select alias: SELECT a.v AS w, a.w AS v ...
							// ORDER BY a.w sorts by a.w in MySQL (#80).
							aliased = true
							continue
						}
						found = true
						break
					}
				}
			}
			if !found && aliased {
				// The key gets its own per-row column, found by its ORDER
				// BY position (orderByKey), so resolveOrderByColumnIndex
				// passes the same-named alias over (#65's identity).
				selectCols = append(selectCols, selectColInfo{name: "__orderby_" + strconv.Itoa(obIdx), index: -1, originalExpr: ob.Expr, orderByKey: obIdx + 1})
				hiddenOrderByCols++
				continue
			}
			if !found {
				if tblName != "" {
					for _, to := range tableOffsets {
						if toLowerFast(to.name) == tblLower {
							for _, col := range combinedColumns {
								if toLowerFast(col.Name) == colLower && toLowerFast(col.sourceTbl) == tblLower {
									rawIdx := -1
									tblDef, tErr := c.getTableLocked(to.name)
									if tErr == nil {
										rawIdx = tblDef.GetColumnIndex(colName)
									}
									if rawIdx < 0 {
										for ci, cc := range combinedColumns[to.offset : to.offset+to.count] {
											if toLowerFast(cc.Name) == colLower {
												rawIdx = ci
												break
											}
										}
									}
									if rawIdx >= 0 {
										selectCols = append(selectCols, selectColInfo{name: colName, tableName: to.name, index: rawIdx})
										hiddenOrderByCols++
									}
									break
								}
							}
							break
						}
					}
				} else {
					added := false
					for ci, cc := range mainTableCols {
						if strings.EqualFold(cc.Name, colName) {
							selectCols = append(selectCols, selectColInfo{name: colName, tableName: mainAlias, index: ci})
							hiddenOrderByCols++
							added = true
							break
						}
					}
					if !added {
						// A joined table's column the select list lacks
						// (SELECT a.x FROM a JOIN b ... ORDER BY y): read on
						// the joined row by name. Without it the key was
						// skipped and the rows came back unsorted.
						for _, to := range tableOffsets {
							if to.offset < 0 || to.offset+to.count > len(combinedColumns) {
								continue
							}
							for _, cc := range combinedColumns[to.offset : to.offset+to.count] {
								if toLowerFast(cc.Name) == colLower {
									added = true
									break
								}
							}
							if added {
								selectCols = append(selectCols, selectColInfo{name: "__orderby_" + strconv.Itoa(obIdx), index: -1, originalExpr: ob.Expr, orderByKey: obIdx + 1})
								hiddenOrderByCols++
								break
							}
						}
					}
				}
			}
		}
	}
	return selectCols, hiddenOrderByCols
}

// resolveHiddenWindowCols adds hidden columns for window function PARTITION BY
// and ORDER BY expressions that reference joined-table columns. Without this,
// evalWindowExprOnRow cannot resolve them from the projected row, causing
// incorrect partitioning and peer detection in JOIN contexts.
func (c *Catalog) resolveHiddenWindowCols(stmt *query.SelectStmt, selectCols *[]selectColInfo, mainTableCols []ColumnDef, mainAlias string, combinedColumns []ColumnDef, tableOffsets []tableOffset) int {
	hiddenCols := 0
	for _, ci := range *selectCols {
		// A window can appear two ways: as the whole column (ci.isWindow with
		// ci.windowExpr) or EMBEDDED inside a larger expression
		// (SUM(x) OVER () + 1), which sets ci.embeddedWindows and leaves
		// isWindow false. Skipping the latter meant their value/PARTITION BY/
		// ORDER BY columns were never collected, so over a JOIN they resolved
		// to nil and the expression evaluated to NULL.
		var windowExprs []*query.WindowExpr
		if ci.isWindow && ci.windowExpr != nil {
			windowExprs = append(windowExprs, ci.windowExpr)
		}
		windowExprs = append(windowExprs, ci.embeddedWindows...)
		if len(windowExprs) == 0 {
			continue
		}
		// Collect column names/table names from PARTITION BY and ORDER BY expressions.
		// key is true for PARTITION BY / ORDER BY items, false for the
		// window's arguments.
		addColumnRef := func(expr query.Expression, key bool) {
			var colName, tblName string
			switch e := expr.(type) {
			case *query.QualifiedIdentifier:
				colName = e.Column
				tblName = e.Table
			case *query.Identifier:
				colName = e.Name
			default:
				return
			}
			if colName == "" {
				return
			}
			// Skip if already in selectCols: not for a select alias of
			// something else (a.w AS v), as window references read the
			// source column (#62, selectColInfo.aliasesOther).
			colLower := toLowerFast(colName)
			tblLower := toLowerFast(tblName)
			aliased := false
			for _, s := range *selectCols {
				if toLowerFast(s.name) == colLower && (tblName == "" || toLowerFast(s.tableName) == tblLower) {
					if s.aliasesOther(colName) {
						aliased = true
						continue
					}
					return
				}
			}
			// Resolve against table offsets.
			if tblName != "" {
				for _, to := range tableOffsets {
					if toLowerFast(to.name) == tblLower {
						for _, col := range combinedColumns {
							if toLowerFast(col.Name) == colLower && toLowerFast(col.sourceTbl) == tblLower {
								rawIdx := -1
								tblDef, tErr := c.getTableLocked(to.name)
								if tErr == nil {
									rawIdx = tblDef.GetColumnIndex(colName)
								}
								if rawIdx < 0 {
									for ci, cc := range combinedColumns[to.offset : to.offset+to.count] {
										if toLowerFast(cc.Name) == colLower {
											rawIdx = ci
											break
										}
									}
								}
								if rawIdx >= 0 {
									*selectCols = append(*selectCols, selectColInfo{name: colName, tableName: to.name, index: rawIdx, isWindow: false})
									hiddenCols++
								}
								return
							}
						}
						return
					}
				}
			} else {
				// Unqualified — check combined columns.
				for ci, col := range combinedColumns {
					if toLowerFast(col.Name) == colLower {
						// A bare key over a derived table, view or CTE
						// reads the select alias, as MySQL resolves it
						// (catalog_window_alias_keys.go).
						if aliased && key && !c.baseTableRef(stmt, col.sourceTbl) {
							return
						}
						*selectCols = append(*selectCols, selectColInfo{name: colName, tableName: mainAlias, index: ci})
						hiddenCols++
						return
					}
				}
			}
		}
		// The window's VALUE expression (SUM(a.v)/AVG(a.v)/MIN(a.v) …) reads a
		// column just like PARTITION BY and ORDER BY do, but was never collected
		// here. evalWindowExprOnRow resolves an identifier by scanning
		// selectCols and falls back to table-column lookups guarded by
		// `if table != nil`; the JOIN path calls evaluateWindowFunctions with
		// table=nil and fullRows=nil, so every fallback is dead and any value
		// column absent from the projected row resolved to nil. The aggregate
		// then returned NULL instead of a value, with no error — and the
		// answer silently depended on whether the column happened to also be
		// listed in the SELECT list. Collect the value-expression columns too.
		for _, we := range windowExprs {
			for _, a := range we.Args {
				addColumnRef(a, false)
			}
			for _, p := range we.PartitionBy {
				addColumnRef(p, true)
			}
			for _, ob := range we.OrderBy {
				addColumnRef(ob.Expr, true)
			}
		}
	}
	return hiddenCols
}

// projectJoinSelectCols projects select columns from joined rows.
func (c *Catalog) projectJoinSelectCols(stmt *query.SelectStmt, intermediateRows [][]interface{}, selectCols []selectColInfo, combinedColumns []ColumnDef, tableOffsets []tableOffset, args []interface{}) ([][]interface{}, error) {
	var resultRows [][]interface{}
	for _, row := range intermediateRows {
		projected := make([]interface{}, 0, len(selectCols))
		for i, ci := range selectCols {
			if ci.index == -1 && !ci.isAggregate {
				if expr := selectItemExpr(stmt, ci, i); expr != nil && ci.orderByKey == 0 {
					val, err := evaluateExpression(c, row, combinedColumns, expr, args)
					if err != nil {
						// Window columns (and expressions embedding them) are
						// computed AFTER this projection by
						// evaluateWindowFunctions, so a pre-pass evaluation
						// error here is expected and must not fail the query —
						// the same exemption applyOuterQueryProjection applies.
						// Anything else is a genuine evaluation failure: the old
						// `err == nil` form downgraded it to a NULL, so
						// SELECT a.id, a.v/0 ... JOIN silently returned
						// [a.id, NULL] while the same expression errors
						// ungrouped, in WHERE, in a derived table and in
						// LIMIT/OFFSET — contradicting the documented
						// division-by-zero-raises contract (CLAUDE.md).
						if ci.isWindow || len(ci.embeddedWindows) > 0 {
							projected = append(projected, nil)
							continue
						}
						return nil, err
					}
					projected = append(projected, val)
					continue
				}
				if ci.originalExpr != nil && !ci.isWindow {
					// Hidden ORDER BY expression (resolveHiddenJoinOrderByCols).
					val, err := evaluateExpression(c, row, combinedColumns, ci.originalExpr, args)
					if err != nil {
						if len(ci.embeddedWindows) > 0 {
							projected = append(projected, nil)
							continue
						}
						return nil, err
					}
					projected = append(projected, val)
					continue
				}
				projected = append(projected, nil)
				continue
			}
			if ci.index < 0 {
				projected = append(projected, nil)
				continue
			}
			found := false
			for _, to := range tableOffsets {
				if ci.tableName == to.name || (ci.tableName == "" && to.offset == 0) {
					colIdx := to.offset + ci.index
					if colIdx >= 0 && colIdx < len(row) {
						projected = append(projected, row[colIdx])
					} else {
						projected = append(projected, nil)
					}
					found = true
					break
				}
			}
			if !found {
				projected = append(projected, nil)
			}
		}
		resultRows = append(resultRows, projected)
	}
	return resultRows, nil
}

// selectItemExpr is the expression of the i-th result column. selectCols
// follow the expanded select list, so with * or t.* the i-th column is not
// stmt.Columns[i]: reading that one gave `SELECT t.*, x + 1 AS e, 10, 20,
// 30 FROM t JOIN u ...` the value of the last item as e (Moodle's
// capability checks read the wrong flag). The column's own expression is
// used; the select list only when no star shifted it.
func selectItemExpr(stmt *query.SelectStmt, ci selectColInfo, i int) query.Expression {
	if ci.originalExpr != nil {
		return ci.originalExpr
	}
	if ci.sourceExpr != nil {
		return ci.sourceExpr
	}
	if i >= len(stmt.Columns) {
		return nil
	}
	for _, col := range stmt.Columns {
		if _, star := col.(*query.StarExpr); star {
			return nil
		}
	}
	return stmt.Columns[i]
}

// joinGroupBySpecs resolves a grouped join's GROUP BY items against the
// joined row's columns (an index, or -1 with the expression).
func (c *Catalog) joinGroupBySpecs(stmt *query.SelectStmt, mainTableCols, allColumns []ColumnDef) []groupBySpec {
	joinGroupBySpecs := make([]groupBySpec, len(stmt.GroupBy))
	for i, gb := range stmt.GroupBy {
		switch g := gb.(type) {
		case *query.Identifier:
			found := false
			// Check for dotted identifier like "table.column"
			if dotIdx := strings.IndexByte(g.Name, '.'); dotIdx > 0 && dotIdx < len(g.Name)-1 {
				tblName := g.Name[:dotIdx]
				colName := g.Name[dotIdx+1:]
				for j, col := range allColumns {
					if strings.EqualFold(col.Name, colName) && strings.EqualFold(col.sourceTbl, tblName) {
						joinGroupBySpecs[i] = groupBySpec{index: j}
						found = true
						break
					}
				}
			}
			// Find column index in combined columns (bare name)
			if !found {
				for j, col := range allColumns {
					if col.Name == g.Name {
						joinGroupBySpecs[i] = groupBySpec{index: j}
						found = true
						break
					}
				}
			}
			if !found {
				// Check if it's a SELECT alias
				for _, col := range stmt.Columns {
					if ae, ok := col.(*query.AliasExpr); ok && strings.EqualFold(ae.Alias, g.Name) {
						// Found alias - resolve to underlying column
						if innerIdent, ok := ae.Expr.(*query.Identifier); ok {
							for j, col := range allColumns {
								if col.Name == innerIdent.Name {
									joinGroupBySpecs[i] = groupBySpec{index: j}
									found = true
									break
								}
							}
						} else if qi, ok := ae.Expr.(*query.QualifiedIdentifier); ok {
							for j, col := range allColumns {
								if col.Name == qi.Column {
									joinGroupBySpecs[i] = groupBySpec{index: j}
									found = true
									break
								}
							}
						}
						if !found {
							joinGroupBySpecs[i] = groupBySpec{index: -1, expr: ae.Expr}
							found = true
						}
						break
					}
				}
			}
			if !found {
				joinGroupBySpecs[i] = groupBySpec{index: -1, expr: gb}
			}
		case *query.QualifiedIdentifier:
			targetTable := g.Table
			colName := g.Column
			found := false

			if qualifierNames(stmt, stmt.From, targetTable) {
				for j, col := range mainTableCols {
					if col.Name == colName {
						joinGroupBySpecs[i] = groupBySpec{index: j}
						found = true
						break
					}
				}
			} else {
				offset := len(mainTableCols)
				for _, join := range stmt.Joins {
					joinTableName := join.Table.Name
					if join.Table.Alias != "" {
						joinTableName = join.Table.Alias
					}
					if joinTableName == targetTable {
						jt, err := c.getTableLocked(join.Table.Name)
						if err == nil {
							for j, col := range jt.Columns {
								if col.Name == colName {
									joinGroupBySpecs[i] = groupBySpec{index: offset + j}
									found = true
									break
								}
							}
						}
						break
					}
					jt, _ := c.getTableLocked(join.Table.Name)
					if jt != nil {
						offset += len(jt.Columns)
					}
				}
			}
			if !found {
				joinGroupBySpecs[i] = groupBySpec{index: -1, expr: gb}
			}
		default:
			// Expression GROUP BY (CASE, CAST, etc.)
			joinGroupBySpecs[i] = groupBySpec{index: -1, expr: gb}
		}
	}

	return joinGroupBySpecs
}

// joinGroupKey is a joined row's group key.
func (c *Catalog) joinGroupKey(row []interface{}, specs []groupBySpec, allColumns []ColumnDef, args []interface{}) string {
	var groupKey strings.Builder
	groupKey.Grow(len(specs) * 16)
	for _, spec := range specs {
		var part string
		if spec.index >= 0 && spec.index < len(row) {
			part = ValueToStringKey(c.groupValue(spec, allColumns, row[spec.index]))
		} else if spec.expr != nil {
			if val, err := evaluateExpression(c, row, allColumns, spec.expr, args); err == nil {
				part = ValueToStringKey(c.groupValue(groupBySpec{index: -1, expr: spec.expr}, allColumns, val))
			}
		}
		// Length-prefix each component: raw "|" concatenation was
		// ambiguous — ('x|y','z') and ('x','y|z') both keyed as
		// "x|y|z" and merged into one group.
		groupKey.WriteString(strconv.Itoa(len(part)))
		groupKey.WriteString(":")
		groupKey.WriteString(part)
	}
	return groupKey.String()
}

// emit, when not nil, takes streamed groups' result rows instead of the
// returned rows (streamedJoinGroupResult); other paths return them.
func (c *Catalog) executeSelectWithJoinAndGroupBy(stmt *query.SelectStmt, args []interface{}, selectCols []selectColInfo, returnColumns []string, emit RowSink) ([]string, [][]interface{}, error) {
	if _, rollupLevel := rollupSortGroups(stmt); len(stmt.GroupBy) > 0 && !rollupLevel && !sortBasedAggregates(stmt) {
		// A grouped join is grouped in a temporary table: SUM/AVG
		// arguments are added rounded to their scale (the caller's
		// slice, which the paths below also mark).
		roundedGroupArguments(selectCols)
	}
	pushed := c.joinTableFilters(stmt)
	chain := func(mainCols []ColumnDef, rows [][]interface{}, cache *joinRightCache) ([][]interface{}, []ColumnDef, []tableOffset, error) {
		// Track combined columns from all tables, named by their tables
		allColumns := make([]ColumnDef, len(mainCols))
		copy(allColumns, mainCols)
		mainAlias := refAlias(stmt.From)
		for i := range allColumns {
			allColumns[i].sourceTbl = mainAlias
		}
		rows, allColumns, err := c.executeJoinChainForGroupBy(stmt, pushed, args, rows, allColumns, mainCols, cache)
		return rows, allColumns, nil, err
	}
	if c.joinGroupStreamable(stmt, selectCols) {
		// Groups folded as the joined rows come (catalog_join_group_stream.go;
		// ORDER BY folds are marked once the columns are known).
		return c.streamedJoinGroupResult(stmt, pushed, args, selectCols, returnColumns, chain, emit)
	}
	// The joined rows the WHERE holds for (before GROUP BY).
	mainTableCols, joinedRows, allColumns, _, err := c.joinedRows(stmt, pushed, args, -1, chain)
	if err != nil {
		return nil, nil, err
	}
	// ORDER BY of a case-insensitive group column sorts folded, as on the
	// single-table path (selectCols is the caller's slice, which sorts the
	// groups): GROUP BY a.name ORDER BY a.name put 'Zoë' before 'Çiğdem'.
	c.markGroupOrderByFolds(stmt, selectCols, allColumns)
	specs := c.joinGroupBySpecs(stmt, mainTableCols, allColumns)
	groups := make(map[string][][]interface{})
	var groupOrder []string
	for _, row := range joinedRows {
		key := c.joinGroupKey(row, specs, allColumns, args)
		existing := groups[key]
		if len(existing) == 0 {
			groupOrder = append(groupOrder, key)
		}
		groups[key] = append(existing, row)
	}
	groupOrder = c.sortedJoinGroupOrder(allColumns, stmt, args, specs, groups, groupOrder)

	// Compute aggregates for each group
	resultRows, err := c.computeJoinGroupAggregates(stmt, selectCols, mainTableCols, allColumns, groupOrder, groups, args)
	if err != nil {
		return nil, nil, err
	}
	if len(resultRows) == 0 && len(stmt.GroupBy) == 0 {
		if resultRows, err = c.joinEmptyAggregateRows(stmt, selectCols, allColumns, args); err != nil {
			return nil, nil, err
		}
	}

	// Apply HAVING clause to results
	if stmt.Having != nil {
		var filtered [][]interface{}
		for i, row := range resultRows {
			// The group's joined row lets HAVING name grouped columns the
			// SELECT list leaves out (one result row per group, in
			// groupOrder; the empty-input row has an all-NULL one).
			groupRow := make([]interface{}, len(allColumns))
			if i < len(groupOrder) {
				groupRow = groups[groupOrder[i]][0]
			}
			havingMatched, err := evaluateHaving(c, row, selectCols, allColumns, groupRow, stmt.Having, args)
			if err != nil {
				return nil, nil, err
			}
			if havingMatched {
				filtered = append(filtered, row)
			}
		}
		resultRows = filtered
	}

	return returnColumns, resultRows, nil
}

// executeJoinPass performs CROSS, hash, or nested loop join on the given row sets.
// resolveJoinTable resolves a JOIN table reference to its column definitions and
// row data by checking subqueries, CTE results, views, and regular tables.
//
// A base table's rows are kept only when cond (joinTableFilters; nil keeps
// all) does not rule them out: a plain table is read in key order one
// batch at a time, so rows cond drops are never held, and of the rows it
// keeps only the columns keep marks (nil: all; joinReadColumns).
//
// hold (nil: none) collects a base table's rows, which it may move to a
// scratch file (catalog_join_spill.go); the rows returned are then nil.
func (c *Catalog) resolveJoinTable(join *query.JoinClause, args []interface{}, cond query.Expression, keep []bool, hold *joinHold) ([]ColumnDef, [][]interface{}, error) {
	var joinTableCols []ColumnDef
	var joinRows [][]interface{}

	// Check if join table is a derived table (subquery or UNION)
	if join.Table.Subquery != nil || join.Table.SubqueryStmt != nil {
		subCols, subRows, err := c.executeDerivedTable(join.Table, args)
		if err != nil {
			// Its own error: falling through to a table lookup of the
			// alias reported a bare "table not found".
			return nil, nil, fmt.Errorf("error in derived table '%s': %w", join.Table.Alias, err)
		}
		joinTableCols = columnsWithCollations(subCols, c.refCollations(join.Table))
		joinRows = subRows
	}

	// Check if join table is a CTE result (per-query overlay first)
	if joinTableCols == nil {
		if cteRes, ok := c.lookupCTEResult(join.Table.Name); ok {
			joinTableCols = columnsWithCollations(cteRes.columns, cteRes.collations)
			joinRows = cteRes.rows
		}
	}

	if joinTableCols == nil {
		// Check if it's a view (CTE registered as view)
		if viewDef, viewErr := c.getViewLocked(join.Table.Name); viewErr == nil {
			viewCols, viewRows, viewExecErr := c.selectLocked(viewDef, args)
			if viewExecErr != nil {
				return nil, nil, fmt.Errorf("error in view '%s': %w", join.Table.Name, viewExecErr)
			}
			joinTableCols = columnsWithCollations(viewCols, c.resultCollations(viewDef))
			joinRows = viewRows
		}
	}

	if joinTableCols == nil {
		// Check if it's a materialized view
		if mv, mvErr := c.getMaterializedViewLocked(join.Table.Name); mvErr == nil {
			joinTableCols, joinRows = materializedViewColumnsAndRows(mv)
		}
	}

	if joinTableCols == nil {
		// Normal table lookup
		joinTable, err := c.getTableLocked(join.Table.Name)
		if err != nil {
			return nil, nil, err
		}

		joinTableCols = joinTable.Columns
		c.selectFullJoins.Add(1)
		if c.joinBaseTable(join.Table) != nil {
			filter := c.tableRowFilter(joinTable.Columns, refAlias(join.Table), cond, args)
			check := bothFilters(c.rlsRowCheck(joinTable), filter)
			err := c.streamTableValues(joinTable, func(batch [][]byte) error {
				for _, data := range batch {
					row, live, err := decodeLiveRow(data, len(joinTable.Columns))
					if err != nil {
						return fmt.Errorf("select: failed to decode row in join table %s: %w", joinTable.Name, err)
					}
					if !live {
						continue
					}
					if check != nil {
						ok, err := check(row)
						if err != nil {
							return err
						}
						if !ok {
							continue
						}
					}
					if filter != nil || keep != nil {
						row = detachRow(row, keep) // the scan's blocks stay unpinned
					}
					if hold != nil {
						if err := hold.add(row); err != nil {
							return err
						}
						continue
					}
					joinRows = append(joinRows, row)
				}
				return nil
			})
			if err != nil {
				return nil, nil, err
			}
			if hold != nil {
				joinRows = hold.rows
			}
			return joinTableCols, joinRows, nil
		}
		effectiveData, err := c.getEffectiveTableData(joinTable)
		if err != nil {
			return nil, nil, err
		}
		effectiveKeys := make([]string, 0, len(effectiveData))
		for k := range effectiveData {
			effectiveKeys = append(effectiveKeys, k)
		}
		sort.Strings(effectiveKeys)
		for _, k := range effectiveKeys {
			data := effectiveData[k]
			vrow, err := decodeVersionedRow(data, len(joinTable.Columns))
			if err != nil {
				return nil, nil, fmt.Errorf("select: failed to decode row in join table %s: %w", joinTable.Name, err)
			}
			joinRows = append(joinRows, vrow.Data)
		}
		// c.rlsCtx nil = fall back to catalog RLS ctx
		joinRows, err = c.filterRowsForSelectRLSLocked(c.currentRLSCtx(), joinTable.Name, joinTable.Columns, joinRows)
		if err != nil {
			return nil, nil, err
		}
		joinRows, err = filterRowsBy(joinRows, c.tableRowFilter(joinTable.Columns, refAlias(join.Table), cond, args))
		if err != nil {
			return nil, nil, err
		}
	}

	return joinTableCols, joinRows, nil
}

func materializedViewColumnsAndRows(mv *MaterializedViewDef) ([]ColumnDef, [][]interface{}) {
	columns := materializedViewColumnDefs(mv)
	var rows [][]interface{}
	if mv == nil {
		return columns, rows
	}
	for _, rowMap := range mv.Data {
		row := make([]interface{}, len(columns))
		for j, col := range columns {
			row[j] = rowMap[col.Name]
		}
		rows = append(rows, row)
	}
	return columns, rows
}

func materializedViewColumnDefs(mv *MaterializedViewDef) []ColumnDef {
	names := materializedViewColumnNames(mv)
	columns := make([]ColumnDef, len(names))
	for i, name := range names {
		columns[i] = ColumnDef{Name: name, Type: "TEXT"}
	}
	return columns
}

func materializedViewColumnNames(mv *MaterializedViewDef) []string {
	if mv == nil {
		return nil
	}
	if len(mv.Columns) > 0 {
		return cloneStringSlice(mv.Columns)
	}
	if len(mv.Data) == 0 {
		return nil
	}
	names := make([]string, 0, len(mv.Data[0]))
	for colName := range mv.Data[0] {
		names = append(names, colName)
	}
	return names
}

// memo (nil: none) keeps the hash table and the joined side's values of
// rightRows for the next call with the same rows (joinHashMemo).
func (c *Catalog) executeJoinPass(intermediateRows [][]interface{}, rightRows [][]interface{}, memo *joinHashMemo, joinTableCols []ColumnDef, combinedColumns []ColumnDef, newCombinedColumns []ColumnDef, joinCondition query.Expression, args []interface{}, isLeftJoin, isRightJoin, isCrossJoin bool, joinAlias string) ([][]interface{}, error) {
	return c.executeJoinPassTracked(intermediateRows, rightRows, memo, joinTableCols, combinedColumns, newCombinedColumns, joinCondition, args, isLeftJoin, isRightJoin, isCrossJoin, joinAlias, nil)
}

// executeJoinPassTracked is executeJoinPass also recording, when leftOf
// is non-nil, the left row of each row it returns (-1 for a RIGHT join's
// unmatched right rows): a spilled join (catalog_join_spill.go) merges the
// passes over each part of the joined rows by it.
func (c *Catalog) executeJoinPassTracked(intermediateRows [][]interface{}, rightRows [][]interface{}, memo *joinHashMemo, joinTableCols []ColumnDef, combinedColumns []ColumnDef, newCombinedColumns []ColumnDef, joinCondition query.Expression, args []interface{}, isLeftJoin, isRightJoin, isCrossJoin bool, joinAlias string, leftOf *[]int) ([][]interface{}, error) {
	note := func(li int) {
		if leftOf != nil {
			*leftOf = append(*leftOf, li)
		}
	}
	// A canceled query stops joining; the engine turns the cancellation into
	// an error, so the partial result is never returned.
	cc := c.newCancelCheck()
	var newIntermediate [][]interface{}

	if isCrossJoin {
		if len(rightRows) == 0 {
			return nil, nil
		}
		// Pre-size for the cross product, capped: a filtered or runaway
		// product must not allocate (left x right) slots up front.
		totalEst := len(intermediateRows) * len(rightRows)
		if totalEst > 0 && totalEst <= 1<<20 {
			newIntermediate = make([][]interface{}, 0, totalEst)
		}
		for li, leftRow := range intermediateRows {
			if cc.canceled() {
				return nil, nil
			}
			leftLen := len(leftRow)
			rightLen := len(rightRows[0]) // assuming uniform right rows
			for _, joinRow := range rightRows {
				if cc.canceled() {
					return nil, nil
				}
				combined := make([]interface{}, leftLen+rightLen)
				copy(combined, leftRow)
				copy(combined[leftLen:], joinRow)

				if joinCondition != nil {
					ok, err := evaluateWhere(c, combined, newCombinedColumns, joinCondition, args)
					if err != nil {
						return nil, err
					}
					if !ok {
						continue
					}
				}
				if err := cc.addRow(); err != nil {
					return nil, err
				}
				newIntermediate = append(newIntermediate, combined)
				note(li)
			}
		}
	} else {
		// Pass the join alias so detectEqualityJoinQualified can handle qualified identifiers (t.col)
		leftColIdx, rightColIdx, canHashJoin := detectEqualityJoinQualified(joinCondition, combinedColumns, joinTableCols, nil, joinAlias)

		if !canHashJoin {
			leftColIdx, rightColIdx, canHashJoin = detectEqualityJoinUnique(joinCondition, combinedColumns, joinTableCols)
		}
		// ON a = b AND <more>: hash on an equality conjunct, then evaluate
		// the whole condition on each pair it finds. Soft deletes and
		// filtered relations (`ON o.cid = c.id AND o.deleted_at IS NULL`)
		// fell to the nested loop: 49 s for 4,000 x 40,000 rows.
		var residual query.Expression
		if !canHashJoin {
			// Of several column equalities, hash on the one whose right
			// column has the most distinct values: `l.shop = o.shop AND
			// l.ord = o.no` hashed on shop (10 values), so each left row
			// met a tenth of the right rows (190 ms at 5,000 rows; 4 ms
			// with the conjuncts swapped).
			bestDistinct := -1
			for _, conj := range andConjuncts(joinCondition) {
				li, ri, ok := detectEqualityJoinQualified(conj, combinedColumns, joinTableCols, nil, joinAlias)
				if !ok {
					li, ri, ok = detectEqualityJoinUnique(conj, combinedColumns, joinTableCols)
				}
				if !ok {
					continue
				}
				distinct := memo.distinctValues(rightRows, ri)
				if distinct > bestDistinct {
					leftColIdx, rightColIdx, canHashJoin, bestDistinct = li, ri, true, distinct
					residual = joinCondition
				}
			}
		}
		// alias.col = <expression of the left tables>: hashed by the
		// expression's value per left row (`o2.id = o.id + 1` ran the
		// nested loop: 27 s for 10,000 x 10,000 rows).
		var leftExpr query.Expression
		if !canHashJoin {
			for _, conj := range andConjuncts(joinCondition) {
				if leftExpr, rightColIdx, canHashJoin = detectExprEqualityJoin(conj, combinedColumns, joinTableCols, joinAlias); canHashJoin {
					residual, leftColIdx = joinCondition, -1
					break
				}
			}
		}
		// <expression of alias> = <expression of the left tables>:
		// hashed by each side's value per row.
		var rightExpr query.Expression
		if !canHashJoin {
			for _, conj := range andConjuncts(joinCondition) {
				if leftExpr, rightExpr, canHashJoin = detectExprPairEqualityJoin(conj, combinedColumns, joinTableCols, joinAlias); canHashJoin {
					residual, leftColIdx, rightColIdx = joinCondition, -1, -1
					break
				}
			}
		}

		if canHashJoin {
			fold := joinColumnsFold(combinedColumns, leftColIdx, joinTableCols, rightColIdx)
			if leftExpr != nil {
				fold = fold.orFold(c.exprFolds(leftExpr, combinedColumns))
			}
			if rightExpr != nil {
				fold = fold.orFold(c.exprFolds(rightExpr, newCombinedColumns))
			}
			// The joined side's values: its column, or its expression
			// evaluated once per row (over a row whose left part is NULL).
			var rightVals []interface{}
			if rightExpr != nil && memo != nil && memo.exprOf == rightExpr && len(memo.rightVals) == len(rightRows) {
				rightVals = memo.rightVals
			} else if rightExpr != nil {
				rightVals = make([]interface{}, len(rightRows))
				scratch := make([]interface{}, len(combinedColumns)+len(joinTableCols))
				for ri, joinRow := range rightRows {
					if cc.canceled() {
						return nil, nil
					}
					copy(scratch[len(combinedColumns):], joinRow)
					v, err := evaluateExpression(c, scratch, newCombinedColumns, rightExpr, args)
					if err != nil {
						return nil, err
					}
					rightVals[ri] = v
				}
				if memo != nil {
					memo.exprOf, memo.rightVals = rightExpr, rightVals
				}
			}
			rightVal := func(ri int) interface{} {
				if rightVals != nil {
					return rightVals[ri]
				}
				if rightColIdx < len(rightRows[ri]) {
					return rightRows[ri][rightColIdx]
				}
				return nil
			}
			// The left side's values, for an expression evaluated up front.
			var leftVals []interface{}
			if leftExpr != nil {
				leftVals = make([]interface{}, len(intermediateRows))
				for li, leftRow := range intermediateRows {
					if cc.canceled() {
						return nil, nil
					}
					v, err := evaluateExpression(c, leftRow, combinedColumns, leftExpr, args)
					if err != nil {
						return nil, err
					}
					leftVals[li] = v
				}
			}
			// A text column joined with a number compares as numbers
			// (' 1' and '1abc' equal 1): such a join keys and confirms
			// the text side by its leading number. Expressions may give
			// either per row, so any mix keys both sides by number (the
			// residual, the whole condition, rejects the extra pairs).
			var numeric bool
			if leftExpr == nil && rightExpr == nil {
				numeric = numberAgainstText(firstJoinValue(intermediateRows, leftColIdx), firstJoinValue(rightRows, rightColIdx))
			} else {
				var lk, rk joinValueKinds
				if leftVals != nil {
					lk.addAll(leftVals)
				} else {
					for _, r := range intermediateRows {
						if leftColIdx < len(r) {
							lk.add(r[leftColIdx])
						}
					}
				}
				for ri := range rightRows {
					rk.add(rightVal(ri))
				}
				numeric = (lk.text && rk.number) || (lk.number && rk.text)
			}
			// Rows are bucketed by a 64-bit hash of the key (a 1M-row
			// table's text keys doubled its hash table); every pair is
			// confirmed by its values below.
			// A text column joined with a DATE/DATETIME/TIMESTAMP column
			// compares as a date ('2024-1-2' joins 2024-01-02): its text
			// keys and confirms in the column's canonical form.
			var asDate *declaredLimits
			if leftExpr == nil && rightExpr == nil {
				asDate = textJoinedWithDate(combinedColumns, leftColIdx, joinTableCols, rightColIdx)
			}
			// Two character columns compare as strings: '2024-01-02' does
			// not join '2024-01-02 00:00:00' (compareTextValues).
			texts := leftExpr == nil && rightExpr == nil && asDate == nil && !numeric &&
				leftColIdx >= 0 && rightColIdx >= 0 && leftColIdx < len(combinedColumns) && rightColIdx < len(joinTableCols) &&
				characterColumn(&combinedColumns[leftColIdx]) && characterColumn(&joinTableCols[rightColIdx])
			keyOf := func(v interface{}) uint64 {
				v = fold.fold(v)
				if numeric {
					v = quietArithmeticOperand(v)
				}
				if asDate != nil {
					v = joinDateText(v, asDate)
				}
				return maphash.String(joinHashSeed, hashJoinKey(v))
			}
			spec := joinHashSpec{col: rightColIdx, expr: rightExpr, fold: fold, numeric: numeric}
			var hashMap *joinHashTable
			if memo != nil && memo.hash != nil && memo.spec == spec {
				hashMap = memo.hash
			} else {
				hashMap = &joinHashTable{head: make(map[uint64]int), next: make([]int, len(rightRows))}
				// Backwards, so each chain lists its rows in order.
				for ri := len(rightRows) - 1; ri >= 0; ri-- {
					if cc.canceled() {
						return nil, nil
					}
					if v := rightVal(ri); v != nil {
						key := keyOf(v)
						hashMap.next[ri] = hashMap.head[key]
						hashMap.head[key] = ri + 1
					}
				}
				if memo != nil {
					memo.spec, memo.hash = spec, hashMap
				}
			}

			// Handle empty rightRows - skip join entirely
			if len(rightRows) == 0 {
				if isLeftJoin {
					return padJoinRowsTracked(intermediateRows, len(joinTableCols), leftOf), nil
				}
				return nil, nil
			}

			// Pre-allocate with estimated capacity for hash join
			// Worst case: all left rows match all right rows
			leftLen := len(intermediateRows)
			rightLen := len(rightRows[0])
			estimatedCombined := leftLen * rightLen
			if estimatedCombined > 0 && estimatedCombined <= 1<<20 { // capped: the estimate is a worst case
				newIntermediate = make([][]interface{}, 0, estimatedCombined)
			}

			var rightMatched []bool
			if isRightJoin {
				rightMatched = make([]bool, len(rightRows))
			}
			for li, leftRow := range intermediateRows {
				if cc.canceled() {
					return nil, nil
				}
				matched := false
				var leftVal interface{}
				if leftVals != nil {
					leftVal = leftVals[li]
				} else if leftColIdx < len(leftRow) {
					leftVal = leftRow[leftColIdx]
				}
				if leftVal != nil {
					key := keyOf(leftVal)
					if first := hashMap.head[key]; first != 0 {
						combinedLen := len(leftRow) + rightLen
						for r := first; r != 0; r = hashMap.next[r-1] {
							ri := r - 1
							// Hash keys are canonical forms; confirm actual
							// equality with compareValues semantics so
							// canonical collisions between distinct values
							// (e.g. '0123' vs '123' as TEXT) do not join.
							l, r := fold.fold(leftVal), fold.fold(rightVal(ri))
							if numeric {
								l, r = quietArithmeticOperand(l), quietArithmeticOperand(r)
							}
							if asDate != nil {
								l, r = joinDateText(l, asDate), joinDateText(r, asDate)
							}
							if texts {
								if compareTextValues(l, r) != 0 {
									continue
								}
							} else if compareValues(l, r) != 0 {
								continue
							}
							combined := make([]interface{}, combinedLen)
							copy(combined, leftRow)
							copy(combined[len(leftRow):], rightRows[ri])
							if residual != nil {
								ok, err := evaluateWhere(c, combined, newCombinedColumns, residual, args)
								if err != nil {
									return nil, err
								}
								if !ok {
									continue
								}
							}
							if err := cc.addRow(); err != nil {
								return nil, err
							}
							newIntermediate = append(newIntermediate, combined)
							note(li)
							matched = true
							if rightMatched != nil {
								rightMatched[ri] = true
							}
						}
					}
				}

				if isLeftJoin && !matched {
					combined := make([]interface{}, len(leftRow)+len(joinTableCols))
					copy(combined, leftRow)
					if err := cc.addRow(); err != nil {
						return nil, err
					}
					newIntermediate = append(newIntermediate, combined)
					note(li)
				}
			}
			for ri, joinRow := range rightRows {
				if rightMatched == nil {
					break
				}
				if cc.canceled() {
					return nil, nil
				}
				if !rightMatched[ri] { // RIGHT/FULL: unmatched right rows, NULL on the left
					combined := make([]interface{}, len(combinedColumns)+len(joinTableCols))
					copy(combined[len(combinedColumns):], joinRow)
					if err := cc.addRow(); err != nil {
						return nil, err
					}
					newIntermediate = append(newIntermediate, combined)
					note(-1)
				}
			}
		} else {
			// Handle empty rightRows in nested loop join
			if len(rightRows) == 0 {
				if isLeftJoin {
					return padJoinRowsTracked(intermediateRows, len(joinTableCols), leftOf), nil
				}
				return nil, nil
			}

			// Nested loop join - pre-allocate with capacity estimate
			c.nestedJoinPairs.Add(int64(len(intermediateRows)) * int64(len(rightRows)))
			estimatedCombined := len(intermediateRows) * len(rightRows)
			if estimatedCombined > 0 && estimatedCombined <= 1<<20 {
				newIntermediate = make([][]interface{}, 0, estimatedCombined)
			}
			rightMatched := make([]bool, len(rightRows))

			for li, leftRow := range intermediateRows {
				if cc.canceled() {
					return nil, nil
				}
				matched := false

				for ri, joinRow := range rightRows {
					if cc.canceled() {
						return nil, nil
					}
					combined := make([]interface{}, len(leftRow)+len(joinRow))
					copy(combined, leftRow)
					copy(combined[len(leftRow):], joinRow)

					if joinCondition != nil {
						ok, err := evaluateWhere(c, combined, newCombinedColumns, joinCondition, args)
						if err != nil {
							return nil, err
						}
						if !ok {
							continue
						}
					}
					matched = true
					rightMatched[ri] = true
					if err := cc.addRow(); err != nil {
						return nil, err
					}
					newIntermediate = append(newIntermediate, combined)
					note(li)
				}

				if isLeftJoin && !matched {
					combined := make([]interface{}, len(leftRow)+len(joinTableCols))
					copy(combined, leftRow)
					if err := cc.addRow(); err != nil {
						return nil, err
					}
					newIntermediate = append(newIntermediate, combined)
					note(li)
				}
			}

			if isRightJoin {
				for ri, joinRow := range rightRows {
					if cc.canceled() {
						return nil, nil
					}
					if !rightMatched[ri] {
						combined := make([]interface{}, len(combinedColumns)+len(joinTableCols))
						copy(combined[len(combinedColumns):], joinRow)
						if err := cc.addRow(); err != nil {
							return nil, err
						}
						newIntermediate = append(newIntermediate, combined)
						note(-1)
					}
				}
			}
		}
	}

	return newIntermediate, nil
}

// padJoinRows returns rows each extended by n NULLs: the left rows of an
// outer join with no right rows, as wide as the joined columns (they were
// returned unextended, relying on every reader's bounds checks).
// padJoinRowsTracked is padJoinRows recording each row's left row in
// leftOf (executeJoinPassTracked).
func padJoinRowsTracked(rows [][]interface{}, n int, leftOf *[]int) [][]interface{} {
	if leftOf != nil {
		for li := range rows {
			*leftOf = append(*leftOf, li)
		}
	}
	return padJoinRows(rows, n)
}

func padJoinRows(rows [][]interface{}, n int) [][]interface{} {
	out := make([][]interface{}, len(rows))
	for i, r := range rows {
		p := make([]interface{}, len(r)+n)
		copy(p, r)
		out[i] = p
	}
	return out
}

// executeJoinChainForGroupBy chains through JOINs for GROUP BY queries.
func (c *Catalog) executeJoinChainForGroupBy(stmt *query.SelectStmt, pushed joinFilters, args []interface{}, intermediateRows [][]interface{}, allColumns []ColumnDef, mainTableCols []ColumnDef, cache *joinRightCache) ([][]interface{}, []ColumnDef, error) {
	cc := c.newCancelCheck()
	for ji, join := range stmt.Joins {
		joinTableCols, rightRows, memo, err := c.joinTableRows(join, pushed.join(ji), intermediateRows, allColumns, args, cache, ji)
		if err != nil {
			return nil, nil, err
		}

		isLeftJoin := join.Type == query.TokenLeft || join.Type == query.TokenFull
		isRightJoin := join.Type == query.TokenRight || join.Type == query.TokenFull
		isCrossJoin := join.Type == query.TokenCross

		newAllColumns := make([]ColumnDef, len(allColumns)+len(joinTableCols))
		copy(newAllColumns, allColumns)
		copy(newAllColumns[len(allColumns):], joinTableCols)
		joinAlias := join.Table.Name
		if join.Table.Alias != "" {
			joinAlias = join.Table.Alias
		}
		for i := len(allColumns); i < len(newAllColumns); i++ {
			newAllColumns[i].sourceTbl = joinAlias
		}

		var newIntermediate [][]interface{}

		if spool := cache.spoolAt(ji); spool != nil {
			cond := join.Condition
			if isCrossJoin {
				cond = nil // a grouped CROSS join pairs every row (below)
			}
			newIntermediate, err = c.executeSpilledJoinPass(intermediateRows, spool, joinTableCols, allColumns, newAllColumns, cond, args, isLeftJoin, isCrossJoin, joinAlias)
			if err != nil {
				return nil, nil, err
			}
		} else if isCrossJoin {
			for _, leftRow := range intermediateRows {
				if cc.canceled() {
					return nil, nil, cc.err()
				}
				for _, joinRow := range rightRows {
					if cc.canceled() {
						return nil, nil, cc.err()
					}
					combined := make([]interface{}, len(leftRow)+len(joinRow))
					copy(combined, leftRow)
					copy(combined[len(leftRow):], joinRow)
					if err := cc.addRow(); err != nil {
						return nil, nil, err
					}
					newIntermediate = append(newIntermediate, combined)
				}
			}
		} else {
			// The same pass as non-grouped joins: a hash join for an
			// equality ON of any join type. Grouped queries had their own
			// copy, hashing INNER joins only, so the common anti-join
			// `COUNT(*) ... LEFT JOIN o ON o.cid = c.id WHERE o.id IS NULL`
			// evaluated the ON for every pair of rows (10 s at 25,000).
			newIntermediate, err = c.executeJoinPass(intermediateRows, rightRows, memo, joinTableCols, allColumns, newAllColumns,
				join.Condition, args, isLeftJoin, isRightJoin, false, joinAlias)
			if err != nil {
				return nil, nil, err
			}
			if err := cc.err(); err != nil {
				return nil, nil, err
			}
		}

		intermediateRows = newIntermediate
		allColumns = newAllColumns
	}

	return intermediateRows, allColumns, nil
}

func (c *Catalog) applyOrderBy(rows [][]interface{}, selectCols []selectColInfo, orderBy []*query.OrderByExpr) [][]interface{} {
	if len(rows) == 0 || len(orderBy) == 0 {
		return rows
	}
	order := newRowOrder(selectCols, orderBy)

	// Each row's keys are read (and folded, or mapped to ENUM positions)
	// once, and row indexes are sorted with the original position
	// breaking ties: folding in the comparator ran O(n log n) times and
	// sort.SliceStable swapped rows reflectively (ORDER BY of a _ci
	// column over 100k rows took twice as long as an integer one).
	// Stable: tied rows keep their order (key order, or reversed for a
	// backward index walk, indexBackwardTies), as MySQL returns them.
	n := len(orderBy)
	keys := make([]orderKey, len(rows)*n)
	for r, row := range rows {
		order.keysOf(row, keys[r*n:(r+1)*n])
	}
	idx := make([]int, len(rows))
	for i := range idx {
		idx[i] = i
	}
	slices.SortFunc(idx, func(a, b int) int {
		if c := order.compare(keys[a*n:(a+1)*n], keys[b*n:(b+1)*n]); c != 0 {
			return c
		}
		return a - b
	})
	sorted := make([][]interface{}, len(rows))
	for i, j := range idx {
		sorted[i] = rows[j]
	}

	return sorted
}

// rowOrder orders result rows by an ORDER BY over their columns
// (applyOrderBy; scanTopN). Each ORDER BY expression is resolved to a
// column index once, up front: resolving it inside the comparator repeated
// the (allocating) case-insensitive name resolution O(n log n) times.
type rowOrder struct {
	orderBy   []*query.OrderByExpr
	colIdxs   []int
	folds     []foldKind
	enums     [][]string
	jsonKinds []int // JSON values sort in MySQL's JSON order
	// texts marks keys of character columns, compared as strings
	// (compareTextValues); nil when there are none.
	texts []bool
	// keyStrings marks keys that are Go strings compared bytewise
	// (a streamed window's partition key, windowStream.order).
	keyStrings []bool
}

// orderKey is one ORDER BY key of a row: its value and the value compared
// (folded, or an ENUM position).
type orderKey struct {
	raw, cmp interface{}
	missing  bool
}

func newRowOrder(selectCols []selectColInfo, orderBy []*query.OrderByExpr) *rowOrder {
	o := &rowOrder{
		orderBy:   orderBy,
		colIdxs:   make([]int, len(orderBy)),
		folds:     make([]foldKind, len(orderBy)),
		enums:     make([][]string, len(orderBy)),
		jsonKinds: make([]int, len(orderBy)),
	}
	for obIdx, ob := range orderBy {
		o.colIdxs[obIdx] = resolveOrderByColumnIndex(ob.Expr, obIdx, selectCols)
		o.jsonKinds[obIdx] = query.JSONOperandKind(ob.Expr)
		if o.colIdxs[obIdx] >= 0 && o.colIdxs[obIdx] < len(selectCols) {
			ci := selectCols[o.colIdxs[obIdx]]
			o.folds[obIdx] = ci.folds
			o.enums[obIdx] = ci.enum
			if ci.text {
				if o.texts == nil {
					o.texts = make([]bool, len(orderBy))
				}
				o.texts[obIdx] = true
			}
			if o.jsonKinds[obIdx] == 0 && ci.originalExpr != nil {
				o.jsonKinds[obIdx] = query.JSONOperandKind(ci.originalExpr)
			}
			if o.jsonKinds[obIdx] == 0 {
				o.jsonKinds[obIdx] = ci.jsonKind
			}
		}
	}
	return o
}

// keysOf fills dst (one key per ORDER BY item) with row's keys.
func (o *rowOrder) keysOf(row []interface{}, dst []orderKey) {
	for obIdx := range o.orderBy {
		k := &dst[obIdx]
		*k = orderKey{}
		colIdx := o.colIdxs[obIdx]
		if colIdx < 0 || colIdx >= len(row) {
			k.missing = true
			continue
		}
		k.raw = row[colIdx]
		k.cmp = k.raw
		if k.raw != nil {
			if o.enums[obIdx] != nil {
				k.cmp = enumOrdinal(o.enums[obIdx], k.raw)
			} else if o.folds[obIdx].on() {
				k.cmp = o.folds[obIdx].fold(k.raw)
			}
		}
	}
}

// compare orders two rows' keys (0: tied).
func (o *rowOrder) compare(a, b []orderKey) int {
	for obIdx, ob := range o.orderBy {
		ki, kj := &a[obIdx], &b[obIdx]
		if ki.missing || kj.missing {
			continue
		}
		if o.keyStrings != nil && o.keyStrings[obIdx] {
			x, _ := ki.raw.(string)
			y, _ := kj.raw.(string)
			if cmp := strings.Compare(x, y); cmp != 0 {
				return cmp
			}
			continue
		}
		ai, aj := ki.raw, kj.raw
		if ai == nil || aj == nil {
			if ai == nil && aj == nil {
				continue // tie on this key; move to next
			}
			// Default NULL placement: first for ASC, last for DESC
			// (MySQL); NULLS FIRST/LAST overrides when specified.
			nullsFirst := !ob.Desc
			if ob.NullsSpecified {
				nullsFirst = ob.NullsFirst
			}
			if (ai == nil) == nullsFirst {
				return -1
			}
			return 1
		}
		if o.jsonKinds[obIdx] != 0 {
			if cmp, ok := query.CompareJSONOperands(ai, aj, o.jsonKinds[obIdx]); ok {
				if cmp != 0 {
					if ob.Desc {
						return -cmp
					}
					return cmp
				}
				continue
			}
		}
		var cmp int
		if x, ok := ki.cmp.(int64); ok {
			if y, ok := kj.cmp.(int64); ok {
				cmp = cmpInt64(x, y) // compareValues' result, without its type checks
			} else {
				cmp = compareValues(ki.cmp, kj.cmp)
			}
		} else if o.texts != nil && o.texts[obIdx] {
			cmp = compareTextValues(ki.cmp, kj.cmp)
		} else {
			cmp = compareValues(ki.cmp, kj.cmp)
		}
		if cmp != 0 {
			if ob.Desc {
				return -cmp
			}
			return cmp
		}
	}
	return 0
}

func cmpInt64(x, y int64) int {
	switch {
	case x < y:
		return -1
	case x > y:
		return 1
	}
	return 0
}

// resolveOrderByColumnIndex maps an ORDER BY expression to its column index in
// selectCols (or -1 when unresolvable). obIdx identifies the hidden
// "__orderby_N" column used for expression ORDER BY.
func resolveOrderByColumnIndex(expr query.Expression, obIdx int, selectCols []selectColInfo) int {
	colIdx := -1
	// A position resolvePositionalRefs rewrote to its select item's
	// expression is that item: the expression is the item's own node
	// (selectColInfo.sourceExpr). Looked up by name, SELECT v AS w, w AS v
	// ... ORDER BY 1 found the alias v of w (#65).
	if idx := selectItemOfNode(expr, selectCols); idx >= 0 {
		return idx
	}
	// A qualified name is a column reference, never a select alias: an
	// item aliasing another expression under the column's name is passed
	// over when the name has its own per-row ORDER BY column
	// (addHiddenOrderByCols), as SELECT w AS v ... ORDER BY t.v sorts by
	// t.v in MySQL (#65).
	qualifiedSkips := func(ci selectColInfo, col string) bool {
		return ci.aliasesOther(col) && hiddenOrderByColumn(obIdx, selectCols) >= 0
	}
	switch e := expr.(type) {
	case *query.Identifier:
		// Check for dotted identifier like "table.column"
		if dotIdx := strings.IndexByte(e.Name, '.'); dotIdx > 0 && dotIdx < len(e.Name)-1 {
			tblLower := toLowerFast(e.Name[:dotIdx])
			colNameLower := toLowerFast(e.Name[dotIdx+1:])
			for idx, ci := range selectCols {
				if toLowerFast(ci.name) == colNameLower && toLowerFast(ci.tableName) == tblLower && !qualifiedSkips(ci, colNameLower) {
					return idx
				}
			}
			for idx, ci := range selectCols {
				if toLowerFast(ci.name) == colNameLower && !qualifiedSkips(ci, colNameLower) {
					return idx
				}
			}
		} else {
			nameLower := toLowerFast(e.Name)
			if !fieldsOfTablesNamed(selectCols, nameLower) {
				for idx, ci := range selectCols {
					if toLowerFast(ci.name) == nameLower && ci.aliasesExpression() {
						return idx
					}
				}
			}
			for idx, ci := range selectCols {
				if toLowerFast(ci.name) == nameLower {
					return idx
				}
			}
		}
	case *query.QualifiedIdentifier:
		colLower := toLowerFast(e.Column)
		tblLower := toLowerFast(e.Table)
		// First try exact match with table name
		for idx, ci := range selectCols {
			if toLowerFast(ci.name) == colLower && toLowerFast(ci.tableName) == tblLower && !qualifiedSkips(ci, colLower) {
				return idx
			}
		}
		// Fallback to column-name-only match
		for idx, ci := range selectCols {
			if toLowerFast(ci.name) == colLower && !qualifiedSkips(ci, colLower) {
				return idx
			}
		}
	case *query.NumberLiteral:
		// ORDER BY 1, 2, 3 (column position)
		if pos, ok := toFloat64(e.Value); ok {
			return int(pos) - 1 // 1-based to 0-based
		}
	}
	// Expression ORDER BY (e.g., ORDER BY price * quantity), and a column
	// that is not in the SELECT list but was added as a hidden expression
	// column (addHiddenOrderByCols treats t.col like an expression): match
	// the hidden ORDER BY column by index. A qualified column used to stop
	// at the name lookup above, so ORDER BY t.s with s not selected was
	// silently ignored.
	if idx := hiddenOrderByColumn(obIdx, selectCols); idx >= 0 {
		return idx
	}
	return colIdx
}

// fieldsOfTablesNamed reports whether columns of two different tables,
// none of them an aliased expression, are named nameLower
// (SELECT *, -a.w AS id FROM a JOIN b ... ORDER BY id). MySQL refuses
// such an ORDER BY name with 1052 before it reaches the alias; the alias
// precedence of #96 leaves it to the first column, as before.
func fieldsOfTablesNamed(selectCols []selectColInfo, nameLower string) bool {
	first := ""
	seen := false
	for _, ci := range selectCols {
		if toLowerFast(ci.name) != nameLower || ci.aliasesExpression() || ci.orderByKey != 0 {
			continue
		}
		tbl := toLowerFast(ci.tableName)
		if !seen {
			first, seen = tbl, true
		} else if tbl != first {
			return true
		}
	}
	return false
}

// hiddenOrderByColumn returns the hidden column addHiddenOrderByCols made
// for ORDER BY item obIdx, or -1. It is found by its identity
// (selectColInfo.orderByKey): a select item aliased __orderby_N is a
// visible column, and finding the key by that label sorted by the alias
// (audit #546 of #65).
func hiddenOrderByColumn(obIdx int, selectCols []selectColInfo) int {
	for idx, ci := range selectCols {
		if ci.orderByKey == obIdx+1 {
			return idx
		}
	}
	return -1
}

// selectItemOfNode returns the select column whose item expression is the
// column reference node expr itself, or -1 (#65).
func selectItemOfNode(expr query.Expression, selectCols []selectColInfo) int {
	switch expr.(type) {
	case *query.Identifier, *query.QualifiedIdentifier:
	default:
		return -1
	}
	for idx, ci := range selectCols {
		if ci.sourceExpr == expr {
			return idx
		}
	}
	return -1
}

// buildUsingCondition creates a join condition from USING clause columns
// For USING (col1, col2), creates: left.col1 = right.col1 AND left.col2 = right.col2
func (c *Catalog) buildUsingCondition(usingCols []string, tableOffsets []tableOffset, leftColCount int, rightCols []ColumnDef, rightTableName string) query.Expression {
	if len(usingCols) == 0 {
		return nil
	}

	// Get left table info (the most recent table before the join)
	leftTableName := ""
	if len(tableOffsets) > 0 {
		leftInfo := tableOffsets[len(tableOffsets)-1]
		leftTableName = leftInfo.name
	}

	var conditions []query.Expression

	for _, colName := range usingCols {
		// Find column index in right table
		rightColIdx := -1
		for i, col := range rightCols {
			if strings.EqualFold(col.Name, colName) {
				rightColIdx = i
				break
			}
		}

		// If found in right table, create comparison
		// For USING clause, we assume the column also exists in left table
		if rightColIdx >= 0 {
			// Create left table column reference
			leftRef := &query.QualifiedIdentifier{
				Table:  leftTableName,
				Column: colName,
			}

			// Create right table column reference
			rightRef := &query.QualifiedIdentifier{
				Table:  rightTableName,
				Column: colName,
			}

			// Create comparison: left.col = right.col
			comparison := &query.BinaryExpr{
				Left:     leftRef,
				Operator: query.TokenEq,
				Right:    rightRef,
			}

			conditions = append(conditions, comparison)
		}
	}

	if len(conditions) == 0 {
		return nil
	}

	// Combine all conditions with AND
	result := conditions[0]
	for i := 1; i < len(conditions); i++ {
		result = &query.BinaryExpr{
			Left:     result,
			Operator: query.TokenAnd,
			Right:    conditions[i],
		}
	}

	return result
}

// detectEqualityJoinQualified checks if a join condition is a qualified equality
// (e.g., t1.id = t2.user_id) and resolves column indices in combined row and right row.
// Returns (leftIdxInCombinedRow, rightIdxInRightRow, true) if hash join can be used.
func detectEqualityJoinQualified(condition query.Expression, combinedCols []ColumnDef, rightCols []ColumnDef, offsets []tableOffset, rightAlias string) (int, int, bool) {
	binExpr, ok := condition.(*query.BinaryExpr)
	if !ok || binExpr.Operator != query.TokenEq {
		return 0, 0, false
	}

	// Both sides must be QualifiedIdentifier (t.col) for safe hash join
	leftQI, leftOk := binExpr.Left.(*query.QualifiedIdentifier)
	rightQI, rightOk := binExpr.Right.(*query.QualifiedIdentifier)
	if !leftOk || !rightOk {
		return 0, 0, false
	}

	// Determine which side refers to the right (new join) table
	var leftTableQI, rightTableQI *query.QualifiedIdentifier
	if strings.EqualFold(rightQI.Table, rightAlias) {
		leftTableQI = leftQI
		rightTableQI = rightQI
	} else if strings.EqualFold(leftQI.Table, rightAlias) {
		leftTableQI = rightQI
		rightTableQI = leftQI
	} else {
		return 0, 0, false // Neither side references the join table
	}

	// Find left column index in combined columns using table+column match
	leftIdx := -1
	for i, col := range combinedCols {
		if strings.EqualFold(col.Name, leftTableQI.Column) &&
			(col.sourceTbl == "" || strings.EqualFold(col.sourceTbl, leftTableQI.Table)) {
			leftIdx = i
			break
		}
	}

	// Find right column index in right-only columns
	rightIdx := -1
	for i, col := range rightCols {
		if strings.EqualFold(col.Name, rightTableQI.Column) {
			rightIdx = i
			break
		}
	}

	if leftIdx >= 0 && rightIdx >= 0 {
		return leftIdx, rightIdx, true
	}
	return 0, 0, false
}

// detectEqualityJoinUnique checks if a join condition uses unqualified column names
// that are UNIQUE in their respective column sets (no ambiguity).
func detectEqualityJoinUnique(condition query.Expression, combinedCols []ColumnDef, rightCols []ColumnDef) (int, int, bool) {
	binExpr, ok := condition.(*query.BinaryExpr)
	if !ok || binExpr.Operator != query.TokenEq {
		return 0, 0, false
	}

	// Extract column names (Identifier only, not QualifiedIdentifier which is handled above)
	var leftName, rightName string
	if id, ok := binExpr.Left.(*query.Identifier); ok {
		leftName = id.Name
	}
	if id, ok := binExpr.Right.(*query.Identifier); ok {
		rightName = id.Name
	}
	if leftName == "" || rightName == "" {
		return 0, 0, false
	}

	// Try both orderings: (leftName in combined, rightName in right) and vice versa
	for pass := 0; pass < 2; pass++ {
		var cName, rName string
		if pass == 0 {
			cName, rName = leftName, rightName
		} else {
			cName, rName = rightName, leftName
		}

		// Find cName in combinedCols — must be unique
		cIdx := -1
		cCount := 0
		for i, col := range combinedCols {
			if strings.EqualFold(col.Name, cName) {
				cIdx = i
				cCount++
			}
		}

		// Find rName in rightCols — must be unique
		rIdx := -1
		rCount := 0
		for i, col := range rightCols {
			if strings.EqualFold(col.Name, rName) {
				rIdx = i
				rCount++
			}
		}

		// Only use hash join if both columns are unambiguous (appear exactly once)
		if cIdx >= 0 && rIdx >= 0 && cCount == 1 && rCount == 1 {
			return cIdx, rIdx, true
		}
	}

	return 0, 0, false
}

// detectEqualityJoin checks if a join condition is a simple equality (a.col = b.col)
// and returns the column indices in left and right row slices.
// Returns (leftIdx, rightIdx, true) if hash join can be used.
//
//nolint:unused // retained for future hash-join planner optimizations and tests.
func detectEqualityJoin(condition query.Expression, leftCols []ColumnDef, rightCols []ColumnDef) (int, int, bool) {
	binExpr, ok := condition.(*query.BinaryExpr)
	if !ok || binExpr.Operator != query.TokenEq {
		return 0, 0, false
	}

	leftIdx := -1
	rightIdx := -1

	// Try to resolve left side as a column reference
	leftColName := extractColumnName(binExpr.Left)
	rightColName := extractColumnName(binExpr.Right)

	if leftColName == "" || rightColName == "" {
		return 0, 0, false
	}

	// Check if leftColName is in leftCols and rightColName is in rightCols
	for i, col := range leftCols {
		if strings.EqualFold(col.Name, leftColName) {
			leftIdx = i
			break
		}
	}
	for i, col := range rightCols {
		if strings.EqualFold(col.Name, rightColName) {
			rightIdx = i
			break
		}
	}

	if leftIdx >= 0 && rightIdx >= 0 {
		return leftIdx, rightIdx, true
	}

	// Try swapped: leftColName in rightCols, rightColName in leftCols
	leftIdx = -1
	rightIdx = -1
	for i, col := range leftCols {
		if strings.EqualFold(col.Name, rightColName) {
			leftIdx = i
			break
		}
	}
	for i, col := range rightCols {
		if strings.EqualFold(col.Name, leftColName) {
			rightIdx = i
			break
		}
	}

	if leftIdx >= 0 && rightIdx >= 0 {
		return leftIdx, rightIdx, true
	}

	return 0, 0, false
}

// extractColumnName extracts column name from Identifier or QualifiedIdentifier.
//
//nolint:unused // retained for future hash-join planner optimizations and tests.
func extractColumnName(expr query.Expression) string {
	switch e := expr.(type) {
	case *query.Identifier:
		return e.Name
	case *query.QualifiedIdentifier:
		return e.Column
	}
	return ""
}

// canonicalJoinString maps a numeric-looking string to its canonical float
// form so TEXT/NUMBER equality joins behave like compareValues, which
// coerces mixed string/number operand pairs numerically ('01' = 1 and
// '1.50' = 1.5) while comparing two strings exactly. Non-numeric strings
// are returned unchanged; canonical collisions between distinct strings are
// filtered by the compareValues verification on the probe side.
func canonicalJoinString(s string) string {
	// An integer text keys like the integer (exactly: through a float,
	// '9007199254740993' keyed as 9.007199254740992e+15 and never met the
	// BIGINT 9007199254740993).
	if i, err := strconv.ParseInt(s, 10, 64); err == nil {
		return strconv.FormatInt(i, 10)
	}
	if f, err := strconv.ParseFloat(s, 64); err == nil {
		return floatJoinKey(f)
	}
	// A midnight date-time keys like its date, which compareValues finds
	// equal (padDateAgainstDatetime): DATETIME = DATE joins.
	if len(s) >= 19 && isDatetimeText(s) {
		if strings.TrimRight(s[10:], "0:. ") == "" {
			return s[:10]
		}
		// Fractions key without their trailing zeros: a DATETIME(3)
		// '... 12.500' meets a DATETIME(6) '... 12.500000' and a
		// DATETIME '... 12' a DATETIME(3) '... 12.000', as = finds them
		// (such joins returned no row).
		if len(s) > 20 && s[19] == '.' {
			if t := strings.TrimRight(s, "0"); len(t) > 20 {
				return t
			}
			return s[:19]
		}
	}
	// So do TIME texts: a TIME '10:00:00' meets a TIME(1) '10:00:00.0'.
	if len(s) > 9 && strings.IndexByte(s, '.') > 0 && timeText(s) {
		t := strings.TrimRight(s, "0")
		return strings.TrimSuffix(t, ".")
	}
	return s
}

// floatJoinKey keys a whole double within BIGINT's range like the integer
// (strconv.FormatInt), so 2^53 as a DOUBLE, a BIGINT or the text
// '9007199254740992' meet; other doubles by their shortest form.
func floatJoinKey(f float64) string {
	if f == math.Trunc(f) && f >= -(1<<63) && f < 1<<63 {
		return strconv.FormatInt(int64(f), 10)
	}
	return strconv.FormatFloat(f, 'g', -1, 64)
}

// hashJoinKey converts a value to a string key for hash join lookups.
// Uses type-specific formatting to avoid fmt.Sprintf reflection overhead.
func hashJoinKey(v interface{}) string {
	switch val := v.(type) {
	case int64:
		return strconv.FormatInt(val, 10)
	case int:
		return strconv.Itoa(val)
	case float64:
		return floatJoinKey(val)
	case string:
		return canonicalJoinString(val)
	case bool:
		if val {
			return "true"
		}
		return "false"
	case []byte:
		return canonicalJoinString(string(val))
	case int32:
		return strconv.FormatInt(int64(val), 10)
	case int16:
		return strconv.FormatInt(int64(val), 10)
	case int8:
		return strconv.FormatInt(int64(val), 10)
	case uint:
		return strconv.FormatUint(uint64(val), 10)
	case uint64:
		return strconv.FormatUint(val, 10)
	case uint32:
		return strconv.FormatUint(uint64(val), 10)
	case StringBox:
		return canonicalJoinString(val.String()) // scanned text, as a string
	default:
		return fmt.Sprintf("%v", v)
	}
}

func emptyJoinAggregateRow(selectCols []selectColInfo) ([]interface{}, bool) {
	if len(selectCols) == 0 {
		return nil, false
	}
	row := make([]interface{}, len(selectCols))
	hasAggregate := false
	for i, ci := range selectCols {
		if !ci.isAggregate {
			continue
		}
		hasAggregate = true
		switch ci.aggregateType {
		case "COUNT":
			row[i] = int64(0)
		case "BIT_AND", "BIT_OR", "BIT_XOR":
			row[i] = bitAggregateValue(nil, ci.aggregateType, false, ci.bitBinary, ci.bitBytes)
		}
	}
	return row, hasAggregate
}

// computeJoinGroupAggregates computes aggregate results for each group in a
// JOIN+GROUP BY query. Returns one result row per group with aggregate and
// non-aggregate column values.
func (c *Catalog) computeJoinGroupAggregates(stmt *query.SelectStmt, selectCols []selectColInfo, mainTableCols []ColumnDef, allColumns []ColumnDef, groupOrder []string, groups map[string][][]interface{}, args []interface{}) ([][]interface{}, error) {
	starSelected := selectHasStar(stmt)
	var resultRows [][]interface{}

	for _, gk := range groupOrder {
		groupRows := groups[gk]
		if len(groupRows) == 0 {
			continue
		}
		resultRow := make([]interface{}, len(selectCols))

		for i, ci := range selectCols {
			if ci.isAggregate {
				var values []interface{}
				var firstAggErr error
				aggregateRows, err := c.aggregateRowsForInfo(ci, groupRows, allColumns, args)
				if err != nil {
					return nil, err
				}
				for _, row := range aggregateRows {
					v, ok := c.collectAggregateInput(ci, row, allColumns, args, func() (interface{}, bool) {
						// Hidden COUNT(*) may retain a StarExpr argument.
						if ci.aggregateCol == "*" && (ci.aggregateType == "COUNT" || ci.aggregateExpr == nil) {
							return int64(1), true
						} else if ci.aggregateExpr != nil {
							v, err := evaluateExpression(c, row, allColumns, ci.aggregateExpr, args)
							if err != nil && firstAggErr == nil {
								firstAggErr = fmt.Errorf("failed to evaluate %s argument: %w", ci.aggregateType, err)
							}
							return v, err == nil
						}
						colIdx := resolveJoinAggregateColumn(ci, allColumns)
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
				resultRow[i] = computeAggregateValue(c.withMinMaxFold(c.selectColInfoWithGroupConcatSeparator(ci, aggregateRows, allColumns, args), allColumns), values, aggregateRows)
				if err := aggregateFailureErr(resultRow[i]); err != nil {
					return nil, err
				}
			} else {
				v, err := c.joinGroupItem(stmt, ci, i, starSelected, allColumns, groupRows, args)
				if err != nil {
					return nil, err
				}
				resultRow[i] = v
			}
		}

		resultRows = append(resultRows, resultRow)
	}
	return resultRows, nil
}

// joinGroupItem is the value of the non-aggregate select column i of a
// grouped join for a group's rows (read from its first row).
func (c *Catalog) joinGroupItem(stmt *query.SelectStmt, ci selectColInfo, i int, starSelected bool, allColumns []ColumnDef, groupRows [][]interface{}, args []interface{}) (interface{}, error) {
	colIdx := -1
	// An expression's name is its alias; looking it up as a
	// column returned that column's value instead when the
	// alias matched one (SELECT a.id + 10 AS id ... GROUP BY).
	// The column's own expression: selectCols follow the
	// expanded select list, so with * (or t.*) the i-th
	// column is not stmt.Columns[i] - reading that one made
	// the first column of SELECT t.* ... GROUP BY NULL (the
	// star itself), and a column after t.* the expression
	// that followed it (WordPress's category queries).
	expr := ci.originalExpr
	if expr == nil {
		expr = ci.sourceExpr // e.g. an aliased column reference
	}
	if expr == nil && !starSelected && i < len(stmt.Columns) {
		// Without a star the lists align.
		expr = stmt.Columns[i]
	}
	if ae, ok := expr.(*query.AliasExpr); ok {
		expr = ae.Expr
	}
	lookupByName := true
	// The column an aliased reference names: `ps.ref AS
	// supplier_reference` read p.supplier_reference when the
	// alias matched another table's column (PrestaShop's cart).
	lookupName, lookupTable := ci.name, ci.tableName
	switch x := expr.(type) {
	case nil, *query.ColumnRef:
	case *query.Identifier:
		if !strings.Contains(x.Name, ".") {
			lookupName = x.Name
		}
	case *query.QualifiedIdentifier:
		lookupName = x.Column
		if lookupTable == "" {
			lookupTable = x.Table
		}
	default:
		lookupByName = false
	}
	if lookupTable != "" && lookupByName {
		for j, col := range allColumns {
			if strings.EqualFold(col.Name, lookupName) && strings.EqualFold(col.sourceTbl, lookupTable) {
				colIdx = j
				break
			}
		}
	}
	if colIdx < 0 && lookupByName {
		for j, col := range allColumns {
			if col.Name == lookupName {
				colIdx = j
				break
			}
		}
	}
	if ci.hasEmbeddedAgg && len(groupRows) > 0 {
		return c.evaluateExprWithGroupAggregatesJoin(ci.originalExpr, groupRows, allColumns, args)
	} else if colIdx >= 0 && len(groupRows) > 0 && colIdx < len(groupRows[0]) {
		return groupRows[0][colIdx], nil
	} else if colIdx == -1 && len(groupRows) > 0 && expr != nil {
		val, err := evaluateExpression(c, groupRows[0], allColumns, expr, args)
		if err == nil {
			return val, nil
		}
	}
	return nil, nil
}

// resolveJoinAggregateColumn finds the column index for an aggregate's column
// argument among the joined row's columns (allColumns, tagged with each
// source's alias) in a JOIN+GROUP BY query. A qualified argument matches its
// source; otherwise, or when that finds nothing, the first column with the
// name is used (ambiguous names are rejected before execution).
//
// It used to search only the FROM table unless the argument named another
// source, so SUM(amt) with amt in a joined table aggregated nothing and
// returned NULL (COUNT returned 0) with no error. The offsets it computed
// from getTableLocked were also wrong after a joined view, CTE or derived
// table.
func resolveJoinAggregateColumn(ci selectColInfo, allColumns []ColumnDef) int {
	if ci.tableName != "" {
		for j, col := range allColumns {
			if strings.EqualFold(col.Name, ci.aggregateCol) && strings.EqualFold(col.sourceTbl, ci.tableName) {
				return j
			}
		}
	}
	for j, col := range allColumns {
		if strings.EqualFold(col.Name, ci.aggregateCol) {
			return j
		}
	}
	return -1
}

// computeAggregateValue computes a single aggregate function result from collected values.
// distinctAggregateValues returns the values with duplicates removed, keying on
// the same canonical string form COUNT(DISTINCT ...) uses. NULLs are dropped.
// Used by SUM(DISTINCT)/AVG(DISTINCT) to dedup before accumulation.
func distinctAggregateValues(values []interface{}) []interface{} {
	return distinctAggregateValuesFold(values, foldNone)
}

// numericDistinctAggregates read their DISTINCT values as numbers.
var numericDistinctAggregates = map[string]bool{
	"SUM": true, "AVG": true, "STD": true, "STDDEV": true, "STDDEV_POP": true,
	"STDDEV_SAMP": true, "VARIANCE": true, "VAR_POP": true, "VAR_SAMP": true,
}

// distinctNumberKey is the DISTINCT key of v for aggregate aggType: a
// text value of SUM/AVG/STD/VARIANCE is keyed by the number it reads as,
// as MySQL stores DISTINCT values in a field of the sum's type
// (SUM(DISTINCT CONCAT(d)) adds 2024 once for two dates of 2024).
func distinctNumberKey(aggType string, v interface{}) string {
	if numericDistinctAggregates[aggType] {
		switch v.(type) {
		case string, StringBox, []byte:
			return ValueToStringKey(quietArithmeticOperand(v))
		}
	}
	return ValueToStringKey(v)
}

// distinctNumberValues is distinctAggregateValues keyed by
// distinctNumberKey.
func distinctNumberValues(aggType string, values []interface{}) []interface{} {
	seen := make(map[string]bool, len(values))
	out := make([]interface{}, 0, len(values))
	for _, v := range values {
		if v == nil {
			continue
		}
		k := distinctNumberKey(aggType, v)
		if seen[k] {
			continue
		}
		seen[k] = true
		out = append(out, v)
	}
	return out
}

// distinctAggregateValuesFold is distinctAggregateValues comparing folded
// values when fold is set (the first value met is kept).
func distinctAggregateValuesFold(values []interface{}, fold foldKind) []interface{} {
	seen := make(map[string]bool, len(values))
	out := make([]interface{}, 0, len(values))
	for _, v := range values {
		if v == nil {
			continue
		}
		k := ValueToStringKey(fold.fold(v))
		if seen[k] {
			continue
		}
		seen[k] = true
		out = append(out, v)
	}
	return out
}

// sortedDistinctNumbers is values, the distinct values of a DOUBLE
// argument (approx) of SUM/AVG/STD/VARIANCE(DISTINCT), in ascending
// order: MySQL keeps them in a sorted tree and adds them in its order,
// so the last digits of a floating sum follow it (AVG(DISTINCT
// ROUND(f, 1)) of 0, 2.2, 0.1, 7, -1000 is -198.14, from first
// appearance -198.14000000000001). Other values are returned as they are:
// their sums are exact.
func sortedDistinctNumbers(values []interface{}, approx bool) []interface{} {
	if !approx || len(values) < 3 {
		return values
	}
	num := func(v interface{}) float64 {
		f, _ := toFloat64(quietArithmeticOperand(v))
		return f
	}
	sort.SliceStable(values, func(a, b int) bool { return num(values[a]) < num(values[b]) })
	return values
}

// distinctDecimalArgs rounds the values of SUM/AVG(DISTINCT x) of a
// DECIMAL x to x's scale before they are told apart: MySQL keeps them in
// a temporary table field of x's type (Aggregator_distinct), so a
// quotient's extra digits are gone, and values equal at the scale count
// once. A DOUBLE argument (approx) keeps its digits.
func distinctDecimalArgs(fn string, values []interface{}, scale int, scaleOK, approx bool) []interface{} {
	if (fn != "SUM" && fn != "AVG") || !scaleOK || approx {
		return values
	}
	for i, v := range values {
		values[i] = distinctDecimalArg(v, scale)
	}
	return values
}

// distinctDecimalArg is one value of distinctDecimalArgs.
func distinctDecimalArg(v interface{}, scale int) interface{} {
	switch v.(type) {
	case float64, query.Decimal:
		return roundToDeclScale(v, min(scale, 30))
	}
	return v
}

func computeAggregateValue(ci selectColInfo, values []interface{}, groupRows [][]interface{}) interface{} {
	switch ci.aggregateType {
	case "COUNT":
		if ci.aggregateCol == "*" && !ci.isDistinct {
			return int64(len(groupRows))
		} else if ci.isDistinct {
			seen := make(map[string]bool)
			for _, v := range values {
				if v != nil {
					seen[ValueToStringKey(v)] = true
				}
			}
			return int64(len(seen))
		} else {
			count := int64(0)
			for _, v := range values {
				if v != nil {
					count++
				}
			}
			return count
		}
	case "SUM":
		if ci.isDistinct {
			values = sortedDistinctNumbers(distinctNumberValues(ci.aggregateType, distinctDecimalArgs(ci.aggregateType, values, ci.argScale, ci.argScaleOK, ci.approxArg)), ci.approxArg)
		}
		sacc := sumAccumulator{approx: ci.approxArg, declScale: ci.argScale, hasDecl: ci.argScaleOK, roundArg: ci.roundArg, quiet: ci.quietArg}
		for _, v := range values {
			sacc.add(v)
		}
		return sacc.result()
	case "AVG":
		if ci.isDistinct {
			values = sortedDistinctNumbers(distinctNumberValues(ci.aggregateType, distinctDecimalArgs(ci.aggregateType, values, ci.argScale, ci.argScaleOK, ci.approxArg)), ci.approxArg)
		}
		acc := sumAccumulator{approx: ci.approxArg, declScale: ci.argScale, hasDecl: ci.argScaleOK, roundArg: ci.roundArg, quiet: ci.quietArg}
		var count int64
		for _, v := range values {
			if v != nil {
				if _, ok := toFloat64(quietArithmeticOperand(v)); ok {
					acc.add(v)
					count++
				}
			}
		}
		return acc.average(count)
	case "MIN":
		var minVal interface{}
		for _, v := range values {
			if v != nil {
				if minVal == nil || minMaxCompare(ci.folds, v, minVal) < 0 {
					minVal = v
				}
			}
		}
		return minVal
	case "MAX":
		var maxVal interface{}
		for _, v := range values {
			if v != nil {
				if maxVal == nil || minMaxCompare(ci.folds, v, maxVal) > 0 {
					maxVal = v
				}
			}
		}
		return maxVal
	case "GROUP_CONCAT":
		if ci.isDistinct {
			values = distinctAggregateValuesFold(values, ci.folds)
		}
		var parts []string
		for _, v := range values {
			if v != nil {
				parts = append(parts, ValueToStringKey(v))
			}
		}
		if len(parts) > 0 {
			return capGroupConcat(parts, groupConcatSeparatorFromInfo(ci))
		}
		return nil
	case "JSON_ARRAYAGG", "JSON_OBJECTAGG", "ST_COLLECT":
		return reduceBasicAggregate(ci.aggregateType, values, len(groupRows), false, ci.isDistinct)
	case "STDDEV", "STDDEV_POP", "STDDEV_SAMP", "STD", "VARIANCE", "VAR_POP", "VAR_SAMP", "BIT_AND", "BIT_OR", "BIT_XOR":
		if ci.isDistinct {
			values = sortedDistinctNumbers(distinctNumberValues(ci.aggregateType, values), ci.approxArg)
		}
		return bitAggregateValue(values, ci.aggregateType, ci.approxArg, ci.bitBinary && isBitAggregate(ci.aggregateType), ci.bitBytes)
	}
	return nil
}

// isIdentityProjection reports whether selectCols is a 1:1 mapping of fullRow.
func isIdentityProjection(selectCols []selectColInfo, fullRowLen int) bool {
	if len(selectCols) != fullRowLen {
		return false
	}
	for i, ci := range selectCols {
		if ci.index != i || ci.isWindow || ci.isAggregate || ci.hasEmbeddedAgg {
			return false
		}
	}
	return true
}

// projectSelectedRow extracts selected column values from a full table row.
// Handles regular columns, scalar expressions, and hidden ORDER BY expression columns.
// Expression evaluation errors (e.g. division by zero) are propagated to the
// caller instead of silently yielding NULL.
func (cat *Catalog) projectSelectedRow(fullRow []interface{}, selectCols []selectColInfo, stmt *query.SelectStmt, table *TableDef, args []interface{}, hasWindowFuncs bool) ([]interface{}, error) {
	if isIdentityProjection(selectCols, len(fullRow)) {
		return fullRow, nil
	}
	selectedRow := make([]interface{}, len(selectCols))
	for i, ci := range selectCols {
		if ci.isWindow {
			continue
		}
		if ci.index >= 0 && ci.index < len(fullRow) {
			selectedRow[i] = fullRow[ci.index]
		} else if ci.index == -1 && !ci.isAggregate {
			switch {
			case ci.originalExpr != nil:
				val, err := evaluateExpression(cat, fullRow, table.Columns, ci.originalExpr, args)
				if err != nil {
					// Columns containing embedded window functions are computed
					// later by evaluateWindowFunctions; a pre-pass evaluation
					// error here is expected and must not fail the query.
					if len(ci.embeddedWindows) > 0 {
						continue
					}
					return nil, err
				}
				selectedRow[i] = val
			case ci.orderByKey > 0:
				if obIdx := ci.orderByKey - 1; obIdx < len(stmt.OrderBy) {
					val, err := evaluateExpression(cat, fullRow, table.Columns, stmt.OrderBy[obIdx].Expr, args)
					if err != nil {
						return nil, err
					}
					selectedRow[i] = val
				}
			case selectItemExpr(stmt, ci, i) != nil:
				val, err := evaluateExpression(cat, fullRow, table.Columns, selectItemExpr(stmt, ci, i), args)
				if err != nil {
					if len(ci.embeddedWindows) > 0 {
						continue
					}
					return nil, err
				}
				selectedRow[i] = val
			}
		}
	}
	return selectedRow, nil
}

func (cat *Catalog) applyOuterQuery(stmt *query.SelectStmt, viewCols []string, viewRows [][]interface{}, args []interface{}, collations []string) ([]string, [][]interface{}, error) {
	columns, err := outerQueryColumns(stmt, viewCols, collations)
	if err != nil {
		return nil, nil, err
	}

	// Check if outer query has aggregates, also inside expressions
	// (COALESCE(SUM(x), 0), MAX(x) * 2) and in HAVING.
	hasAggregates := exprHasAggregate(stmt.Having)
	for _, col := range stmt.Columns {
		if exprHasAggregate(col) {
			hasAggregates = true
			break
		}
	}

	// Window functions over a derived-table result use the same window-aware
	// path as named CTEs; otherwise they would be projected as NULL.
	hasWindowFuncs := false
	for _, col := range stmt.Columns {
		if query.ExprContainsWindow(col) {
			hasWindowFuncs = true
			break
		}
	}
	if hasWindowFuncs && !hasAggregates && len(stmt.GroupBy) == 0 {
		return cat.executeCTEWindowQuery(stmt, args, &cteResultSet{columns: viewCols, rows: viewRows})
	}

	// Apply WHERE clause
	var filteredRows [][]interface{}
	if stmt.Where != nil {
		for _, row := range viewRows {
			matched, err := evaluateWhere(cat, row, columns, stmt.Where, args)
			if err != nil {
				return nil, nil, err
			}
			if !matched {
				continue
			}
			filteredRows = append(filteredRows, row)
		}
	} else {
		filteredRows = viewRows
	}

	// Handle aggregates or GROUP BY on the view result
	// Handle aggregates or GROUP BY on the view result
	if hasAggregates || len(stmt.GroupBy) > 0 {
		return cat.applyOuterQueryAggregates(stmt, filteredRows, columns, args)
	}
	return cat.applyOuterQueryProjection(stmt, filteredRows, viewCols, columns, args)
}

// outerQueryColumns checks an outer query's names and ORDER BY positions
// against a derived result's columns and returns the column definitions
// its expressions are evaluated with.
func outerQueryColumns(stmt *query.SelectStmt, viewCols []string, collations []string) ([]ColumnDef, error) {
	if stmt.From != nil && len(stmt.Joins) == 0 {
		// Unknown names are 1054 naming their clause, before ORDER BY
		// positions, as MySQL reports them (they failed per row as
		// 'field list', or not at all without rows).
		names := make(map[string]bool, len(viewCols))
		for _, c := range viewCols {
			names[strings.ToLower(c)] = true
		}
		if err := checkSourceColumnRefs(stmt, stmt.From, names); err != nil {
			return nil, err
		}
	}
	if err := checkOrdinalRefsOver(stmt, len(viewCols)); err != nil {
		return nil, err
	}
	// Build column definitions from view result columns
	columns := columnsWithCollations(viewCols, collations)
	for i := range columns {
		if columns[i].Type == "TEXT" {
			columns[i].Type = "" // only JSON columns are typed here
		}
	}
	return columns, nil
}

// applyOuterQueryAggregates handles the aggregate/GROUP BY path of applyOuterQuery.
func (cat *Catalog) applyOuterQueryAggregates(stmt *query.SelectStmt, filteredRows [][]interface{}, columns []ColumnDef, args []interface{}) ([]string, [][]interface{}, error) {
	written := stmt // ORDER BY positions count over this list (starredItemSlot)
	stmt, err := groupedResultStars(stmt, columns)
	if err != nil {
		return nil, nil, err
	}
	// A materialized derived result's rows meet a sort-based grouping in
	// the order MySQL's filesort by the group key leaves them
	// (catalog_derived_group_sort.go).
	filteredRows = materializedGroupInput(stmt, filteredRows, columns)
	returnCols := outerAggregateColumnNames(stmt)
	if written != stmt {
		// The engine names unaliased items after their text only when the
		// result is as wide as the written select list (resultColumnNames),
		// which a star widened: name them here (#88).
		for i, text := range stmt.ColumnText {
			if text != "" && i < len(returnCols) {
				returnCols[i] = text
			}
		}
	}

	// Group rows if GROUP BY is present
	type rowGroup struct {
		key  string
		rows [][]interface{}
	}
	var groups []rowGroup

	if len(stmt.GroupBy) > 0 {
		groupMap := make(map[string]int)
		for _, row := range filteredRows {
			groupKey := cat.outerGroupKey(stmt, row, columns, args)
			if idx, exists := groupMap[groupKey]; exists {
				groups[idx].rows = append(groups[idx].rows, row)
			} else {
				groupMap[groupKey] = len(groups)
				groups = append(groups, rowGroup{key: groupKey, rows: [][]interface{}{row}})
			}
		}
	} else {
		// Single group: all rows
		groups = []rowGroup{{key: "", rows: filteredRows}}
	}

	// Compute aggregates for each group
	var resultRows [][]interface{}
	var resultGroups [][][]interface{}
	round := derivedGroupRounds(stmt)
	for _, group := range groups {
		resultRow := make([]interface{}, len(stmt.Columns))
		for i, col := range stmt.Columns {
			actual := col
			if ae, ok := col.(*query.AliasExpr); ok {
				actual = ae.Expr
			}
			if query.ExprContainsWindow(actual) {
				// Window items are computed over the groups after HAVING
				// (derivedGroupWindows, catalog_derived_group_window.go).
				continue
			}
			if fc, ok := actual.(*query.FunctionCall); ok && isAggregateCall(fc) {
				fn := toUpperFast(fc.Name)
				val, err := cat.computeGroupedViewAggregate(fn, fc, group.rows, columns, args, round)
				if err != nil {
					return nil, nil, err
				}
				resultRow[i] = val
			} else if exprHasAggregate(actual) {
				// Aggregates inside an expression: COALESCE(SUM(x), 0).
				val, err := cat.evaluateExprWithGroupAggregatesJoin(actual, group.rows, columns, args)
				if err != nil {
					return nil, nil, err
				}
				resultRow[i] = val
			} else {
				// Non-aggregate column: its value in the group's first row;
				// with no rows (an aggregate over nothing), every column is
				// NULL and constants keep their value, as in MySQL.
				src := make([]interface{}, len(columns))
				if len(group.rows) > 0 {
					src = group.rows[0]
				}
				val, err := evaluateExpression(cat, src, columns, actual, args)
				if err == nil {
					resultRow[i] = val
				}
			}
		}
		resultRows = append(resultRows, resultRow)
		resultGroups = append(resultGroups, group.rows)
	}

	// HAVING and ORDER BY see the result columns (SELECT aliases) and the
	// group's source columns, with their aggregates computed over the group
	// (HAVING SUM(x) > 1 needs no SUM(x) in the SELECT list).
	evalColumns := make([]ColumnDef, 0, len(returnCols)+len(columns))
	for _, name := range returnCols {
		evalColumns = append(evalColumns, ColumnDef{Name: name})
	}
	evalColumns = append(evalColumns, columns...)
	groupExpr := func(expr query.Expression, idx int) (interface{}, error) {
		row := append(append(make([]interface{}, 0, len(evalColumns)), resultRows[idx]...), make([]interface{}, len(columns))...)
		if len(resultGroups[idx]) > 0 {
			copy(row[len(returnCols):], resultGroups[idx][0])
		}
		if exprHasAggregate(expr) {
			aggs, err := cat.computeAggregatesForExpr(expr, resultGroups[idx], columns, args)
			if err != nil {
				return nil, err
			}
			expr = replaceAggregatesInExpr(expr, aggs)
		}
		return evaluateExpression(cat, row, evalColumns, expr, args)
	}

	// Apply HAVING filter
	if stmt.Having != nil {
		var havingRows [][]interface{}
		var havingGroups [][][]interface{}
		for i := range resultRows {
			v, err := groupExpr(stmt.Having, i)
			if err != nil {
				return nil, nil, err
			}
			if toBool(v) {
				havingRows = append(havingRows, resultRows[i])
				havingGroups = append(havingGroups, resultGroups[i])
			}
		}
		resultRows, resultGroups = havingRows, havingGroups
	}

	// Window functions over the groups HAVING kept, before ORDER BY,
	// DISTINCT and LIMIT (#67).
	resultRows, resultGroups, err = cat.derivedGroupWindows(stmt, resultRows, resultGroups, columns, args)
	if err != nil {
		return nil, nil, err
	}

	// Apply ORDER BY (a case-insensitive derived column sorts folded)
	if len(stmt.OrderBy) > 0 && len(resultRows) > 1 {
		folds := make([]foldKind, len(stmt.OrderBy))
		slots := make([]int, len(stmt.OrderBy))
		for k, ob := range stmt.OrderBy {
			folds[k] = cat.exprFolds(ob.Expr, columns)
			if written != stmt {
				slots[k] = starredItemSlot(written, ob.Expr, len(returnCols))
			} else {
				slots[k] = outerItemSlot(stmt, ob.Expr, len(returnCols))
			}
		}
		keys := make([][]interface{}, len(resultRows))
		for i := range resultRows {
			keys[i] = make([]interface{}, len(stmt.OrderBy))
			for k, ob := range stmt.OrderBy {
				var v interface{}
				if j := slots[k]; j >= 0 && j < len(resultRows[i]) {
					v = resultRows[i][j] // a position's own select item (#81)
				} else if v, err = groupExpr(ob.Expr, i); err != nil {
					return nil, nil, err
				}
				keys[i][k] = folds[k].fold(v)
			}
		}
		order := make([]int, len(resultRows))
		for i := range order {
			order[i] = i
		}
		sort.SliceStable(order, func(a, b int) bool {
			for k, ob := range stmt.OrderBy {
				cmp := compareValues(keys[order[a]][k], keys[order[b]][k])
				if ob.Desc {
					cmp = -cmp
				}
				if cmp != 0 {
					return cmp < 0
				}
			}
			return false
		})
		sorted := make([][]interface{}, len(resultRows))
		for i, j := range order {
			sorted[i] = resultRows[j]
		}
		resultRows = sorted
	}

	// SELECT DISTINCT over the groups: rows repeating an earlier one are
	// dropped, after ORDER BY and before LIMIT (the DISTINCT of a grouped
	// query over a derived table was ignored).
	if stmt.Distinct {
		resultRows = cat.applyDistinct(resultRows)
	}

	resultRows = outerLimitOffset(stmt, resultRows, args)

	return returnCols, resultRows, nil

}

// expandedOrderPositions gives back the positions of ORDER BY keys that
// resolvePositionalRefs turned into a select item's own node, when a star
// precedes items in the select list (#92). The position n named written
// item n, but MySQL counts positions over the expanded columns: SELECT
// x.*, 'a' FROM (SELECT v, w ...) x ORDER BY 2 sorts by the star's w, not
// by 'a'. A key that is item i's node (or the n + 0 wrapper of a number
// item, starredItemSlot) becomes the number i + 1 again, which the
// projection's positional ORDER BY resolves over the expanded columns.
// Other keys, aliases and expressions included, are new nodes and stay.
func expandedOrderPositions(stmt *query.SelectStmt) *query.SelectStmt {
	if len(stmt.OrderBy) == 0 {
		return stmt
	}
	starAt := -1
	for i, col := range stmt.Columns {
		if _, ok := unaliased(col).(*query.StarExpr); ok {
			starAt = i
			break
		}
	}
	if starAt < 0 {
		return stmt
	}
	var orderBy []*query.OrderByExpr
	for k, ob := range stmt.OrderBy {
		i := starredItemSlot(stmt, ob.Expr, len(stmt.Columns))
		if _, ordinal := query.OrdinalPosition(ob.Expr); ordinal || i <= starAt {
			continue // a kept number, a star, or an item before the stars
		}
		if orderBy == nil {
			orderBy = append([]*query.OrderByExpr(nil), stmt.OrderBy...)
		}
		pos := &query.NumberLiteral{Value: float64(i + 1), Raw: strconv.Itoa(i + 1)}
		orderBy[k] = &query.OrderByExpr{Expr: pos, Desc: ob.Desc, NullsFirst: ob.NullsFirst, NullsSpecified: ob.NullsSpecified}
	}
	if orderBy == nil {
		return stmt
	}
	cp := *stmt
	cp.OrderBy = orderBy
	return &cp
}

// starredItemSlot is outerItemSlot for a select list with stars, given
// before they were expanded (#86). resolvePositionalRefs resolves ORDER BY
// n over that list: a position naming a star or past the list's end stays
// the number n, and one naming item n is that item's own node. MySQL
// counts positions over the expanded columns, so both name result column
// n - 1: SELECT x.*, x.v FROM (SELECT v, w ...) x ... ORDER BY 2 sorts by
// the star's w, not by x.v. Positions past the expanded width were
// refused before (checkOrdinalRefsOver).
func starredItemSlot(written *query.SelectStmt, expr query.Expression, width int) int {
	if n, ok := query.OrdinalPosition(expr); ok {
		if n >= 1 && n <= width {
			return n - 1
		}
		return -1
	}
	// A number item comes back wrapped as n + 0 (notAnOrdinal) around
	// its own literal.
	inner := expr
	if be, ok := expr.(*query.BinaryExpr); ok && be.Operator == query.TokenPlus {
		if z, ok := be.Right.(*query.NumberLiteral); ok && z.Raw == "0" {
			if _, ok := be.Left.(*query.NumberLiteral); ok {
				inner = be.Left
			}
		}
	}
	for i, col := range written.Columns {
		if i < width && (unaliased(col) == expr || unaliased(col) == inner) {
			return i
		}
	}
	return -1
}

// outerItemSlot returns the result column of the select item whose column
// reference node is expr, or -1. resolvePositionalRefs rewrites ORDER BY n
// to the n-th item's own node (#65), and evaluated by name over a grouped
// derived result, SELECT v AS w, w AS v FROM (...) d GROUP BY d.v, d.w
// ORDER BY 1 read the alias v (#81). Without stars the items are the
// result columns in order; with one the slots are not known here.
func outerItemSlot(stmt *query.SelectStmt, expr query.Expression, width int) int {
	switch expr.(type) {
	case *query.Identifier, *query.QualifiedIdentifier:
	default:
		return -1
	}
	if len(stmt.Columns) != width {
		return -1
	}
	for i, col := range stmt.Columns {
		switch c := col.(type) {
		case *query.StarExpr:
			return -1
		case *query.AliasExpr:
			if c.Expr == expr {
				return i
			}
		default:
			if col == expr {
				return i
			}
		}
	}
	return -1
}

// applyOuterQueryProjection handles the non-aggregate projection path of applyOuterQuery.
func (cat *Catalog) applyOuterQueryProjection(stmt *query.SelectStmt, filteredRows [][]interface{}, viewCols []string, columns []ColumnDef, args []interface{}) ([]string, [][]interface{}, error) {
	stmt = expandedOrderPositions(stmt)
	// Project columns
	var returnCols []string
	var resultRows [][]interface{}

	// Build column mapping
	type colMapping struct {
		name    string
		viewIdx int // -1 if needs evaluation
		srcCol  int // index into stmt.Columns this mapping came from
	}
	var mappings []colMapping

	for srcIdx, col := range stmt.Columns {
		aliasName := ""
		actual := col
		if ae, ok := col.(*query.AliasExpr); ok {
			aliasName = ae.Alias
			actual = ae.Expr
		}
		switch c := actual.(type) {
		case *query.StarExpr:
			for j, name := range viewCols {
				mappings = append(mappings, colMapping{name: name, viewIdx: j, srcCol: srcIdx})
			}
		case *query.Identifier:
			found := false
			for j, name := range viewCols {
				if strings.EqualFold(name, c.Name) {
					displayName := name
					if aliasName != "" {
						displayName = aliasName
					}
					mappings = append(mappings, colMapping{name: displayName, viewIdx: j, srcCol: srcIdx})
					found = true
					break
				}
			}
			if !found {
				mappings = append(mappings, colMapping{name: c.Name, viewIdx: -1, srcCol: srcIdx})
			}
		case *query.QualifiedIdentifier:
			// alias.column over a derived table / view result: resolve by the
			// column part. Previously this fell through to the generic
			// expression branch and the output column was named "expr", so an
			// outer query selecting d.col lost the column name entirely.
			found := false
			for j, name := range viewCols {
				if strings.EqualFold(name, c.Column) {
					displayName := name
					if aliasName != "" {
						displayName = aliasName
					}
					mappings = append(mappings, colMapping{name: displayName, viewIdx: j, srcCol: srcIdx})
					found = true
					break
				}
			}
			if !found {
				mappings = append(mappings, colMapping{name: c.Column, viewIdx: -1, srcCol: srcIdx})
			}
		default:
			name := "expr"
			if aliasName != "" {
				name = aliasName
			}
			mappings = append(mappings, colMapping{name: name, viewIdx: -1, srcCol: srcIdx})
		}
	}

	returnCols = make([]string, len(mappings))
	for i, m := range mappings {
		returnCols[i] = m.name
	}
	if len(mappings) != len(stmt.Columns) {
		// The engine names unaliased items after their text only when the
		// result is as wide as the written select list (resultColumnNames),
		// which a star widened: name them here, as the grouped path does
		// (#88, #90). Only the returned names change; ORDER BY keeps
		// resolving names over the mappings.
		for i, m := range mappings {
			if m.viewIdx >= 0 || m.srcCol >= len(stmt.ColumnText) {
				continue
			}
			if _, aliased := stmt.Columns[m.srcCol].(*query.AliasExpr); aliased {
				continue
			}
			if text := stmt.ColumnText[m.srcCol]; text != "" {
				returnCols[i] = text
			}
		}
	}

	for _, row := range filteredRows {
		resultRow := make([]interface{}, len(mappings))
		for i, m := range mappings {
			if m.viewIdx >= 0 && m.viewIdx < len(row) {
				resultRow[i] = row[m.viewIdx]
			} else if m.srcCol >= 0 && m.srcCol < len(stmt.Columns) {
				// Evaluate expression against view row. Index stmt.Columns by the
				// mapping's source-column index, NOT by the mapping index i: a
				// `*` expands to several mappings, so i can exceed len(stmt.Columns)
				// (which previously panicked for e.g. `SELECT *, a+b FROM (...)`).
				val, err := evaluateExpression(cat, row, columns, stmt.Columns[m.srcCol], args)
				if err != nil {
					// Propagate evaluation errors (e.g. division by zero,
					// unknown column) instead of silently projecting NULL —
					// unless the column embeds a window function, which is
					// computed later.
					if query.ExprContainsWindow(stmt.Columns[m.srcCol]) {
						continue
					}
					return nil, nil, err
				}
				resultRow[i] = val
			}
		}
		resultRows = append(resultRows, resultRow)
	}

	// Build selectColInfo for ORDER BY. Each column keeps the select item
	// it came from (sourceExpr; none for a star's columns), so a position
	// resolvePositionalRefs rewrote to its item's node finds that slot and
	// a qualified key passes over an item aliasing another expression
	// under its column's name (#72): SELECT v AS w, w AS v FROM (...) d
	// ORDER BY 1 sorts by v and ORDER BY d.w by the source's w, as both
	// pins do.
	selectCols := make([]selectColInfo, len(mappings))
	for i, m := range mappings {
		selectCols[i] = selectColInfo{name: m.name, index: i}
		if m.srcCol >= 0 && m.srcCol < len(stmt.Columns) {
			item := stmt.Columns[m.srcCol]
			if ae, ok := item.(*query.AliasExpr); ok {
				item = ae.Expr
			}
			if _, isStar := item.(*query.StarExpr); !isStar {
				selectCols[i].sourceExpr = item
			}
		}
	}

	// Add hidden ORDER BY columns for items that are not result columns:
	// a column of the derived table or view, or any other expression
	// (UPPER(x), BINARY x, d.col), evaluated on each row. Expressions used
	// to be skipped silently, so ORDER BY BINARY table_name over
	// information_schema (Prisma's introspection) returned unsorted rows.
	hiddenViewOrderByCols := 0
	for obIdx, ob := range stmt.OrderBy {
		if idx := resolveOrderByColumnIndex(ob.Expr, obIdx, selectCols); idx >= 0 && !qualifiedKeyAliased(ob.Expr, selectCols[idx]) {
			continue
		}
		if ident, ok := ob.Expr.(*query.Identifier); ok {
			added := false
			for j, vc := range viewCols {
				if strings.EqualFold(vc, ident.Name) {
					selectCols = append(selectCols, selectColInfo{name: vc, index: len(mappings) + hiddenViewOrderByCols})
					for k := range resultRows {
						if j < len(filteredRows[k]) {
							resultRows[k] = append(resultRows[k], filteredRows[k][j])
						}
					}
					hiddenViewOrderByCols++
					added = true
					break
				}
			}
			if added {
				continue
			}
		}
		selectCols = append(selectCols, selectColInfo{name: "__orderby_" + strconv.Itoa(obIdx), index: len(mappings) + hiddenViewOrderByCols, orderByKey: obIdx + 1})
		for k := range resultRows {
			val, err := evaluateExpression(cat, filteredRows[k], columns, ob.Expr, args)
			if err != nil {
				return nil, nil, fmt.Errorf("ORDER BY: %w", err)
			}
			resultRows[k] = append(resultRows[k], val)
		}
		hiddenViewOrderByCols++
	}

	// Apply ORDER BY (a case-insensitive derived column sorts folded, a
	// JSON one in JSON order)
	if len(stmt.OrderBy) > 0 {
		cat.markOrderByFolds(stmt, selectCols, columns)
		cat.markOrderByJSON(stmt, selectCols, columns)
		resultRows = cat.applyOrderBy(resultRows, selectCols, stmt.OrderBy)
	}

	// Strip hidden ORDER BY columns
	if hiddenViewOrderByCols > 0 {
		visibleCount := len(mappings)
		for i, row := range resultRows {
			if len(row) > visibleCount {
				resultRows[i] = row[:visibleCount]
			}
		}
	}

	// Apply DISTINCT (case variants of case-insensitive columns are one value)
	if stmt.Distinct {
		resultRows = cat.applyDistinctFolding(resultRows, outerColumnFolds(stmt, columns))
	}

	// Apply OFFSET
	if stmt.Offset != nil {
		offsetVal, err := evaluateExpression(cat, nil, nil, stmt.Offset, args)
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

	// Apply LIMIT
	if stmt.Limit != nil {
		limitVal, err := evaluateExpression(cat, nil, nil, stmt.Limit, args)
		if err == nil {
			if limit, ok := toInt(limitVal); ok && limit >= 0 && int(limit) <= len(resultRows) {
				resultRows = resultRows[:limit]
			}
		}
	}

	return returnCols, resultRows, nil
}

// qualifiedKeyAliased reports whether the ORDER BY key expr is a
// qualified column reference that resolved to a result column standing
// for another expression under the column's name (`v AS w` for d.w): the
// key is the source column, evaluated per row as a hidden key (#72), which
// resolveOrderByColumnIndex then prefers to the alias.
func qualifiedKeyAliased(expr query.Expression, ci selectColInfo) bool {
	q, ok := expr.(*query.QualifiedIdentifier)
	return ok && ci.aliasesOther(q.Column)
}

func (cat *Catalog) computeViewAggregate(fn string, fc *query.FunctionCall, rows [][]interface{}, columns []ColumnDef, args []interface{}) (interface{}, error) {
	return cat.computeGroupedViewAggregate(fn, fc, rows, columns, args, false)
}

// computeGroupedViewAggregate is computeViewAggregate with round: SUM/AVG
// arguments added rounded to their scale (derivedGroupRounds).
func (cat *Catalog) computeGroupedViewAggregate(fn string, fc *query.FunctionCall, rows [][]interface{}, columns []ColumnDef, args []interface{}, round bool) (interface{}, error) {
	v, err := cat.computeViewAggregateValue(fn, fc, rows, columns, args, round)
	if err == nil {
		err = aggregateFailureErr(v)
	}
	if err != nil {
		return nil, err
	}
	return v, nil
}

func (cat *Catalog) computeViewAggregateValue(fn string, fc *query.FunctionCall, rows [][]interface{}, columns []ColumnDef, args []interface{}, round bool) (interface{}, error) {
	aggregateRows, err := cat.aggregateRowsForFunction(fc, rows, columns, args)
	if err != nil {
		return nil, err
	}
	// DISTINCT aggregates (e.g. over a derived table): materialize the argument
	// values and reduce through the shared distinct-aware path so COUNT/SUM/AVG
	// deduplicate. MIN/MAX are unaffected by dedup; GROUP_CONCAT dedups members.
	if fc.Distinct && len(fc.Args) > 0 {
		if _, isStar := fc.Args[0].(*query.StarExpr); !isStar {
			values := make([]interface{}, 0, len(aggregateRows))
			// COUNT(DISTINCT x) counts case variants of a case-insensitive x once.
			fold := foldNone
			if fn == "COUNT" {
				fold = cat.exprFolds(fc.Args[0], columns)
			}
			ev := &EvalContext{Catalog: cat, Columns: columns}
			for _, row := range aggregateRows {
				val, err := evaluateExpression(cat, row, columns, fc.Args[0], args)
				if err == nil {
					if fn == "GROUP_CONCAT" && val != nil {
						val = query.StringContextText(fc.Args[0], val, ev)
					}
					values = append(values, fold.fold(val))
				}
			}
			// A DOUBLE argument sums in floats, its values in ascending
			// order (sortedDistinctNumbers).
			scale, scaleOK := cat.aggregateArgScale(fc.Args[0], columns)
			return reduceBasicAggregateScaled(fn, values, len(aggregateRows), false, true, cat.groupConcatSeparatorForRows(fc, aggregateRows, columns, args), (fn == "SUM" || fn == "AVG") && cat.approxAggregateArg(fc, columns), scale, scaleOK), nil
		}
	}
	switch fn {
	case "COUNT":
		if len(fc.Args) > 0 {
			if _, ok := fc.Args[0].(*query.StarExpr); ok {
				return int64(len(aggregateRows)), nil
			}
			// COUNT(col) - count non-null
			count := int64(0)
			for _, row := range aggregateRows {
				val, err := evaluateExpression(cat, row, columns, fc.Args[0], args)
				if err == nil && val != nil {
					count++
				}
			}
			return count, nil
		}
		return int64(len(aggregateRows)), nil
	case "SUM":
		sacc := sumAccumulator{approx: cat.approxAggregateArg(fc, columns), roundArg: round, quiet: cat.quietFnArg(fc, columns)}
		if len(fc.Args) > 0 {
			sacc.declScale, sacc.hasDecl = cat.aggregateArgScale(fc.Args[0], columns)
		}
		for _, row := range aggregateRows {
			if len(fc.Args) > 0 {
				val, err := evaluateExpression(cat, row, columns, fc.Args[0], args)
				if err == nil && val != nil {
					sacc.add(val)
				}
			}
		}
		return sacc.result(), nil
	case "AVG":
		acc := sumAccumulator{approx: cat.approxAggregateArg(fc, columns), roundArg: round, quiet: cat.quietFnArg(fc, columns)}
		if len(fc.Args) > 0 {
			acc.declScale, acc.hasDecl = cat.aggregateArgScale(fc.Args[0], columns)
		}
		var count int64
		for _, row := range aggregateRows {
			if len(fc.Args) > 0 {
				val, err := evaluateExpression(cat, row, columns, fc.Args[0], args)
				if err == nil && val != nil {
					if _, ok := toFloat64(quietArithmeticOperand(val)); ok {
						acc.add(val)
						count++
					}
				}
			}
		}
		return acc.average(count), nil
	case "MIN":
		var minVal interface{}
		folds := cat.argFolds(fc, columns)
		for _, row := range aggregateRows {
			if len(fc.Args) > 0 {
				val, err := evaluateExpression(cat, row, columns, fc.Args[0], args)
				if err == nil && val != nil {
					if minVal == nil || minMaxCompare(folds, val, minVal) < 0 {
						minVal = val
					}
				}
			}
		}
		return minVal, nil
	case "MAX":
		var maxVal interface{}
		folds := cat.argFolds(fc, columns)
		for _, row := range aggregateRows {
			if len(fc.Args) > 0 {
				val, err := evaluateExpression(cat, row, columns, fc.Args[0], args)
				if err == nil && val != nil {
					if maxVal == nil || minMaxCompare(folds, val, maxVal) > 0 {
						maxVal = val
					}
				}
			}
		}
		return maxVal, nil
	case "GROUP_CONCAT":
		var parts []string
		ev := &EvalContext{Catalog: cat, Columns: columns}
		for _, row := range aggregateRows {
			if len(fc.Args) > 0 {
				val, err := evaluateExpression(cat, row, columns, fc.Args[0], args)
				if err == nil && val != nil {
					// A DECIMAL at its scale, a FLOAT as a float (as
					// CONCAT writes them).
					parts = append(parts, ValueToStringKey(query.StringContextText(fc.Args[0], val, ev)))
				}
			}
		}
		if len(parts) > 0 {
			return capGroupConcat(parts, cat.groupConcatSeparatorForRows(fc, aggregateRows, columns, args)), nil
		}
		return nil, nil
	case "JSON_ARRAYAGG":
		values := make([]interface{}, 0, len(aggregateRows))
		for _, row := range aggregateRows {
			if len(fc.Args) > 0 {
				val, err := evaluateJSONValueArg(cat, row, columns, fc.Args[0], args)
				if err == nil {
					values = append(values, val)
				}
			}
		}
		return reduceBasicAggregate(fn, values, len(aggregateRows), false, false), nil
	case "ST_COLLECT":
		values := make([]interface{}, 0, len(aggregateRows))
		for _, row := range aggregateRows {
			if len(fc.Args) > 0 {
				val, err := evaluateExpression(cat, row, columns, fc.Args[0], args)
				if err != nil {
					return nil, err
				}
				values = append(values, val)
			}
		}
		return reduceBasicAggregate(fn, values, len(aggregateRows), false, false), nil
	case "JSON_OBJECTAGG":
		values := make([]interface{}, 0, len(aggregateRows))
		for _, row := range aggregateRows {
			val, ok := cat.collectAggregateInput(selectColInfo{
				aggregateType: "JSON_OBJECTAGG",
				aggregateArgs: fc.Args,
			}, row, columns, args, func() (interface{}, bool) {
				return nil, false
			})
			if ok {
				values = append(values, val)
			}
		}
		return reduceBasicAggregate(fn, values, len(aggregateRows), false, false), nil
	case "STDDEV", "STDDEV_POP", "STDDEV_SAMP", "STD", "VARIANCE", "VAR_POP", "VAR_SAMP", "BIT_AND", "BIT_OR", "BIT_XOR":
		var values []interface{}
		for _, row := range aggregateRows {
			if len(fc.Args) > 0 {
				val, err := evaluateExpression(cat, row, columns, fc.Args[0], args)
				if err == nil {
					values = append(values, val)
				}
			}
		}
		if isBitAggregate(fn) && len(fc.Args) > 0 {
			if n, binary := cat.binaryBitAggregateLen(fc.Args[0], columns); binary {
				v := bitAggregateValue(values, fn, false, true, n)
				if err := aggregateFailureErr(v); err != nil {
					return nil, err
				}
				return v, nil
			}
		}
		return computeStdevVar(values, fn, cat.approxAggregateArg(fc, columns)), nil
	}
	return nil, nil
}

// distinctColumnValues counts the distinct non-NULL values of column col
// in rows (the hash key's buckets; more is more selective).
func distinctColumnValues(rows [][]interface{}, col int) int {
	seen := make(map[string]struct{}, 64)
	for _, r := range rows {
		if col < len(r) && r[col] != nil {
			seen[hashJoinKey(r[col])] = struct{}{}
		}
	}
	return len(seen)
}

// firstJoinValue is the first non-NULL value of column col in rows.
func firstJoinValue(rows [][]interface{}, col int) interface{} {
	if col < 0 {
		return nil
	}
	for _, r := range rows {
		if col < len(r) && r[col] != nil {
			return r[col]
		}
	}
	return nil
}

// joinHashTable buckets a hash join's right rows by key hash: head holds
// each hash's first row + 1, next each row's next row + 1 under the same
// hash (0 ends a chain). A slice per key cost 32 bytes more per row.
type joinHashTable struct {
	head map[uint64]int
	next []int
}

// joinHashSeed seeds the hash join's key hashes.
var joinHashSeed = maphash.MakeSeed()

// joinValueKinds records whether a join side's values include text and
// numbers.
type joinValueKinds struct{ text, number bool }

func (k *joinValueKinds) add(v interface{}) {
	switch v.(type) {
	case string, StringBox, []byte:
		k.text = true
	case int64, int, int32, uint64, float64, query.Decimal, bool:
		k.number = true
	}
}

func (k *joinValueKinds) addAll(vs []interface{}) {
	for _, v := range vs {
		k.add(v)
		if k.text && k.number {
			return
		}
	}
}

// textJoinedWithDate is the limits of the DATE, DATETIME or TIMESTAMP
// column of a join of it with a text column, else nil.
func textJoinedWithDate(left []ColumnDef, li int, right []ColumnDef, ri int) *declaredLimits {
	if li < 0 || li >= len(left) || ri < 0 || ri >= len(right) {
		return nil
	}
	l, r := &left[li], &right[ri]
	switch {
	case temporalColumnBase(l) != "" && columnTakesCollation(r):
		return declaredLimitsFor(l.SQLType)
	case temporalColumnBase(r) != "" && columnTakesCollation(l):
		return declaredLimitsFor(r.SQLType)
	}
	return nil
}

// joinDateText is a joined text value read as the date column's type
// (canonicalTemporalText), or v when it is no date.
func joinDateText(v interface{}, l *declaredLimits) interface{} {
	var s string
	switch x := v.(type) {
	case string:
		s = x
	case StringBox:
		s = x.String()
	default:
		return v
	}
	if out, ok := textDateOperand(s, l); ok {
		return out
	}
	return v
}

// textDateOperand is s compared with a value of a DATE, DATETIME or
// TIMESTAMP column (limits l) that is no constant, as MySQL reads it: in
// the column's canonical form, and against a DATE by its date only
// ('2024-01-02 10:11:12' and '20240102101112' equal 2024-01-02).
func textDateOperand(s string, l *declaredLimits) (string, bool) {
	if l.temporal == temporalDate {
		if out, ok := canonicalTemporalText(s, declaredLimitsFor("DATETIME(6)")); ok && len(out) >= 10 {
			return out[:10], true
		}
		return "", false
	}
	return canonicalTemporalText(s, l)
}

// numberAgainstText reports a join of a number with text, which MySQL
// compares as numbers.
func numberAgainstText(a, b interface{}) bool {
	text := func(v interface{}) bool {
		switch v.(type) {
		case string, StringBox, []byte:
			return true
		}
		return false
	}
	number := func(v interface{}) bool {
		switch v.(type) {
		case int64, int, int32, uint64, float64, query.Decimal:
			return true
		}
		return false
	}
	return (text(a) && number(b)) || (number(a) && text(b))
}

// emptyStringItem reports a select item that is the empty string literal,
// which MySQL names with the empty name (no hex or introduced literal).
func emptyStringItem(col query.Expression) bool {
	sl, ok := col.(*query.StringLiteral)
	return ok && sl.Value == "" && !sl.Hex && sl.Introducer == ""
}
