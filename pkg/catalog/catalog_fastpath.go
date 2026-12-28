package catalog

import (
	"bytes"
	"fmt"
	"io"
	"math"
	"strings"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

func (cat *Catalog) tryCountStarFastPath(stmt *query.SelectStmt, args []interface{}, queryTime time.Time) ([]string, [][]interface{}, bool, error) {
	// Only works for: single COUNT(*), single table, no JOINs, no GROUP BY,
	// no subquery, no LIMIT/OFFSET (a prepare probe runs the statement with
	// LIMIT 0 and NULL parameters, which must not evaluate the WHERE).
	if len(stmt.Columns) != 1 || len(stmt.Joins) > 0 || len(stmt.GroupBy) > 0 || stmt.Having != nil ||
		stmt.Limit != nil || stmt.Offset != nil {
		return nil, nil, false, nil
	}
	if stmt.From.Subquery != nil || stmt.From.SubqueryStmt != nil {
		return nil, nil, false, nil
	}

	// Check if it's COUNT(*) or COUNT(<non-null literal>) (with optional alias).
	col := stmt.Columns[0]
	if ae, ok := col.(*query.AliasExpr); ok {
		col = ae.Expr
	}
	fc, ok := col.(*query.FunctionCall)
	if !ok || !strings.EqualFold(fc.Name, "COUNT") || len(fc.Args) != 1 {
		return nil, nil, false, nil
	}
	if fc.Filter != nil || fc.Distinct {
		return nil, nil, false, nil
	}
	colName := "COUNT(*)"
	switch arg := fc.Args[0].(type) {
	case *query.StarExpr:
	case *query.NumberLiteral, *query.StringLiteral, *query.BooleanLiteral:
		colName = fc.Name + "(" + exprToSQL(arg) + ")"
	default:
		return nil, nil, false, nil
	}

	// Get table and tree
	table, err := cat.getTableLocked(stmt.From.Name)
	if err != nil {
		return nil, nil, false, nil
	}
	if table.Partition != nil {
		// COUNT(*) of a whole partitioned table counts each partition
		// tree in place (it scanned and decoded every row: 180 ms of
		// 200,000). A moved row's tombstone is not live, so a key in two
		// trees counts once. Other shapes take the scan.
		if stmt.Where != nil || stmt.AsOf != nil || table.Type == "foreign" {
			return nil, nil, false, nil
		}
		if ts := cat.getCurrentTxn(); ts != nil && ts.pendingLen() > 0 && len(ts.pendingWriteMapsFor(table)) > 0 {
			return nil, nil, false, nil
		}
		if ae, ok := stmt.Columns[0].(*query.AliasExpr); ok {
			colName = ae.Alias
		}
		total := int64(0)
		for _, name := range table.getPartitionTreeNames() {
			tree, exists := cat.tableTrees[name]
			if !exists {
				continue
			}
			count, ok, err := countLiveRowsLocked(cat.tableTreeForRead(name, tree))
			if err != nil {
				return nil, nil, true, fmt.Errorf("count fast path: failed to scan table %s: %w", table.Name, err)
			}
			if !ok {
				return nil, nil, false, nil
			}
			total += count
		}
		cat.selectScans.Add(1)
		return []string{colName}, [][]interface{}{{total}}, true, nil
	}
	tree, exists := cat.tableTrees[stmt.From.Name]
	if !exists {
		return nil, nil, false, nil
	}
	tree = cat.tableTreeForRead(stmt.From.Name, tree)

	// If there are pending buffered writes for this table, the fast path
	// will miss uncommitted INSERT/UPDATE/DELETE. Fall back to normal scan
	// so read-your-writes works correctly.
	if ts := cat.getCurrentTxn(); ts != nil && ts.pendingLen() > 0 {
		if _, ok := ts.getPendingWriteMap()[stmt.From.Name]; ok {
			return nil, nil, false, nil
		}
	}

	if ae, ok := stmt.Columns[0].(*query.AliasExpr); ok {
		colName = ae.Alias
	}
	// Rows are decoded for the WHERE only: the columns it reads
	// (catalog_scan_columns.go), into one reused row.
	dec := newPrunedRowDecoder(len(table.Columns), cat.scanReadColumns(stmt, table, nil))

	// An index on the WHERE condition (WHERE col = ?) gives the candidate
	// rows; counting used to scan the whole table even when the same
	// condition made SELECT * an index lookup. The index holds current
	// values, so AS OF queries keep the scan.
	if stmt.Where != nil && stmt.AsOf == nil {
		if n, ok, err := cat.countIndexEquality(table, stmt.From.Alias, stmt.Where, args); err != nil {
			return nil, nil, true, err
		} else if ok {
			return []string{colName}, [][]interface{}{{n}}, true, nil
		}
		keys, useIndex, err := cat.useIndexForQueryWithArgs(stmt.From.Name, stmt.Where, args, stmt.From.Alias)
		if err != nil {
			return nil, nil, true, err
		}
		if useIndex {
			count := int64(0)
			for _, key := range keys {
				valueData, err := tree.Get([]byte(key))
				if err != nil {
					continue // listed by the index, gone from the table
				}
				matched, err := cat.countRowMatches(table, dec, valueData, stmt.Where, args, queryTime)
				if err != nil {
					return nil, nil, true, err
				}
				if matched {
					count++
				}
			}
			return []string{colName}, [][]interface{}{{count}}, true, nil
		}
	}

	// Count rows by iterating B-tree keys
	cat.selectScans.Add(1)
	if stmt.Where == nil && stmt.AsOf == nil {
		if count, ok, err := countLiveRowsLocked(tree); err != nil {
			return nil, nil, true, fmt.Errorf("count fast path: failed to scan table %s: %w", table.Name, err)
		} else if ok {
			return []string{colName}, [][]interface{}{{count}}, true, nil
		}
	}
	// A count does not depend on row order.
	iter, err := scanUnordered(tree)
	if err != nil {
		return nil, nil, true, fmt.Errorf("count fast path: failed to scan table %s: %w", table.Name, err)
	}

	count := int64(0)
	hasWhere := stmt.Where != nil
	hasTemporalQuery := stmt.AsOf != nil

	for iter.HasNext() {
		key, valueData, err := iter.Next()
		if err != nil {
			iter.Close()
			return nil, nil, true, fmt.Errorf("count fast path: failed to read row in table %s: %w", table.Name, err)
		}
		if key == nil {
			break
		}

		if !hasWhere && !hasTemporalQuery {
			// Fast path: no WHERE, no AS OF — skip all decoding, just count keys
			// Soft-deleted rows still have B-tree entries, so we need a minimal check
			// But for non-temporal queries, all live rows are visible
			if live, ok := rowLiveFast(valueData); ok {
				if live {
					count++
				}
				continue
			}
			// Fallback to full decode for edge cases
			_, live, err := decodeLiveRow(valueData, len(table.Columns))
			if err != nil {
				iter.Close()
				return nil, nil, true, fmt.Errorf("count fast path: failed to decode row in table %s: %w", table.Name, err)
			}
			if live {
				count++
			}
		} else if hasWhere {
			// WHERE clause requires row data
			matched, err := cat.countRowMatches(table, dec, valueData, stmt.Where, args, queryTime)
			if err != nil {
				iter.Close()
				return nil, nil, true, err
			}
			if matched {
				count++
			}
		} else {
			// AS OF temporal query — need version check
			vrow, err := decodeVersionedRow(valueData, len(table.Columns))
			if err != nil {
				iter.Close()
				return nil, nil, true, fmt.Errorf("count fast path: failed to decode row in table %s: %w", table.Name, err)
			}
			if !vrow.Version.isVisibleAt(queryTime) {
				continue
			}
			count++
		}
	}
	iter.Close()

	return []string{colName}, [][]interface{}{{count}}, true, nil
}

// countRowMatches reports whether a stored row is visible at queryTime and
// satisfies where.
func (cat *Catalog) countRowMatches(table *TableDef, dec *prunedRowDecoder, valueData []byte, where query.Expression, args []interface{}, queryTime time.Time) (bool, error) {
	vrow, err := dec.decode(valueData)
	if err != nil {
		return false, fmt.Errorf("count fast path: failed to decode row in table %s: %w", table.Name, err)
	}
	if !vrow.Version.isVisibleAt(queryTime) {
		return false, nil
	}
	matched, err := evaluateWhere(cat, vrow.Data, table.Columns, where, args)
	if err != nil {
		return false, fmt.Errorf("count fast path: failed to evaluate WHERE for table %s: %w", table.Name, err)
	}
	return matched, nil
}

// bytesContainDeletedAt quickly checks if JSON data has a non-zero deleted_at.
// Returns true if "deleted_at" appears with a non-zero value (soft-deleted row).
// This avoids full JSON unmarshal for COUNT(*) fast path.
// trySimpleAggregateFastPath handles SELECT with only simple aggregates
// (SUM, AVG, MIN, MAX, COUNT) on a single table without GROUP BY/JOIN/subquery.
// Computes aggregates in a single streaming pass.
// topLevel is a whole statement (selectLockedInternal's canReleaseLock),
// which follows a covering index's order (ungroupedCoveringOrder).
func (cat *Catalog) trySimpleAggregateFastPath(stmt *query.SelectStmt, args []interface{}, topLevel bool) ([]string, [][]interface{}, bool, error) {
	// Requirements: no GROUP BY, no HAVING, no JOINs, no subquery, no ORDER BY, no LIMIT
	if len(stmt.GroupBy) > 0 || stmt.Having != nil || len(stmt.Joins) > 0 {
		return nil, nil, false, nil
	}
	if stmt.From == nil || stmt.From.Subquery != nil || stmt.From.SubqueryStmt != nil {
		return nil, nil, false, nil
	}
	if stmt.AsOf != nil || stmt.Limit != nil || len(stmt.OrderBy) > 0 {
		return nil, nil, false, nil
	}

	// All columns must be simple aggregates (no DISTINCT, no expression args)
	type aggSpec struct {
		funcName string // SUM, AVG, MIN, MAX, COUNT
		colName  string // column name or "*"
		colIdx   int    // column index in table
		alias    string // result column name
	}
	var specs []aggSpec

	for _, col := range stmt.Columns {
		actual := col
		alias := ""
		if ae, ok := col.(*query.AliasExpr); ok {
			alias = ae.Alias
			actual = ae.Expr
		}
		fc, ok := actual.(*query.FunctionCall)
		if !ok || len(fc.Args) != 1 {
			return nil, nil, false, nil
		}
		if fc.Filter != nil {
			return nil, nil, false, nil
		}
		funcName := toUpperFast(fc.Name)
		if funcName != "SUM" && funcName != "AVG" && funcName != "MIN" && funcName != "MAX" && funcName != "COUNT" {
			return nil, nil, false, nil
		}

		// DISTINCT aggregates are complex — fall back to normal path
		if fc.Distinct {
			return nil, nil, false, nil
		}

		colName := "*"
		if _, isStar := fc.Args[0].(*query.StarExpr); !isStar {
			if id, ok := fc.Args[0].(*query.Identifier); ok {
				colName = id.Name
			} else {
				return nil, nil, false, nil // expression arg, too complex
			}
		}
		if alias == "" {
			alias = funcName + "(" + colName + ")"
		}
		specs = append(specs, aggSpec{funcName: funcName, colName: colName, alias: alias})
	}

	if len(specs) == 0 {
		return nil, nil, false, nil
	}

	// Get table
	table, err := cat.getTableLocked(stmt.From.Name)
	if err != nil {
		return nil, nil, false, nil
	}
	// A partitioned table is read partition by partition, as the full
	// path reads it; with a WHERE the full path's lookups serve it.
	partitioned := table.Partition != nil
	if partitioned && (stmt.Where != nil || table.Type == "foreign") {
		return nil, nil, false, nil
	}
	if topLevel && cat.ungroupedCoveringOrder(table, stmt) != nil {
		return nil, nil, false, nil // a floating sum in a covering index's order
	}
	var (
		tree  btree.TreeStore
		parts []btree.TreeStore
	)
	if partitioned {
		for _, name := range table.getPartitionTreeNames() {
			pt, exists := cat.tableTrees[name]
			if !exists {
				return nil, nil, false, nil
			}
			parts = append(parts, cat.tableTreeForRead(name, pt))
		}
	} else {
		t, exists := cat.tableTrees[stmt.From.Name]
		if !exists {
			return nil, nil, false, nil
		}
		tree = cat.tableTreeForRead(stmt.From.Name, t)
	}

	// If there are pending buffered writes for this table, the fast path
	// will miss uncommitted INSERT/UPDATE/DELETE. Fall back to normal scan
	// so read-your-writes works correctly.
	if ts := cat.getCurrentTxn(); ts != nil && ts.pendingLen() > 0 {
		if _, ok := ts.getPendingWriteMap()[stmt.From.Name]; ok {
			return nil, nil, false, nil
		}
		if partitioned && len(ts.pendingWriteMapsFor(table)) > 0 {
			return nil, nil, false, nil
		}
	}

	// Resolve column indices
	for i := range specs {
		if specs[i].colName != "*" {
			specs[i].colIdx = table.GetColumnIndex(specs[i].colName)
			if specs[i].colIdx < 0 {
				return nil, nil, false, nil
			}
		}
	}

	// MIN/MAX of an integer primary key or an ordered non-folded text/datetime
	// secondary index without WHERE: read the extreme key in O(log N) instead
	// of scanning the whole table.
	if stmt.Where == nil {
		allExtremes := true
		for _, spec := range specs {
			if spec.funcName != "MIN" && spec.funcName != "MAX" {
				allExtremes = false
				break
			}
		}
		if allExtremes {
			colNames := make([]string, len(specs))
			resultRow := make([]interface{}, len(specs))
			for i, spec := range specs {
				var (
					v  interface{}
					ok bool
				)
				if len(table.PrimaryKey) == 1 && strings.EqualFold(table.PrimaryKey[0], spec.colName) && table.Columns[spec.colIdx].Type == "INTEGER" {
					v, ok = cat.primaryKeyExtremeOf(table, tree, parts, spec.colIdx, spec.funcName == "MAX")
				} else {
					v, ok = cat.secondaryIndexTextExtreme(table, &table.Columns[spec.colIdx], spec.funcName == "MAX")
				}
				if !ok {
					allExtremes = false
					break
				}
				colNames[i], resultRow[i] = spec.alias, v
			}
			if allExtremes {
				return colNames, [][]interface{}{resultRow}, true, nil
			}
		}
	}

	// Streaming aggregate state
	type aggState struct {
		count  int64
		hasVal bool
		genVal interface{}    // for MIN/MAX on non-numeric types (strings)
		sacc   sumAccumulator // int64-exact SUM accumulation (matches the GROUP BY path)
	}
	states := make([]aggState, len(specs))
	for i, spec := range specs {
		if (spec.funcName == "SUM" || spec.funcName == "AVG") && spec.colIdx >= 0 && spec.colIdx < len(table.Columns) {
			// A FLOAT/DOUBLE column sums in floats (sumAccumulator.approx).
			states[i].sacc.approx = (&EvalContext{Catalog: cat, Columns: table.Columns}).ColumnIsApproximate("", table.Columns[spec.colIdx].Name)
			states[i].sacc.declScale, states[i].sacc.hasDecl = cat.aggregateArgScale(&query.Identifier{Name: table.Columns[spec.colIdx].Name}, table.Columns)
			states[i].sacc.quiet = cat.quietAggregateArg(&query.Identifier{Name: table.Columns[spec.colIdx].Name}, table.Columns)
		}
	}
	// MAX of a case-insensitive column with an index and no WHERE reads
	// the index's last entry in MySQL, so of values that compare equal it
	// returns the last in key order ('B' over 'b'); a scan keeps the first.
	maxLastTie := make([]bool, len(specs))
	if stmt.Where == nil {
		for i, spec := range specs {
			if spec.funcName == "MAX" && spec.colIdx >= 0 && spec.colIdx < len(table.Columns) && columnFolds(&table.Columns[spec.colIdx]) {
				maxLastTie[i] = cat.columnLeadsIndex(table, table.Columns[spec.colIdx].Name)
			}
		}
	}

	// Covering index fast path for simple aggregates (SUM/AVG/MIN/MAX/COUNT)
	// with WHERE: accumulate directly from decoded index entries with zero
	// primary table reads or JSON row decodes.
	if stmt.Where != nil {
		aggCols := make(map[int]struct{}, len(specs))
		for _, spec := range specs {
			if spec.colName != "*" && spec.colIdx >= 0 {
				aggCols[spec.colIdx] = struct{}{}
			}
		}
		if covRows, ok, err := cat.tryCoveringAggregateRows(table, stmt, aggCols, args); err != nil {
			return nil, nil, true, err
		} else if ok {
			for _, row := range covRows {
				for i, spec := range specs {
					if spec.funcName == "COUNT" {
						if spec.colName == "*" {
							states[i].count++
						} else if spec.colIdx < len(row) && row[spec.colIdx] != nil {
							states[i].count++
						}
						continue
					}
					if spec.colIdx >= len(row) || row[spec.colIdx] == nil {
						continue
					}
					val := row[spec.colIdx]
					switch spec.funcName {
					case "SUM":
						states[i].sacc.add(val)
						states[i].hasVal = true
					case "AVG":
						if _, ok := toFloat64(quietArithmeticOperand(val)); ok {
							states[i].sacc.add(val)
							states[i].count++
							states[i].hasVal = true
						}
					case "MIN":
						if !states[i].hasVal {
							states[i].genVal = val
							states[i].hasVal = true
						} else if minMaxCompare(columnFoldKind(&table.Columns[spec.colIdx]), val, states[i].genVal) < 0 {
							states[i].genVal = val
						}
					case "MAX":
						if !states[i].hasVal {
							states[i].genVal = val
							states[i].hasVal = true
						} else if cmp := minMaxCompare(columnFoldKind(&table.Columns[spec.colIdx]), val, states[i].genVal); cmp > 0 || (cmp == 0 && maxLastTie[i]) {
							states[i].genVal = val
						}
					}
				}
			}
			colNames := make([]string, len(specs))
			resultRow := make([]interface{}, len(specs))
			for i, spec := range specs {
				colNames[i] = spec.alias
				switch spec.funcName {
				case "COUNT":
					resultRow[i] = states[i].count
				case "SUM":
					resultRow[i] = states[i].sacc.result()
				case "AVG":
					if states[i].hasVal {
						resultRow[i] = states[i].sacc.average(states[i].count)
					}
				case "MIN", "MAX":
					if states[i].hasVal {
						resultRow[i] = states[i].genVal
					}
				}
			}
			return colNames, [][]interface{}{resultRow}, true, nil
		}
	}

	// An index or primary key range serving the WHERE gives the candidate
	// rows (the WHERE is still applied to each); SUM(k) WHERE id BETWEEN
	// ... used to read the whole table while COUNT(*) used the range.
	// COUNT, MIN and MAX, and SUM/AVG of integers, do not depend on the
	// order of the rows; float sums do (in their last bits), so they keep
	// the table order (or a lookup's index order) and stay reproducible.
	orderFree := true
	for _, spec := range specs {
		if (spec.funcName == "SUM" || spec.funcName == "AVG") && table.Columns[spec.colIdx].Type != "INTEGER" {
			orderFree = false
		}
		// MIN/MAX of a case-insensitive column returns the first of the
		// values that compare equal ('Apple' before 'apple', as MySQL
		// does in key order); an unordered scan picked any.
		if (spec.funcName == "MIN" || spec.funcName == "MAX") && spec.colIdx >= 0 && spec.colIdx < len(table.Columns) && columnFolds(&table.Columns[spec.colIdx]) {
			orderFree = false
		}
	}
	var iter btree.TreeIterator
	if stmt.Where != nil {
		keys, useIndex, err := cat.useIndexForQueryWithArgs(stmt.From.Name, stmt.Where, args, stmt.From.Alias)
		if err != nil {
			return nil, nil, true, err
		}
		if useIndex {
			if !orderFree && !partitioned {
				keys = cat.orderIndexCandidates(table, stmt, args, append([]string(nil), keys...), tree)
			}
			iter = &keyListIterator{tree: tree, keys: keys}
		}
	}
	if iter == nil {
		cat.selectScans.Add(1)
		var err error
		switch {
		case partitioned:
			iter = &partitionChainIterator{trees: parts, unordered: orderFree}
		case orderFree:
			iter, err = scanUnordered(tree)
		default:
			iter, err = tree.Scan(nil, nil)
		}
		if err != nil {
			return nil, nil, true, fmt.Errorf("aggregate fast path: failed to scan table %s: %w", table.Name, err)
		}
	}

	// Use byte-level fast path for AVG/COUNT without WHERE (skip full JSON decode).
	// SUM is excluded: byte-level extraction converts through float64, which loses
	// integer precision above 2^53 — SUM must accumulate through sumAccumulator
	// (below) to match the GROUP BY path and MySQL's exact bigint SUM.
	canUseByteFastPath := stmt.Where == nil
	if canUseByteFastPath {
		for _, spec := range specs {
			if spec.funcName != "AVG" && !(spec.funcName == "COUNT" && spec.colName == "*") {
				canUseByteFastPath = false
				break
			}
		}
	}

	integerSpec := make([]bool, len(specs))
	for i, spec := range specs {
		integerSpec[i] = spec.colIdx >= 0 && spec.colIdx < len(table.Columns) && table.Columns[spec.colIdx].Type == "INTEGER"
	}
	for iter.HasNext() {
		_, valueData, err := iter.Next()
		if err != nil {
			iter.Close()
			return nil, nil, true, fmt.Errorf("aggregate fast path: failed to read row in table %s: %w", table.Name, err)
		}

		if live, ok := rowLiveFast(valueData); canUseByteFastPath && ok {
			if !live {
				continue
			}
			// Try byte-level extraction; fall back to full decode on failure
			allOK := true
			rowCounts := make([]int64, len(specs))
			rowSums := make([]float64, len(specs))
			rowHasVals := make([]bool, len(specs))
			for i, spec := range specs {
				if spec.funcName == "COUNT" {
					rowCounts[i] = 1
					continue
				}
				if fval, ok := extractColumnFloat64(valueData, spec.colIdx); ok {
					rowSums[i] = fval
					rowHasVals[i] = true
					if spec.funcName == "AVG" {
						rowCounts[i] = 1
					}
				} else {
					allOK = false
					break
				}
			}
			if allOK {
				for i := range specs {
					states[i].count += rowCounts[i]
					if rowHasVals[i] {
						if f := rowSums[i]; integerSpec[i] && f == math.Trunc(f) && math.Abs(f) < 1<<53 {
							// An INTEGER column's value stays an integer, so
							// AVG is MySQL's exact quotient (DecimalAverage).
							states[i].sacc.add(int64(f))
						} else {
							states[i].sacc.add(f)
						}
					}
					if rowHasVals[i] {
						states[i].hasVal = true
					}
				}
				continue
			}
		}

		row, live, err := decodeLiveRow(valueData, len(table.Columns))
		if err != nil {
			iter.Close()
			return nil, nil, true, fmt.Errorf("aggregate fast path: failed to decode row in table %s: %w", table.Name, err)
		}
		if !live {
			continue
		}

		// Apply WHERE
		if stmt.Where != nil {
			matched, err := evaluateWhere(cat, row, table.Columns, stmt.Where, args)
			if err != nil {
				iter.Close()
				return nil, nil, true, fmt.Errorf("aggregate fast path: failed to evaluate WHERE for table %s: %w", table.Name, err)
			}
			if !matched {
				continue
			}
		}

		// Update aggregates
		for i, spec := range specs {
			if spec.funcName == "COUNT" {
				if spec.colName == "*" {
					states[i].count++
				} else if spec.colIdx < len(row) && row[spec.colIdx] != nil {
					states[i].count++
				}
				continue
			}

			if spec.colIdx >= len(row) || row[spec.colIdx] == nil {
				continue
			}
			val := row[spec.colIdx]

			switch spec.funcName {
			case "SUM":
				states[i].sacc.add(val)
				states[i].hasVal = true
			case "AVG":
				// toFloat64 (not toFloat64Safe): MySQL AVG coerces numeric
				// strings, and the GROUP BY path accumulates through
				// sumAccumulator.add → toFloat64 — the same converter here
				// keeps AVG consistent with SUM across execution paths.
				if _, ok := toFloat64(quietArithmeticOperand(val)); ok {
					states[i].sacc.add(val) // exact for Decimals
					states[i].count++
					states[i].hasVal = true
				}
			case "MIN":
				if !states[i].hasVal {
					states[i].genVal = val
					states[i].hasVal = true
				} else if minMaxCompare(columnFoldKind(&table.Columns[spec.colIdx]), val, states[i].genVal) < 0 {
					states[i].genVal = val
				}
			case "MAX":
				if !states[i].hasVal {
					states[i].genVal = val
					states[i].hasVal = true
				} else if cmp := minMaxCompare(columnFoldKind(&table.Columns[spec.colIdx]), val, states[i].genVal); cmp > 0 || (cmp == 0 && maxLastTie[i]) {
					states[i].genVal = val
				}
			}
		}
	}
	iter.Close()

	// Build result
	colNames := make([]string, len(specs))
	resultRow := make([]interface{}, len(specs))
	for i, spec := range specs {
		colNames[i] = spec.alias
		switch spec.funcName {
		case "COUNT":
			resultRow[i] = states[i].count
		case "SUM":
			resultRow[i] = states[i].sacc.result()
		case "AVG":
			if states[i].hasVal {
				resultRow[i] = states[i].sacc.average(states[i].count)
			}
		case "MIN", "MAX":
			if states[i].hasVal {
				resultRow[i] = states[i].genVal
			}
		}
	}

	return colNames, [][]interface{}{resultRow}, true, nil
}

// toFloat64Safe converts a value to float64, returning (value, true) or (0, false)
// run.tests: false, so the unused analyzer cannot see those references.
//
//nolint:unused // exercised by this package's tests; .golangci.yml sets
func toFloat64Safe(v interface{}) (float64, bool) {
	switch n := v.(type) {
	case int64:
		return float64(n), true
	case float64:
		return n, true
	case int:
		return float64(n), true
	case int32:
		return float64(n), true
	}
	return 0, false
}

// bytesContainDeletedAt quickly checks if JSON data has a non-zero deleted_at.
// Returns true if "deleted_at" appears with a non-zero value (soft-deleted row).
// This avoids full JSON unmarshal for COUNT(*) fast path.
//
// Only the row's OWN version metadata may decide soft-deletion, and in the
// encoded row ({"data":[...],"version":{"created_at":N,"deleted_at":M}}) that
// object is the last one, so the LAST occurrence of the key is the version
// one. Earlier occurrences belong to a data value: a JSON column holding a
// native nested object serializes it unescaped inside "data", so matching the
// first hit instead let user data decide the verdict — dropping a live row
// whose JSON column contains a non-zero "deleted_at" (AVG/COUNT lost it) and
// resurrecting a tombstone whose JSON column contains a zero "deleted_at"
// (COUNT(*)/aggregates kept it). Inner quotes inside a JSON string value are
// escaped, so text columns cannot produce a spurious match.
// rowLiveFast reads whether a stored row is live without decoding it: ok is
// false unless the row has the JSON row format, whose version object comes
// last ({"data":[...],"version":{...,"deleted_at":N}}). Text values cannot
// contain the key, since their quotes are escaped. Rows of other shapes
// (binary rows, older formats) need decodeLiveRow.
func rowLiveFast(data []byte) (live, ok bool) {
	if len(data) < 2 || data[0] != '{' || data[len(data)-1] != '}' || data[len(data)-2] != '}' {
		return false, false
	}
	idx := bytes.LastIndex(data, deletedAtKey)
	if idx < 0 {
		return false, false
	}
	pos := idx + len(deletedAtKey)
	end := pos
	for end < len(data) && data[end] >= '0' && data[end] <= '9' {
		end++
	}
	if end == pos || end != len(data)-2 {
		return false, false
	}
	// deleted_at 0 is a live row.
	return end == pos+1 && data[pos] == '0', true
}

// storedRowLive reports whether stored row data is a live row, not a
// deleted row's tombstone (rowLiveFast, else a full decode). A key whose
// row was deleted is free for a new row.
func storedRowLive(data []byte, numCols int) bool {
	if live, ok := rowLiveFast(data); ok {
		return live
	}
	_, live, err := decodeLiveRow(data, numCols)
	return err != nil || live // an undecodable row is taken as live
}

// countLiveRowsLocked counts a table tree's live rows without copying them
// (ok false when the tree cannot be visited in place).
func countLiveRowsLocked(tree btree.TreeStore) (count int64, ok bool, err error) {
	v, isVisitor := tree.(interface {
		ForEachLocked(fn func(key string, value []byte) bool) (bool, error)
	})
	if !isVisitor {
		return 0, false, nil
	}
	allFast := true
	ok, err = v.ForEachLocked(func(_ string, value []byte) bool {
		live, fast := rowLiveFast(value)
		if !fast {
			allFast = false
			return false
		}
		if live {
			count++
		}
		return true
	})
	if err != nil || !ok || !allFast {
		return 0, false, err
	}
	return count, true, nil
}

// scanUnordered returns an iterator over every entry of tree in any order:
// cheaper than Scan(nil, nil), which sorts, for results that do not depend
// on row order.
func scanUnordered(tree btree.TreeStore) (btree.TreeIterator, error) {
	if u, ok := tree.(interface {
		ScanUnordered() (btree.TreeIterator, error)
	}); ok {
		return u.ScanUnordered()
	}
	return tree.Scan(nil, nil)
}

func bytesContainDeletedAt(data []byte) bool {
	needle := deletedAtKey
	idx := bytes.LastIndex(data, needle)
	if idx < 0 {
		// No deleted_at field found — treat as not deleted (legacy format)
		return false
	}
	// Check the value after the colon
	pos := idx + len(needle)
	// Skip whitespace
	for pos < len(data) && (data[pos] == ' ' || data[pos] == '\t') {
		pos++
	}
	// If value is 0, row is NOT deleted
	if pos < len(data) && data[pos] == '0' {
		return false
	}
	// Non-zero value means row IS deleted
	return true
}

// primaryKeyExtreme returns the smallest (or, last, largest) value of an
// integer primary key, read from the first live row at that end of the
// tree's sorted keys; ok is false when a key is negative (they do not sort
// numerically) or the tree cannot list keys in order. NULL for no rows.
func (cat *Catalog) primaryKeyExtreme(table *TableDef, tree btree.TreeStore, colIdx int, last bool) (interface{}, bool) {
	paged, ok := tree.(interface {
		KeysPage(from string, n int, desc bool) ([]string, error)
	})
	if !ok {
		return nil, false
	}
	if first, err := paged.KeysPage("", 1, false); err != nil || (len(first) == 1 && strings.Contains(first[0], "-")) {
		return nil, false
	}
	from := ""
	for scanned := 0; scanned < tree.Size()/2+64; {
		keys, err := paged.KeysPage(from, 64, last)
		if err != nil {
			return nil, false
		}
		if len(keys) == 0 {
			return nil, true // no live rows
		}
		for _, k := range keys {
			scanned++
			value, err := tree.Get([]byte(k))
			if err != nil {
				continue
			}
			row, live, err := decodeLiveRow(value, len(table.Columns))
			if err != nil {
				return nil, false
			}
			if live && colIdx < len(row) {
				return row[colIdx], true
			}
		}
		from = keys[len(keys)-1]
	}
	return nil, false
}

// keyListIterator iterates a tree's rows for a list of keys (index or
// primary key candidates); keys no longer in the tree are skipped.
type keyListIterator struct {
	tree      btree.TreeStore
	keys      []string
	pos       int
	nextKey   []byte
	nextValue []byte
	// batch holds the values of keys[batchStart:] read at once (a tree
	// with GetMany reads neighbors without a descent each).
	batch      [][]byte
	batchStart int
	noBatch    bool
}

// keyListBatch is how many keys a keyListIterator reads at once.
const keyListBatch = 256

func (it *keyListIterator) HasNext() bool {
	for it.nextKey == nil && it.pos < len(it.keys) {
		key := []byte(it.keys[it.pos])
		if m, ok := it.tree.(multiGetter); ok && !it.noBatch {
			if it.pos >= it.batchStart+len(it.batch) {
				vals, err := m.GetMany(it.keys[it.pos:min(len(it.keys), it.pos+keyListBatch)])
				if err != nil {
					it.noBatch = true
					continue
				}
				it.batch, it.batchStart = vals, it.pos
			}
			if v := it.batch[it.pos-it.batchStart]; v != nil {
				it.nextKey, it.nextValue = key, v
			}
			it.pos++
			continue
		}
		it.pos++
		if value, err := it.tree.Get(key); err == nil {
			it.nextKey, it.nextValue = key, value
		}
	}
	return it.nextKey != nil
}

func (it *keyListIterator) Next() ([]byte, []byte, error) {
	if !it.HasNext() {
		return nil, nil, nil
	}
	key, value := it.nextKey, it.nextValue
	it.nextKey, it.nextValue = nil, nil
	return key, value, nil
}

func (it *keyListIterator) NextString() (string, []byte, error) {
	key, value, err := it.Next()
	return string(key), value, err
}

func (it *keyListIterator) Close() error { return nil }
func (it *keyListIterator) First() bool  { it.pos = 0; it.nextKey = nil; return it.HasNext() }
func (it *keyListIterator) Valid() bool  { return it.HasNext() }

// columnLeadsIndex reports whether an index of table starts with column
// col.
func (c *Catalog) columnLeadsIndex(table *TableDef, col string) bool {
	for _, idx := range c.indexes {
		if idx != nil && strings.EqualFold(idx.TableName, table.Name) && len(idx.Columns) > 0 && strings.EqualFold(idx.Columns[0], col) {
			return true
		}
	}
	return false
}

// primaryKeyExtremeOf is primaryKeyExtreme over the table's tree, or over
// each partition tree of a partitioned table (parts), the extreme of
// theirs.
func (cat *Catalog) primaryKeyExtremeOf(table *TableDef, tree btree.TreeStore, parts []btree.TreeStore, colIdx int, last bool) (interface{}, bool) {
	if parts == nil {
		return cat.primaryKeyExtreme(table, tree, colIdx, last)
	}
	var best interface{}
	for _, pt := range parts {
		v, ok := cat.primaryKeyExtreme(table, pt, colIdx, last)
		if !ok {
			return nil, false
		}
		if v == nil {
			continue
		}
		if best == nil {
			best = v
			continue
		}
		if cmp := compareValues(v, best); (last && cmp > 0) || (!last && cmp < 0) {
			best = v
		}
	}
	return best, true
}

// partitionChainIterator reads partition trees one after the other, each
// in key order or (unordered) in any order.
type partitionChainIterator struct {
	trees     []btree.TreeStore
	unordered bool
	cur       btree.TreeIterator
	err       error
}

func (it *partitionChainIterator) HasNext() bool {
	for {
		if it.err != nil {
			return true // Next reports it
		}
		if it.cur != nil {
			if it.cur.HasNext() {
				return true
			}
			it.cur.Close()
			it.cur = nil
		}
		if len(it.trees) == 0 {
			return false
		}
		t := it.trees[0]
		it.trees = it.trees[1:]
		if it.unordered {
			it.cur, it.err = scanUnordered(t)
		} else {
			it.cur, it.err = t.Scan(nil, nil)
		}
	}
}

func (it *partitionChainIterator) Next() ([]byte, []byte, error) {
	if it.err != nil {
		err := it.err
		it.err = nil
		it.trees = nil
		return nil, nil, err
	}
	if it.cur == nil && !it.HasNext() {
		return nil, nil, io.EOF
	}
	if it.err != nil {
		return it.Next()
	}
	return it.cur.Next()
}

func (it *partitionChainIterator) NextString() (string, []byte, error) {
	k, v, err := it.Next()
	return string(k), v, err
}

func (it *partitionChainIterator) Close() error {
	if it.cur != nil {
		it.cur.Close()
		it.cur = nil
	}
	it.trees = nil
	return nil
}

func (it *partitionChainIterator) First() bool { return it.HasNext() }

func (it *partitionChainIterator) Valid() bool { return it.cur != nil || len(it.trees) > 0 }
