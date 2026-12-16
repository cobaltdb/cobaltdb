package catalog

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// CoveringIndexScans returns the number of SELECT / COUNT queries answered
// purely from an index B+Tree without reading rows from the primary table tree.
func (c *Catalog) CoveringIndexScans() int64 {
	return c.coveringScans.Load()
}

// isTemporalDateTimeType reports whether a declared SQL type stores canonical
// DATE / DATETIME / TIMESTAMP strings (which do not fold case and round-trip
// losslessly through "S:" index keys).
func isTemporalDateTimeType(sqlType string) bool {
	t := strings.ToUpper(strings.TrimSpace(sqlType))
	return strings.HasPrefix(t, "DATE") || strings.HasPrefix(t, "TIMESTAMP")
}

// isDecimalSQLType reports whether a declared SQL type stores query.Decimal
// values encoded with the "D:" index key tag.
func isDecimalSQLType(sqlType string) bool {
	t := strings.ToUpper(strings.TrimSpace(sqlType))
	return strings.HasPrefix(t, "DECIMAL") || strings.HasPrefix(t, "NUMERIC")
}

// isCoveringIntColumn reports whether col stores plain signed int64 values
// that round-trip losslessly through "I:" index keys and zero-padded PK keys.
func isCoveringIntColumn(col *ColumnDef) bool {
	if col == nil || col.Type != "INTEGER" || col.Generated != "" {
		return false
	}
	if col.SQLType == "" {
		return true
	}
	if enumValues(col.SQLType) != nil || setValues(col.SQLType) != nil {
		return false
	}
	upper := strings.ToUpper(strings.TrimSpace(col.SQLType))
	if strings.Contains(upper, "BOOL") {
		return false
	}
	// BIGINT UNSIGNED can hold values > math.MaxInt64 that may not round-trip
	// through int64.
	if strings.HasPrefix(upper, "BIGINT") && strings.Contains(upper, "UNSIGNED") {
		return false
	}
	return true
}

// canDecodeIndexColumn reports whether column col can be losslessly decoded
// from its part in idx's keys (exact type and original string casing preserved).
func canDecodeIndexColumn(idx *IndexDef, col *ColumnDef) bool {
	if idx == nil || col == nil || col.Generated != "" || idx.prefixKeyed() {
		return false
	}
	if isCoveringIntColumn(col) {
		return true
	}
	if col.Type == "TEXT" && col.SQLType != "" {
		if idx.Folded && columnFolds(col) {
			return false // folded index key lost original character case
		}
		return plainTextType(col.SQLType) || isTemporalDateTimeType(col.SQLType)
	}
	if isDecimalSQLType(col.SQLType) {
		return true
	}
	return false
}

// canDecodeSinglePKColumn reports whether table has a single-column primary key
// whose original value can be losslessly decoded from the row's B+Tree pkKey.
func canDecodeSinglePKColumn(table *TableDef) (*ColumnDef, int, bool) {
	if table == nil || len(table.PrimaryKey) != 1 {
		return nil, -1, false
	}
	pkIdx := table.GetColumnIndex(table.PrimaryKey[0])
	if pkIdx < 0 || pkIdx >= len(table.Columns) {
		return nil, -1, false
	}
	col := &table.Columns[pkIdx]
	if isCoveringIntColumn(col) {
		return col, pkIdx, true
	}
	if col.Type == "TEXT" && col.SQLType != "" && plainTextType(col.SQLType) {
		return col, pkIdx, true
	}
	return nil, -1, false
}

// unescapeNULs reverses escapeNULs ("\x00\x01" -> "\x00").
func unescapeNULs(s string) string {
	if !strings.Contains(s, "\x00\x01") {
		return s
	}
	return strings.ReplaceAll(s, "\x00\x01", "\x00")
}

// decodeIndexKeyPart decodes one column's value from its typeTaggedKey part.
func decodeIndexKeyPart(part string, col *ColumnDef) (interface{}, bool) {
	if part == "\x01NULL\x01" {
		return nil, true
	}
	if isCoveringIntColumn(col) {
		if !strings.HasPrefix(part, "I:") {
			return nil, false
		}
		v, err := strconv.ParseInt(part[2:], 10, 64)
		if err != nil {
			return nil, false
		}
		return v, true
	}
	if col.Type == "TEXT" {
		if !strings.HasPrefix(part, "S:") {
			return nil, false
		}
		return unescapeNULs(part[2:]), true
	}
	if isDecimalSQLType(col.SQLType) {
		if !strings.HasPrefix(part, "D:") {
			return nil, false
		}
		return query.Decimal(part[2:]), true
	}
	return nil, false
}

// decodeSinglePKKey decodes a single-column primary key value from its row key.
func decodeSinglePKKey(pkKey string, pkCol *ColumnDef) (interface{}, bool) {
	if pkCol == nil || pkKey == "" {
		return nil, false
	}
	if isCoveringIntColumn(pkCol) {
		if len(pkKey) >= 2 && pkKey[1] == ':' {
			return nil, false // tagged float/string/bool/other key
		}
		v, err := strconv.ParseInt(pkKey, 10, 64)
		if err != nil {
			return nil, false
		}
		return v, true
	}
	if pkCol.Type == "TEXT" {
		if !strings.HasPrefix(pkKey, "S:") {
			return nil, false
		}
		return pkKey[2:], true
	}
	return nil, false
}

// splitCompositeIndexParts splits a buildCompositeIndexKey string into its
// numCols column parts, respecting escapeNULs ("\x00\x01") and "\x01NULL\x01".
func splitCompositeIndexParts(key string, numCols int) ([]string, bool) {
	if numCols <= 0 {
		return nil, false
	}
	if numCols == 1 {
		return []string{key}, true
	}
	if !strings.Contains(key, "\x00\x01") {
		parts := strings.Split(key, "\x00")
		if len(parts) != numCols {
			return nil, false
		}
		return parts, true
	}
	const nullSentinel = "\x01NULL\x01"
	parts := make([]string, 0, numCols)
	start := 0
	for i := 0; i < len(key); i++ {
		if key[i] != '\x00' {
			continue
		}
		// Distinguish an escaped NUL ("\x00\x01") inside a string from a
		// separator immediately followed by the "\x01NULL\x01" sentinel.
		if i+1 < len(key) && key[i+1] == '\x01' {
			rest := key[i+1:]
			isNullPart := strings.HasPrefix(rest, nullSentinel) &&
				(len(rest) == len(nullSentinel) || rest[len(nullSentinel)] == '\x00')
			if !isNullPart {
				i++ // skip escaped \x01 byte
				continue
			}
		}
		parts = append(parts, key[start:i])
		start = i + 1
	}
	parts = append(parts, key[start:])
	if len(parts) != numCols {
		return nil, false
	}
	return parts, true
}

// collectExprTableColIndices walks expr and records every referenced column
// index of table into out. Returns false if expr references an unknown column
// or a wildcard that cannot be resolved against table.
func collectExprTableColIndices(table *TableDef, alias string, expr query.Expression, out map[int]struct{}) bool {
	if expr == nil {
		return true
	}
	ok := true
	walkColumnRefs(expr, func(ref query.Expression) {
		if !ok {
			return
		}
		name := columnRefName(ref, table.Name, alias)
		if name == "" {
			ok = false
			return
		}
		idx := table.GetColumnIndex(name)
		if idx < 0 || idx >= len(table.Columns) {
			ok = false
			return
		}
		out[idx] = struct{}{}
	})
	return ok
}

// coveringIndexCandidate describes a validated covering index plan.
type coveringIndexCandidate struct {
	name       string
	idx        *IndexDef
	prefixK    int
	extraPreds []query.Expression
	// neededIdxPos maps table column index -> index column position for each
	// needed column that will be decoded from the index key.
	neededIdxPos map[int]int
	needPK       bool
	pkCol        *ColumnDef
	pkColIdx     int
}

// coveringIndexedEq pairs an exact indexable equality with its AST node.
type coveringIndexedEq struct {
	exactIndexEq
	expr query.Expression
}

// planCoveringIndex checks whether stmt can be answered purely from a secondary
// index on table (using the resolved selectCols when non-nil, or stmt.Columns
// directly for EXPLAIN). Returns the best covering plan and extracted equalities.
func (cat *Catalog) planCoveringIndex(
	table *TableDef,
	stmt *query.SelectStmt,
	selectCols []selectColInfo,
	args []interface{},
) (*coveringIndexCandidate, map[string]coveringIndexedEq) {
	if table == nil || stmt == nil || stmt.Where == nil || stmt.AsOf != nil {
		return nil, nil
	}
	if len(stmt.Joins) > 0 || len(stmt.GroupBy) > 0 || stmt.Having != nil {
		return nil, nil
	}
	if table.Partition != nil || table.Type == "foreign" || hasSubqueries(stmt) {
		return nil, nil
	}
	alias := ""
	if stmt.From != nil {
		alias = stmt.From.Alias
	}

	conjuncts := andConjuncts(stmt.Where)
	if len(conjuncts) == 0 {
		return nil, nil
	}
	eqs := make(map[string]coveringIndexedEq, len(conjuncts))
	var residual []query.Expression
	for _, cj := range conjuncts {
		eq, isEq := extractExactIndexEquality(table, alias, cj, args)
		if !isEq {
			residual = append(residual, cj)
			continue
		}
		lower := strings.ToLower(eq.col.Name)
		if _, dup := eqs[lower]; dup {
			residual = append(residual, cj)
			continue
		}
		eqs[lower] = coveringIndexedEq{exactIndexEq: eq, expr: cj}
	}
	if len(eqs) == 0 {
		return nil, nil
	}

	baseNeeded := make(map[int]struct{}, len(stmt.Columns)+2)
	if selectCols != nil {
		for _, ci := range selectCols {
			if ci.isAggregate || ci.hasEmbeddedAgg || ci.isWindow || len(ci.embeddedWindows) > 0 {
				return nil, nil
			}
			if ci.index >= 0 && ci.index < len(table.Columns) {
				baseNeeded[ci.index] = struct{}{}
			}
			if ci.originalExpr != nil {
				if _, isStar := ci.originalExpr.(*query.StarExpr); isStar {
					return nil, nil
				}
				if !collectExprTableColIndices(table, alias, ci.originalExpr, baseNeeded) {
					return nil, nil
				}
			}
		}
	} else {
		for _, colExpr := range stmt.Columns {
			actual := colExpr
			if ae, ok := actual.(*query.AliasExpr); ok {
				actual = ae.Expr
			}
			if _, isStar := actual.(*query.StarExpr); isStar {
				return nil, nil
			}
			var aggs []*query.FunctionCall
			collectAggregatesFromExpr(actual, &aggs)
			var wins []*query.WindowExpr
			query.CollectWindowExprs(actual, &wins)
			if len(aggs) > 0 || len(wins) > 0 {
				return nil, nil
			}
			if !collectExprTableColIndices(table, alias, actual, baseNeeded) {
				return nil, nil
			}
		}
	}
	for _, ob := range stmt.OrderBy {
		if ob != nil && !collectExprTableColIndices(table, alias, ob.Expr, baseNeeded) {
			return nil, nil
		}
	}
	// If we reached here, all needed columns came from baseNeeded; delegate to
	// planCoveringIndexForCols so SELECT and simple aggregates share one planner.
	return cat.planCoveringIndexForCols(table, stmt, baseNeeded, args, false)
}

// planCoveringIndexForCols plans a covering index-only scan for a single-table
// query whose required non-WHERE columns are given by baseNeeded (e.g. SELECT
// projections or simple aggregate argument columns).
func (cat *Catalog) planCoveringIndexForCols(
	table *TableDef,
	stmt *query.SelectStmt,
	baseNeeded map[int]struct{},
	args []interface{},
	allowGroupBy bool,
) (*coveringIndexCandidate, map[string]coveringIndexedEq) {
	if table == nil || stmt == nil || stmt.Where == nil || stmt.AsOf != nil {
		return nil, nil
	}
	if len(stmt.Joins) > 0 || (!allowGroupBy && (len(stmt.GroupBy) > 0 || stmt.Having != nil)) {
		return nil, nil
	}
	if table.Partition != nil || table.Type == "foreign" || hasSubqueries(stmt) {
		return nil, nil
	}
	alias := ""
	if stmt.From != nil {
		alias = stmt.From.Alias
	}
	conjuncts := andConjuncts(stmt.Where)
	if len(conjuncts) == 0 {
		return nil, nil
	}
	eqs := make(map[string]coveringIndexedEq, len(conjuncts))
	var residual []query.Expression
	for _, cj := range conjuncts {
		eq, isEq := extractExactIndexEquality(table, alias, cj, args)
		if !isEq {
			residual = append(residual, cj)
			continue
		}
		lower := strings.ToLower(eq.col.Name)
		if _, dup := eqs[lower]; dup {
			residual = append(residual, cj)
			continue
		}
		eqs[lower] = coveringIndexedEq{exactIndexEq: eq, expr: cj}
	}
	if len(eqs) == 0 {
		return nil, nil
	}
	mergedBase := make(map[int]struct{}, len(baseNeeded)+len(residual))
	for ci := range baseNeeded {
		mergedBase[ci] = struct{}{}
	}
	for _, r := range residual {
		if !collectExprTableColIndices(table, alias, r, mergedBase) {
			return nil, nil
		}
	}
	pkCol, pkColIdx, hasDecodablePK := canDecodeSinglePKColumn(table)

	names := make([]string, 0, 4)
	for name, idx := range cat.indexes {
		if idx != nil && idx.TableName == table.Name {
			names = append(names, name)
		}
	}
	sort.Strings(names)

	var best *coveringIndexCandidate
	for _, name := range names {
		idx := cat.indexes[name]
		if idx.Status != IndexActive || idx.prefixKeyed() || len(idx.Columns) == 0 {
			continue
		}
		if cat.indexTrees[name] == nil {
			continue
		}

		k := 0
		matchedCols := make(map[string]struct{}, len(idx.Columns))
		for _, colName := range idx.Columns {
			if query.IsFunctionalKeyPart(colName) {
				break
			}
			lower := strings.ToLower(colName)
			if _, isEq := eqs[lower]; !isEq || !indexServesColumn(table, idx, colName) {
				break
			}
			matchedCols[lower] = struct{}{}
			k++
		}
		if k == 0 || !indexCompleteForPrefix(table, idx, k) {
			continue
		}

		extraPreds := make([]query.Expression, 0, len(residual)+len(eqs)-k)
		extraPreds = append(extraPreds, residual...)
		needed := make(map[int]struct{}, len(mergedBase)+len(eqs))
		for colIdx := range mergedBase {
			needed[colIdx] = struct{}{}
		}
		for lower, eq := range eqs {
			if _, consumed := matchedCols[lower]; !consumed {
				extraPreds = append(extraPreds, eq.expr)
				colIdx := table.GetColumnIndex(eq.col.Name)
				if colIdx < 0 {
					needed = nil
					break
				}
				needed[colIdx] = struct{}{}
			}
		}
		if needed == nil {
			continue
		}

		idxPosByTableCol := make(map[int]int, len(idx.Columns))
		for pos, colName := range idx.Columns {
			if query.IsFunctionalKeyPart(colName) {
				continue
			}
			colIdx := table.GetColumnIndex(colName)
			if colIdx >= 0 && colIdx < len(table.Columns) {
				if _, exists := idxPosByTableCol[colIdx]; !exists {
					idxPosByTableCol[colIdx] = pos
				}
			}
		}

		neededIdxPos := make(map[int]int, len(needed))
		needPK := false
		covered := true
		for colIdx := range needed {
			if pos, inIdx := idxPosByTableCol[colIdx]; inIdx && canDecodeIndexColumn(idx, &table.Columns[colIdx]) {
				neededIdxPos[colIdx] = pos
				continue
			}
			if hasDecodablePK && colIdx == pkColIdx {
				needPK = true
				continue
			}
			covered = false
			break
		}
		if !covered {
			continue
		}

		cand := &coveringIndexCandidate{
			name:         name,
			idx:          idx,
			prefixK:      k,
			extraPreds:   extraPreds,
			neededIdxPos: neededIdxPos,
			needPK:       needPK,
			pkCol:        pkCol,
			pkColIdx:     pkColIdx,
		}
		if best == nil ||
			cand.prefixK > best.prefixK ||
			(cand.prefixK == best.prefixK && len(cand.extraPreds) < len(best.extraPreds)) ||
			(cand.prefixK == best.prefixK && len(cand.extraPreds) == len(best.extraPreds) && cand.idx.Unique && !best.idx.Unique) {
			best = cand
		}
	}
	return best, eqs
}

// tryCoveringAggregateRows reads matching rows for trySimpleAggregateFastPath
// directly from a covering secondary index without touching the primary table.
func (cat *Catalog) tryCoveringAggregateRows(
	table *TableDef,
	stmt *query.SelectStmt,
	aggColIndices map[int]struct{},
	args []interface{},
) ([][]interface{}, bool, error) {
	if table == nil || stmt == nil || stmt.Where == nil || stmt.AsOf != nil {
		return nil, false, nil
	}
	if ts := cat.getCurrentTxn(); ts != nil && ts.pendingLen() > 0 {
		if len(ts.pendingWriteMapsFor(table)) > 0 {
			return nil, false, nil
		}
	}
	best, eqs := cat.planCoveringIndexForCols(table, stmt, aggColIndices, args, false)
	if best == nil {
		return nil, false, nil
	}
	return cat.executeCoveringCandidate(table, stmt, best, eqs, args, false)
}

// tryCoveringGroupByRows reads matching rows for GROUP BY aggregation directly
// from a covering secondary index without touching the primary table tree.
func (cat *Catalog) tryCoveringGroupByRows(
	table *TableDef,
	stmt *query.SelectStmt,
	neededCols map[int]struct{},
	args []interface{},
) ([][]interface{}, bool, error) {
	if table == nil || stmt == nil || stmt.Where == nil || stmt.AsOf != nil {
		return nil, false, nil
	}
	if ts := cat.getCurrentTxn(); ts != nil && ts.pendingLen() > 0 {
		if len(ts.pendingWriteMapsFor(table)) > 0 {
			return nil, false, nil
		}
	}
	best, eqs := cat.planCoveringIndexForCols(table, stmt, neededCols, args, true)
	if best == nil {
		return nil, false, nil
	}
	return cat.executeCoveringCandidate(table, stmt, best, eqs, args, false)
}

// tryCoveringIndexScan attempts to answer a single-table SELECT purely from a
// secondary index B+Tree without reading any row from the primary table tree.
// When ok is true, rows are reconstructed table-shaped rows (with all needed
// columns populated) that already satisfy the entire WHERE clause, and primary
// table reads are completely avoided.
func (cat *Catalog) tryCoveringIndexScan(
	table *TableDef,
	stmt *query.SelectStmt,
	selectCols []selectColInfo,
	args []interface{},
) (rows [][]interface{}, ok bool, err error) {
	if table == nil || stmt == nil || stmt.Where == nil || stmt.AsOf != nil {
		return nil, false, nil
	}
	// If the current transaction has pending uncommitted writes to this table,
	// fall back to the normal index+table path so read-your-writes sees them.
	if ts := cat.getCurrentTxn(); ts != nil && ts.pendingLen() > 0 {
		if len(ts.pendingWriteMapsFor(table)) > 0 {
			return nil, false, nil
		}
	}

	best, eqs := cat.planCoveringIndex(table, stmt, selectCols, args)
	if best == nil {
		if rows, ok, err := cat.tryCoveringInListScan(table, stmt, selectCols, args); ok || err != nil {
			return rows, ok, err
		}
		return cat.tryCoveringTextRangeScan(table, stmt, selectCols, args)
	}
	return cat.executeCoveringCandidate(table, stmt, best, eqs, args, true)
}

func (cat *Catalog) executeCoveringCandidate(
	table *TableDef,
	stmt *query.SelectStmt,
	best *coveringIndexCandidate,
	eqs map[string]coveringIndexedEq,
	args []interface{},
	allowEarlyLimit bool,
) ([][]interface{}, bool, error) {

	tree := cat.indexTrees[best.name]
	parts := make([]string, best.prefixK)
	for i := 0; i < best.prefixK; i++ {
		eq := eqs[strings.ToLower(best.idx.Columns[i])]
		parts[i] = indexColumnKey(best.idx, eq.col, eq.val)
	}
	prefix := strings.Join(parts, "\x00")

	decodeAndFilter := func(indexKey string, pkKey string) ([]interface{}, bool, bool, error) {
		row := make([]interface{}, len(table.Columns))
		if len(best.neededIdxPos) > 0 {
			keyParts, splitOK := splitCompositeIndexParts(indexKey, len(best.idx.Columns))
			if !splitOK {
				return nil, false, false, nil
			}
			for colIdx, pos := range best.neededIdxPos {
				val, decOK := decodeIndexKeyPart(keyParts[pos], &table.Columns[colIdx])
				if !decOK {
					return nil, false, false, nil
				}
				row[colIdx] = val
			}
		}
		if best.needPK {
			val, decOK := decodeSinglePKKey(pkKey, best.pkCol)
			if !decOK {
				return nil, false, false, nil
			}
			row[best.pkColIdx] = val
		}
		for _, pred := range best.extraPreds {
			matched, evalErr := evaluateWhere(cat, row, table.Columns, pred, args)
			if evalErr != nil {
				return nil, false, true, evalErr
			}
			if !matched {
				return nil, false, true, nil
			}
		}
		return row, true, true, nil
	}

	// Fast path: full-key lookup on a UNIQUE index (at most 1 matching row).
	if best.idx.Unique && best.prefixK == len(best.idx.Columns) {
		pkBytes, getErr := tree.Get([]byte(prefix))
		if getErr != nil {
			cat.coveringScans.Add(1)
			return nil, true, nil
		}
		row, matched, decOK, evalErr := decodeAndFilter(prefix, string(pkBytes))
		if evalErr != nil {
			return nil, false, evalErr
		}
		if !decOK {
			return nil, false, nil
		}
		cat.coveringScans.Add(1)
		if !matched {
			return nil, true, nil
		}
		return [][]interface{}{row}, true, nil
	}

	// Single-column non-unique index entries under "val\x00" are already sorted
	// by pkKey, so LIMIT without ORDER BY/DISTINCT can stop early.
	alreadyPKOrdered := !best.idx.Unique && len(best.idx.Columns) == 1
	earlyLimit := 0
	if allowEarlyLimit && alreadyPKOrdered && stmt.Limit != nil && len(stmt.OrderBy) == 0 && !stmt.Distinct && len(stmt.GroupBy) == 0 && stmt.Having == nil {
		if limitVal, evalErr := evaluateExpression(cat, nil, nil, stmt.Limit, args); evalErr == nil {
			if limit, isInt := toInt(limitVal); isInt && limit > 0 {
				earlyLimit = int(limit)
				if stmt.Offset != nil {
					if offVal, evalErr2 := evaluateExpression(cat, nil, nil, stmt.Offset, args); evalErr2 == nil {
						if off, isInt2 := toInt(offVal); isInt2 && off > 0 {
							earlyLimit += int(off)
						}
					}
				}
			}
		}
	}

	iter, scanErr := tree.Scan([]byte(prefix+"\x00"), []byte(prefix+"\x00\xff"))
	if scanErr != nil {
		return nil, false, fmt.Errorf("failed to scan covering index %s: %w", best.name, scanErr)
	}
	defer iter.Close()

	needPKSort := len(stmt.OrderBy) == 0 && !alreadyPKOrdered
	type keyedRow struct {
		pk  string
		row []interface{}
	}
	var keyed []keyedRow
	var result [][]interface{}

	for iter.HasNext() {
		rawKey, pkBytes, nextErr := iter.Next()
		if nextErr != nil {
			return nil, false, fmt.Errorf("failed to read covering index %s: %w", best.name, nextErr)
		}
		pkStr := string(pkBytes)
		indexKey := string(rawKey)
		if !best.idx.Unique {
			suffixLen := len(pkStr) + 1
			if len(indexKey) <= suffixLen || indexKey[len(indexKey)-suffixLen] != '\x00' || !strings.HasSuffix(indexKey, pkStr) {
				return nil, false, nil
			}
			indexKey = indexKey[:len(indexKey)-suffixLen]
		}
		row, matched, decOK, evalErr := decodeAndFilter(indexKey, pkStr)
		if evalErr != nil {
			return nil, false, evalErr
		}
		if !decOK {
			return nil, false, nil
		}
		if !matched {
			continue
		}
		if needPKSort {
			keyed = append(keyed, keyedRow{pk: pkStr, row: row})
		} else {
			result = append(result, row)
			if earlyLimit > 0 && len(result) >= earlyLimit {
				break
			}
		}
	}

	if needPKSort {
		sort.Slice(keyed, func(i, j int) bool {
			return keyed[i].pk < keyed[j].pk
		})
		result = make([][]interface{}, len(keyed))
		for i := range keyed {
			result[i] = keyed[i].row
		}
	}

	cat.coveringScans.Add(1)
	return result, true, nil
}

// secondaryIndexTextExtreme answers MIN(col) or MAX(col) without WHERE in
// O(log N) directly from a single-column non-folded TEXT/DATE/DATETIME index
// with zero primary table reads.
func (cat *Catalog) secondaryIndexTextExtreme(table *TableDef, col *ColumnDef, last bool) (interface{}, bool) {
	if table == nil || col == nil || col.Type != "TEXT" || col.SQLType == "" || timeColumn(col) {
		return nil, false
	}
	if !isTemporalDateTimeType(col.SQLType) && (!plainTextType(col.SQLType) || columnFolds(col)) {
		return nil, false
	}
	idxName := cat.lookupIndexFor(table.Name, col.Name)
	if idxName == "" {
		return nil, false
	}
	idx := cat.indexes[idxName]
	if idx == nil || idx.Status != IndexActive || idx.prefixKeyed() || len(idx.Columns) != 1 || !canDecodeIndexColumn(idx, col) {
		return nil, false
	}
	idxTree, ok := cat.indexTrees[idxName].(interface {
		KeysPage(from string, n int, desc bool) ([]string, error)
		KeysInRange(start, end []byte, limit int) ([]string, bool, error)
		Get(key []byte) ([]byte, error)
	})
	if !ok {
		return nil, false
	}
	// Reject if non-string values exist in the index (they sort before "S:").
	if other, complete, err := idxTree.KeysInRange(nil, []byte("S:"), 1); err != nil || !complete || len(other) > 0 {
		return nil, false
	}
	keys, err := idxTree.KeysPage("", 1, last)
	if err != nil {
		return nil, false
	}
	if len(keys) == 0 {
		cat.coveringScans.Add(1)
		return nil, true // no non-NULL rows
	}
	k := keys[0]
	if strings.Contains(k, "\x00\x01") {
		return nil, false // escaped NUL byte can affect sort vs separator boundary
	}
	indexKey := k
	if !idx.Unique {
		pkBytes, gerr := idxTree.Get([]byte(k))
		if gerr != nil {
			return nil, false
		}
		pkStr := string(pkBytes)
		suffixLen := len(pkStr) + 1
		if len(indexKey) <= suffixLen || indexKey[len(indexKey)-suffixLen] != '\x00' || !strings.HasSuffix(indexKey, pkStr) {
			return nil, false
		}
		indexKey = indexKey[:len(indexKey)-suffixLen]
	}
	val, decOK := decodeIndexKeyPart(indexKey, col)
	if !decOK {
		return nil, false
	}
	cat.coveringScans.Add(1)
	return val, true
}

// tryCoveringTextRangeScan answers a single-table SELECT with a text/datetime
// range (col >= lo, col < hi, BETWEEN) or prefix LIKE ('abc%') purely from a
// single-column non-folded secondary index when every referenced column is
// covered by that index column and the single-column primary key.
func (cat *Catalog) tryCoveringTextRangeScan(
	table *TableDef,
	stmt *query.SelectStmt,
	selectCols []selectColInfo,
	args []interface{},
) ([][]interface{}, bool, error) {
	if table == nil || stmt == nil || stmt.Where == nil || stmt.AsOf != nil {
		return nil, false, nil
	}
	if len(stmt.Joins) > 0 || len(stmt.GroupBy) > 0 || stmt.Having != nil || table.Partition != nil || table.Type == "foreign" || hasSubqueries(stmt) {
		return nil, false, nil
	}
	alias := ""
	if stmt.From != nil {
		alias = stmt.From.Alias
	}

	// Extract range / LIKE-prefix bounds per column from top-level AND conjuncts.
	type colBounds struct {
		col *ColumnDef
		lo  *textRangeBound
		hi  *textRangeBound
	}
	byCol := map[string]*colBounds{}
	unqualWhere := unqualifyIndexExpr(stmt.Where, table.Name, []string{alias})
	for _, cj := range andConjuncts(unqualWhere) {
		switch e := cj.(type) {
		case *query.BinaryExpr:
			b, ok := cat.textBound(table.Name, e, args)
			if !ok {
				continue
			}
			col := columnByName(table, b.col)
			if col == nil || timeColumn(col) {
				continue
			}
			cb := byCol[strings.ToLower(col.Name)]
			if cb == nil {
				cb = &colBounds{col: col}
				byCol[strings.ToLower(col.Name)] = cb
			}
			bc := b
			if b.lower {
				if cb.lo == nil || b.val > cb.lo.val {
					cb.lo = &bc
				}
			} else if cb.hi == nil || b.val < cb.hi.val {
				cb.hi = &bc
			}
		case *query.BetweenExpr:
			id, isID := e.Expr.(*query.Identifier)
			if !isID || e.Not {
				continue
			}
			col := columnByName(table, id.Name)
			if col == nil || col.Type != "TEXT" || timeColumn(col) {
				continue
			}
			lo, ok1 := cat.extractLiteralValue(e.Lower, args).(string)
			hi, ok2 := cat.extractLiteralValue(e.Upper, args).(string)
			if !ok1 || !ok2 || noDateBetweenBound(table, col.Name, lo, hi) {
				continue
			}
			cb := byCol[strings.ToLower(col.Name)]
			if cb == nil {
				cb = &colBounds{col: col}
				byCol[strings.ToLower(col.Name)] = cb
			}
			loB := &textRangeBound{col: col.Name, val: lo, lower: true, inclusive: true}
			hiB := &textRangeBound{col: col.Name, val: hi, inclusive: true}
			if cb.lo == nil || lo > cb.lo.val {
				cb.lo = loB
			}
			if cb.hi == nil || hi < cb.hi.val {
				cb.hi = hiB
			}
		case *query.LikeExpr:
			id, isID := e.Expr.(*query.Identifier)
			if !isID || e.Not || e.Escape != nil {
				continue
			}
			pat, ok := cat.extractLiteralValue(e.Pattern, args).(string)
			if !ok {
				continue
			}
			end := strings.IndexAny(pat, "%_\\")
			if end <= 0 {
				continue
			}
			col := columnByName(table, id.Name)
			if col == nil || col.Type != "TEXT" || timeColumn(col) {
				continue
			}
			prefix := pat[:end]
			cb := byCol[strings.ToLower(col.Name)]
			if cb == nil {
				cb = &colBounds{col: col}
				byCol[strings.ToLower(col.Name)] = cb
			}
			loB := &textRangeBound{col: col.Name, val: prefix, lower: true, inclusive: true}
			hiB := &textRangeBound{col: col.Name, val: prefix, inclusive: true, prefix: true}
			if cb.lo == nil || prefix > cb.lo.val {
				cb.lo = loB
			}
			if cb.hi == nil || prefix < cb.hi.val {
				cb.hi = hiB
			}
		}
	}
	if len(byCol) == 0 {
		return nil, false, nil
	}

	// Collect ALL columns referenced in SELECT, ORDER BY, and WHERE.
	needed := make(map[int]struct{}, len(selectCols)+2)
	for _, ci := range selectCols {
		if ci.isAggregate || ci.hasEmbeddedAgg || ci.isWindow || len(ci.embeddedWindows) > 0 {
			return nil, false, nil
		}
		if ci.index >= 0 && ci.index < len(table.Columns) {
			needed[ci.index] = struct{}{}
		}
		if ci.originalExpr != nil {
			if _, isStar := ci.originalExpr.(*query.StarExpr); isStar {
				return nil, false, nil
			}
			if !collectExprTableColIndices(table, alias, ci.originalExpr, needed) {
				return nil, false, nil
			}
		}
	}
	for _, ob := range stmt.OrderBy {
		if ob != nil && !collectExprTableColIndices(table, alias, ob.Expr, needed) {
			return nil, false, nil
		}
	}
	if !collectExprTableColIndices(table, alias, stmt.Where, needed) {
		return nil, false, nil
	}

	pkCol, pkColIdx, hasDecodablePK := canDecodeSinglePKColumn(table)

	// Pick a bounded column with a single-column covering non-folded index.
	colNames := make([]string, 0, len(byCol))
	for k := range byCol {
		colNames = append(colNames, k)
	}
	sort.Strings(colNames)

	for _, keyName := range colNames {
		cb := byCol[keyName]
		col := cb.col
		colIdx := table.GetColumnIndex(col.Name)
		if colIdx < 0 {
			continue
		}
		idxName := cat.lookupIndexFor(table.Name, col.Name)
		if idxName == "" {
			continue
		}
		idx := cat.indexes[idxName]
		if idx == nil || idx.Status != IndexActive || idx.prefixKeyed() || len(idx.Columns) != 1 || !canDecodeIndexColumn(idx, col) {
			continue
		}
		// Check every needed column is either colIdx or pkColIdx.
		needPK := false
		covered := true
		for ni := range needed {
			if ni == colIdx {
				continue
			}
			if hasDecodablePK && ni == pkColIdx {
				needPK = true
				continue
			}
			covered = false
			break
		}
		if !covered {
			continue
		}
		tree := cat.indexTrees[idxName]
		if tree == nil {
			continue
		}
		// Ensure no non-string keys exist in the index (they sort before "S:").
		if ranged, ok := tree.(interface {
			KeysInRange(start, end []byte, limit int) ([]string, bool, error)
		}); ok {
			if other, complete, err := ranged.KeysInRange(nil, []byte("S:"), 1); err != nil || !complete || len(other) > 0 {
				continue
			}
		} else {
			continue
		}

		boundVal := func(v string) string {
			if n, ok := datetimeSearchValue(col, v).(string); ok {
				v = n
			}
			return indexColumnKey(idx, col, v)
		}
		start, end := "S:", "S;"
		if cb.lo != nil {
			start = boundVal(cb.lo.val)
		}
		if cb.hi != nil {
			end = boundVal(cb.hi.val) + "\x00\xff"
			if cb.hi.prefix {
				end = boundVal(cb.hi.val) + "\xff"
			}
		}
		if start > end {
			cat.coveringScans.Add(1)
			return nil, true, nil
		}

		iter, scanErr := tree.Scan([]byte(start), []byte(end))
		if scanErr != nil {
			return nil, false, fmt.Errorf("failed to scan covering range index %s: %w", idxName, scanErr)
		}
		defer iter.Close()

		needPKSort := len(stmt.OrderBy) == 0
		type keyedRow struct {
			pk  string
			row []interface{}
		}
		var keyed []keyedRow
		var result [][]interface{}

		for iter.HasNext() {
			rawKey, pkBytes, nextErr := iter.Next()
			if nextErr != nil {
				return nil, false, fmt.Errorf("failed to read covering range index %s: %w", idxName, nextErr)
			}
			pkStr := string(pkBytes)
			indexKey := string(rawKey)
			if !idx.Unique {
				suffixLen := len(pkStr) + 1
				if len(indexKey) <= suffixLen || indexKey[len(indexKey)-suffixLen] != '\x00' || !strings.HasSuffix(indexKey, pkStr) {
					return nil, false, nil
				}
				indexKey = indexKey[:len(indexKey)-suffixLen]
			}
			row := make([]interface{}, len(table.Columns))
			val, decOK := decodeIndexKeyPart(indexKey, col)
			if !decOK {
				return nil, false, nil
			}
			row[colIdx] = val
			if needPK {
				pkVal, pkOK := decodeSinglePKKey(pkStr, pkCol)
				if !pkOK {
					return nil, false, nil
				}
				row[pkColIdx] = pkVal
			}
			matched, evalErr := evaluateWhere(cat, row, table.Columns, stmt.Where, args)
			if evalErr != nil {
				return nil, false, evalErr
			}
			if !matched {
				continue
			}
			if needPKSort {
				keyed = append(keyed, keyedRow{pk: pkStr, row: row})
			} else {
				result = append(result, row)
			}
		}
		if needPKSort {
			sort.Slice(keyed, func(i, j int) bool {
				return keyed[i].pk < keyed[j].pk
			})
			result = make([][]interface{}, len(keyed))
			for i := range keyed {
				result[i] = keyed[i].row
			}
		}
		cat.coveringScans.Add(1)
		return result, true, nil
	}
	return nil, false, nil
}

// tryCoveringOrderedIndexScan answers paginated ORDER BY <indexed TEXT/DATETIME>
// [ASC|DESC] LIMIT n [OFFSET m] queries purely from a single-column or composite
// secondary index via KeysPage, stopping after n+m matching rows with zero
// primary table reads.
func (cat *Catalog) tryCoveringOrderedIndexScan(
	table *TableDef,
	stmt *query.SelectStmt,
	selectCols []selectColInfo,
	args []interface{},
	hasWindowFuncs bool,
) ([][]interface{}, bool, error) {
	if table == nil || stmt == nil || stmt.AsOf != nil || stmt.Limit == nil || len(stmt.OrderBy) != 1 {
		return nil, false, nil
	}
	if len(stmt.Joins) > 0 || len(stmt.GroupBy) > 0 || stmt.Having != nil || table.Partition != nil || table.Type == "foreign" || hasSubqueries(stmt) {
		return nil, false, nil
	}
	if ts := cat.getCurrentTxn(); ts != nil && ts.pendingLen() > 0 {
		if len(ts.pendingWriteMapsFor(table)) > 0 {
			return nil, false, nil
		}
	}
	col, desc, want, ok := cat.orderedLimitShape(table, stmt, args, hasWindowFuncs)
	if !ok || col.Type != "TEXT" || stmt.OrderBy[0].NullsSpecified ||
		enumValues(col.SQLType) != nil || timeColumn(col) || columnFolds(col) {
		return nil, false, nil
	}
	alias := ""
	if stmt.From != nil {
		alias = stmt.From.Alias
	}

	// Collect all columns needed by SELECT and ORDER BY.
	baseNeeded := make(map[int]struct{}, len(selectCols)+2)
	for _, ci := range selectCols {
		if ci.isAggregate || ci.hasEmbeddedAgg || ci.isWindow || len(ci.embeddedWindows) > 0 {
			return nil, false, nil
		}
		if ci.index >= 0 && ci.index < len(table.Columns) {
			baseNeeded[ci.index] = struct{}{}
		}
		if ci.originalExpr != nil {
			if _, isStar := ci.originalExpr.(*query.StarExpr); isStar {
				return nil, false, nil
			}
			if !collectExprTableColIndices(table, alias, ci.originalExpr, baseNeeded) {
				return nil, false, nil
			}
		}
	}
	if !collectExprTableColIndices(table, alias, stmt.OrderBy[0].Expr, baseNeeded) {
		return nil, false, nil
	}
	pkCol, pkColIdx, hasDecodablePK := canDecodeSinglePKColumn(table)

	// Path 1: Composite ordered covering walk (`WHERE a = ? [AND ...] ORDER BY col [DESC] LIMIT n`).
	if stmt.Where != nil {
		if rows, ok, err := cat.tryCoveringCompositeOrderedWalk(table, stmt, alias, col, desc, want, baseNeeded, pkCol, pkColIdx, hasDecodablePK, args); ok || err != nil {
			return rows, ok, err
		}
	}

	// Path 2: Single-column ordered covering walk (`[WHERE ...] ORDER BY col [DESC] LIMIT n`).
	colIdx := table.GetColumnIndex(col.Name)
	if colIdx < 0 {
		return nil, false, nil
	}
	idxName := cat.lookupIndexFor(table.Name, col.Name)
	if idxName == "" {
		return nil, false, nil
	}
	idx := cat.indexes[idxName]
	if idx == nil || idx.Status != IndexActive || idx.prefixKeyed() || len(idx.Columns) != 1 || !canDecodeIndexColumn(idx, col) {
		return nil, false, nil
	}
	needed := make(map[int]struct{}, len(baseNeeded)+2)
	for ni := range baseNeeded {
		needed[ni] = struct{}{}
	}
	if stmt.Where != nil && !collectExprTableColIndices(table, alias, stmt.Where, needed) {
		return nil, false, nil
	}
	needPK := false
	for ni := range needed {
		if ni == colIdx {
			continue
		}
		if hasDecodablePK && ni == pkColIdx {
			needPK = true
			continue
		}
		return nil, false, nil
	}
	idxTree, ok := cat.indexTrees[idxName].(interface {
		KeysPage(from string, n int, desc bool) ([]string, error)
		KeysInRange(start, end []byte, limit int) ([]string, bool, error)
		Get(key []byte) ([]byte, error)
		Size() int
	})
	if !ok {
		return nil, false, nil
	}
	notNull := col.NotNull || col.PrimaryKey || containsFold(table.PrimaryKey, col.Name)
	if !notNull {
		if tableTree, exists := cat.tableTrees[table.Name]; exists && idxTree.Size() >= int(tableTree.Size()) {
			notNull = true
		}
	}
	from, nullFree := cat.orderedWalkStart(idx, col, stmt.Where, args, desc)
	if nullFree {
		notNull = true
	}
	if !desc && !notNull {
		return nil, false, nil
	}
	if other, complete, err := idxTree.KeysInRange(nil, []byte("S:"), 1); err != nil || !complete || len(other) > 0 {
		return nil, false, nil
	}

	batch := want * 2
	if batch < 64 {
		batch = 64
	}
	limit := idxTree.Size()/2 + want
	type keyedRow struct {
		pk  string
		row []interface{}
	}
	var out []keyedRow
	scanned := 0
	for len(out) < want {
		keys, err := idxTree.KeysPage(from, batch, desc)
		if err != nil {
			return nil, false, nil
		}
		if len(keys) == 0 {
			break
		}
		for _, k := range keys {
			scanned++
			pkBytes, gerr := idxTree.Get([]byte(k))
			if gerr != nil {
				continue
			}
			pkStr := string(pkBytes)
			indexKey := k
			if !idx.Unique {
				suffixLen := len(pkStr) + 1
				if len(indexKey) <= suffixLen || indexKey[len(indexKey)-suffixLen] != '\x00' || !strings.HasSuffix(indexKey, pkStr) {
					return nil, false, nil
				}
				indexKey = indexKey[:len(indexKey)-suffixLen]
			}
			row := make([]interface{}, len(table.Columns))
			val, decOK := decodeIndexKeyPart(indexKey, col)
			if !decOK {
				return nil, false, nil
			}
			row[colIdx] = val
			if needPK {
				pkVal, pkOK := decodeSinglePKKey(pkStr, pkCol)
				if !pkOK {
					return nil, false, nil
				}
				row[pkColIdx] = pkVal
			}
			if stmt.Where != nil {
				matched, evalErr := evaluateWhere(cat, row, table.Columns, stmt.Where, args)
				if evalErr != nil {
					return nil, false, evalErr
				}
				if !matched {
					continue
				}
			}
			out = append(out, keyedRow{pk: pkStr, row: row})
			if len(out) >= want {
				break
			}
		}
		if scanned > limit && len(out) < want {
			return nil, false, nil
		}
		from = keys[len(keys)-1]
		if batch < 4096 {
			batch *= 2
		}
	}
	if len(out) < want && !notNull {
		return nil, false, nil
	}
	// Sort by pkKey ascending so selectUnlocked's BackwardTies reversal + stable
	// sort reproduces MySQL's exact tie order for both ASC and DESC walks.
	sort.Slice(out, func(i, j int) bool {
		return out[i].pk < out[j].pk
	})
	result := make([][]interface{}, len(out))
	for i := range out {
		result[i] = out[i].row
	}
	cat.coveringScans.Add(1)
	return result, true, nil
}

func (cat *Catalog) tryCoveringCompositeOrderedWalk(
	table *TableDef,
	stmt *query.SelectStmt,
	alias string,
	orderCol *ColumnDef,
	desc bool,
	want int,
	baseNeeded map[int]struct{},
	pkCol *ColumnDef,
	pkColIdx int,
	hasDecodablePK bool,
	args []interface{},
) ([][]interface{}, bool, error) {
	conjuncts := andConjuncts(stmt.Where)
	if len(conjuncts) == 0 {
		return nil, false, nil
	}
	eqs := make(map[string]coveringIndexedEq, len(conjuncts))
	var residual []query.Expression
	for _, cj := range conjuncts {
		eq, isEq := extractExactIndexEquality(table, alias, cj, args)
		if !isEq {
			residual = append(residual, cj)
			continue
		}
		lower := strings.ToLower(eq.col.Name)
		if _, dup := eqs[lower]; dup {
			residual = append(residual, cj)
			continue
		}
		eqs[lower] = coveringIndexedEq{exactIndexEq: eq, expr: cj}
	}
	if len(eqs) == 0 {
		return nil, false, nil
	}
	resNeeded := make(map[int]struct{}, len(baseNeeded)+len(residual))
	for ni := range baseNeeded {
		resNeeded[ni] = struct{}{}
	}
	for _, r := range residual {
		if !collectExprTableColIndices(table, alias, r, resNeeded) {
			return nil, false, nil
		}
	}

	names := make([]string, 0, 4)
	for name, idx := range cat.indexes {
		if idx != nil && idx.TableName == table.Name {
			names = append(names, name)
		}
	}
	sort.Strings(names)

	var best *coveringIndexCandidate
	for _, name := range names {
		idx := cat.indexes[name]
		if idx.Status != IndexActive || idx.prefixKeyed() || len(idx.Columns) < 2 {
			continue
		}
		k := 0
		matchedCols := make(map[string]struct{}, len(idx.Columns))
		for _, colName := range idx.Columns {
			if query.IsFunctionalKeyPart(colName) {
				break
			}
			lower := strings.ToLower(colName)
			if _, isEq := eqs[lower]; !isEq || !indexServesColumn(table, idx, colName) {
				break
			}
			matchedCols[lower] = struct{}{}
			k++
		}
		if k == 0 || k >= len(idx.Columns) || !strings.EqualFold(idx.Columns[k], orderCol.Name) {
			continue
		}
		if !indexCompleteForPrefix(table, idx, k) {
			continue
		}
		extraPreds := make([]query.Expression, 0, len(residual)+len(eqs)-k)
		extraPreds = append(extraPreds, residual...)
		needed := make(map[int]struct{}, len(resNeeded)+len(eqs))
		for ni := range resNeeded {
			needed[ni] = struct{}{}
		}
		for lower, eq := range eqs {
			if _, consumed := matchedCols[lower]; !consumed {
				extraPreds = append(extraPreds, eq.expr)
				ci := table.GetColumnIndex(eq.col.Name)
				if ci < 0 {
					needed = nil
					break
				}
				needed[ci] = struct{}{}
			}
		}
		if needed == nil {
			continue
		}
		idxPosByTableCol := make(map[int]int, len(idx.Columns))
		for pos, colName := range idx.Columns {
			if query.IsFunctionalKeyPart(colName) {
				continue
			}
			if ci := table.GetColumnIndex(colName); ci >= 0 && ci < len(table.Columns) {
				if _, exists := idxPosByTableCol[ci]; !exists {
					idxPosByTableCol[ci] = pos
				}
			}
		}
		neededIdxPos := make(map[int]int, len(needed))
		needPK := false
		covered := true
		for ci := range needed {
			if pos, inIdx := idxPosByTableCol[ci]; inIdx && canDecodeIndexColumn(idx, &table.Columns[ci]) {
				neededIdxPos[ci] = pos
				continue
			}
			if hasDecodablePK && ci == pkColIdx {
				needPK = true
				continue
			}
			covered = false
			break
		}
		if !covered {
			continue
		}
		cand := &coveringIndexCandidate{
			name:         name,
			idx:          idx,
			prefixK:      k,
			extraPreds:   extraPreds,
			neededIdxPos: neededIdxPos,
			needPK:       needPK,
			pkCol:        pkCol,
			pkColIdx:     pkColIdx,
		}
		if best == nil || cand.prefixK > best.prefixK {
			best = cand
		}
	}
	if best == nil {
		return nil, false, nil
	}
	idxTree, ok := cat.indexTrees[best.name].(interface {
		KeysPage(from string, n int, desc bool) ([]string, error)
		Get(key []byte) ([]byte, error)
		Size() int
	})
	if !ok {
		return nil, false, nil
	}
	parts := make([]string, best.prefixK)
	for i := 0; i < best.prefixK; i++ {
		eq := eqs[strings.ToLower(best.idx.Columns[i])]
		parts[i] = indexColumnKey(best.idx, eq.col, eq.val)
	}
	prefix := strings.Join(parts, "\x00") + "\x00"
	from := prefix
	if desc {
		from = prefix + "\xff"
	}
	batch := want * 2
	if batch < 64 {
		batch = 64
	}
	limit := idxTree.Size()/2 + want
	type keyedRow struct {
		pk  string
		row []interface{}
	}
	var out []keyedRow
	scanned := 0
	for len(out) < want {
		keys, err := idxTree.KeysPage(from, batch, desc)
		if err != nil {
			return nil, false, nil
		}
		if len(keys) == 0 {
			break
		}
		done := false
		for _, k := range keys {
			if !strings.HasPrefix(k, prefix) {
				done = true
				break
			}
			rest := k[len(prefix):]
			if !strings.HasPrefix(rest, "S:") && !strings.HasPrefix(rest, typeTaggedKey(nil)) {
				return nil, false, nil
			}
			scanned++
			pkBytes, gerr := idxTree.Get([]byte(k))
			if gerr != nil {
				continue
			}
			pkStr := string(pkBytes)
			indexKey := k
			if !best.idx.Unique {
				suffixLen := len(pkStr) + 1
				if len(indexKey) <= suffixLen || indexKey[len(indexKey)-suffixLen] != '\x00' || !strings.HasSuffix(indexKey, pkStr) {
					return nil, false, nil
				}
				indexKey = indexKey[:len(indexKey)-suffixLen]
			}
			row := make([]interface{}, len(table.Columns))
			if len(best.neededIdxPos) > 0 {
				keyParts, splitOK := splitCompositeIndexParts(indexKey, len(best.idx.Columns))
				if !splitOK {
					return nil, false, nil
				}
				for ci, pos := range best.neededIdxPos {
					val, decOK := decodeIndexKeyPart(keyParts[pos], &table.Columns[ci])
					if !decOK {
						return nil, false, nil
					}
					row[ci] = val
				}
			}
			if best.needPK {
				pkVal, pkOK := decodeSinglePKKey(pkStr, best.pkCol)
				if !pkOK {
					return nil, false, nil
				}
				row[best.pkColIdx] = pkVal
			}
			matched := true
			for _, pred := range best.extraPreds {
				m, evalErr := evaluateWhere(cat, row, table.Columns, pred, args)
				if evalErr != nil {
					return nil, false, evalErr
				}
				if !m {
					matched = false
					break
				}
			}
			if matched {
				out = append(out, keyedRow{pk: pkStr, row: row})
				if len(out) >= want {
					break
				}
			}
		}
		if done || (scanned > limit && len(out) < want) {
			if !done {
				return nil, false, nil
			}
			break
		}
		from = keys[len(keys)-1]
		if batch < 4096 {
			batch *= 2
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].pk < out[j].pk
	})
	result := make([][]interface{}, len(out))
	for i := range out {
		result[i] = out[i].row
	}
	cat.coveringScans.Add(1)
	return result, true, nil
}

// planCoveringTextRangeIndex reports the index name if stmt qualifies for
// tryCoveringTextRangeScan (used by EXPLAIN to report Using index without
// scanning the index).
func (cat *Catalog) planCoveringTextRangeIndex(table *TableDef, stmt *query.SelectStmt) (string, bool) {
	if table == nil || stmt == nil || stmt.Where == nil || stmt.AsOf != nil {
		return "", false
	}
	if len(stmt.Joins) > 0 || len(stmt.GroupBy) > 0 || stmt.Having != nil || table.Partition != nil || table.Type == "foreign" || hasSubqueries(stmt) {
		return "", false
	}
	alias := ""
	if stmt.From != nil {
		alias = stmt.From.Alias
	}
	unqualWhere := unqualifyIndexExpr(stmt.Where, table.Name, []string{alias})
	bounded := map[string]*ColumnDef{}
	for _, cj := range andConjuncts(unqualWhere) {
		switch e := cj.(type) {
		case *query.BinaryExpr:
			if b, ok := cat.textBound(table.Name, e, nil); ok {
				if col := columnByName(table, b.col); col != nil && !timeColumn(col) {
					bounded[strings.ToLower(col.Name)] = col
				}
			}
		case *query.BetweenExpr:
			if id, isID := e.Expr.(*query.Identifier); isID && !e.Not {
				if col := columnByName(table, id.Name); col != nil && col.Type == "TEXT" && !timeColumn(col) {
					bounded[strings.ToLower(col.Name)] = col
				}
			}
		case *query.LikeExpr:
			if id, isID := e.Expr.(*query.Identifier); isID && !e.Not && e.Escape == nil {
				if pat, ok := cat.extractLiteralValue(e.Pattern, nil).(string); ok && strings.IndexAny(pat, "%_\\") > 0 {
					if col := columnByName(table, id.Name); col != nil && col.Type == "TEXT" && !timeColumn(col) {
						bounded[strings.ToLower(col.Name)] = col
					}
				}
			}
		}
	}
	if len(bounded) == 0 {
		return "", false
	}
	needed := make(map[int]struct{}, len(stmt.Columns)+2)
	for _, colExpr := range stmt.Columns {
		actual := colExpr
		if ae, ok := actual.(*query.AliasExpr); ok {
			actual = ae.Expr
		}
		if _, isStar := actual.(*query.StarExpr); isStar {
			return "", false
		}
		var aggs []*query.FunctionCall
		collectAggregatesFromExpr(actual, &aggs)
		var wins []*query.WindowExpr
		query.CollectWindowExprs(actual, &wins)
		if len(aggs) > 0 || len(wins) > 0 {
			return "", false
		}
		if !collectExprTableColIndices(table, alias, actual, needed) {
			return "", false
		}
	}
	for _, ob := range stmt.OrderBy {
		if ob != nil && !collectExprTableColIndices(table, alias, ob.Expr, needed) {
			return "", false
		}
	}
	if !collectExprTableColIndices(table, alias, stmt.Where, needed) {
		return "", false
	}
	_, pkColIdx, hasDecodablePK := canDecodeSinglePKColumn(table)
	keys := make([]string, 0, len(bounded))
	for k := range bounded {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		col := bounded[k]
		colIdx := table.GetColumnIndex(col.Name)
		if colIdx < 0 {
			continue
		}
		idxName := cat.lookupIndexFor(table.Name, col.Name)
		idx := cat.indexes[idxName]
		if idx == nil || idx.Status != IndexActive || idx.prefixKeyed() || len(idx.Columns) != 1 || !canDecodeIndexColumn(idx, col) {
			continue
		}
		covered := true
		for ni := range needed {
			if ni == colIdx || (hasDecodablePK && ni == pkColIdx) {
				continue
			}
			covered = false
			break
		}
		if covered {
			return idxName, true
		}
	}
	return "", false
}

// planCoveringOrderedIndex reports the index name and LIMIT+OFFSET target if
// stmt qualifies for tryCoveringOrderedIndexScan (used by EXPLAIN).
func (cat *Catalog) planCoveringOrderedIndex(table *TableDef, stmt *query.SelectStmt) (string, int, bool) {
	if table == nil || stmt == nil || stmt.AsOf != nil || stmt.Limit == nil || len(stmt.OrderBy) != 1 {
		return "", 0, false
	}
	if len(stmt.Joins) > 0 || len(stmt.GroupBy) > 0 || stmt.Having != nil || table.Partition != nil || table.Type == "foreign" || hasSubqueries(stmt) {
		return "", 0, false
	}
	col, desc, want, ok := cat.orderedLimitShape(table, stmt, nil, false)
	if !ok || col.Type != "TEXT" || stmt.OrderBy[0].NullsSpecified ||
		enumValues(col.SQLType) != nil || timeColumn(col) || columnFolds(col) {
		return "", 0, false
	}
	alias := ""
	if stmt.From != nil {
		alias = stmt.From.Alias
	}
	baseNeeded := make(map[int]struct{}, len(stmt.Columns)+2)
	for _, colExpr := range stmt.Columns {
		actual := colExpr
		if ae, ok := actual.(*query.AliasExpr); ok {
			actual = ae.Expr
		}
		if _, isStar := actual.(*query.StarExpr); isStar {
			return "", 0, false
		}
		var aggs []*query.FunctionCall
		collectAggregatesFromExpr(actual, &aggs)
		var wins []*query.WindowExpr
		query.CollectWindowExprs(actual, &wins)
		if len(aggs) > 0 || len(wins) > 0 {
			return "", 0, false
		}
		if !collectExprTableColIndices(table, alias, actual, baseNeeded) {
			return "", 0, false
		}
	}
	if !collectExprTableColIndices(table, alias, stmt.OrderBy[0].Expr, baseNeeded) {
		return "", 0, false
	}
	_, pkColIdx, hasDecodablePK := canDecodeSinglePKColumn(table)

	// Check composite ordered covering index when WHERE has leading equalities.
	if stmt.Where != nil {
		if cand, _ := cat.planCoveringIndex(table, stmt, nil, nil); cand != nil &&
			cand.prefixK < len(cand.idx.Columns) && strings.EqualFold(cand.idx.Columns[cand.prefixK], col.Name) {
			return cand.name, want, true
		}
	}

	// Check single-column ordered covering index.
	colIdx := table.GetColumnIndex(col.Name)
	idxName := cat.lookupIndexFor(table.Name, col.Name)
	idx := cat.indexes[idxName]
	if colIdx < 0 || idx == nil || idx.Status != IndexActive || idx.prefixKeyed() || len(idx.Columns) != 1 || !canDecodeIndexColumn(idx, col) {
		return "", 0, false
	}
	notNull := col.NotNull || col.PrimaryKey || containsFold(table.PrimaryKey, col.Name)
	if !desc && !notNull {
		_, nullFree := cat.orderedWalkStart(idx, col, stmt.Where, nil, desc)
		if !nullFree {
			return "", 0, false
		}
	}
	needed := make(map[int]struct{}, len(baseNeeded)+2)
	for ni := range baseNeeded {
		needed[ni] = struct{}{}
	}
	if stmt.Where != nil && !collectExprTableColIndices(table, alias, stmt.Where, needed) {
		return "", 0, false
	}
	for ni := range needed {
		if ni == colIdx || (hasDecodablePK && ni == pkColIdx) {
			continue
		}
		return "", 0, false
	}
	return idxName, want, true
}

// extractExactInList parses `col IN (lit1, lit2, ...)` into its column and
// deduplicated non-null values matching exact index key semantics.
func extractExactInList(table *TableDef, alias string, expr query.Expression, args []interface{}) (*ColumnDef, []interface{}, bool) {
	inExpr, ok := expr.(*query.InExpr)
	if !ok || inExpr.Not || inExpr.Subquery != nil || inExpr.Compare != 0 || len(inExpr.List) == 0 || len(inExpr.List) > 1024 {
		return nil, nil, false
	}
	name := columnRefName(inExpr.Expr, table.Name, alias)
	if name == "" {
		return nil, nil, false
	}
	col := columnByName(table, name)
	if col == nil || col.Generated != "" {
		return nil, nil, false
	}
	vals := make([]interface{}, 0, len(inExpr.List))
	for _, item := range inExpr.List {
		if _, isNull := item.(*query.NullLiteral); isNull {
			continue // NULL never matches IN
		}
		var val interface{}
		switch v := item.(type) {
		case *query.StringLiteral:
			if v.Hex {
				return nil, nil, false
			}
			val = v.Value
		case *query.NumberLiteral:
			if v.Value != float64(int64(v.Value)) || strings.ContainsAny(v.Raw, ".eE") {
				return nil, nil, false
			}
			val = int64(v.Value)
		case *query.PlaceholderExpr:
			if v.Index < 0 || v.Index >= len(args) {
				return nil, nil, false
			}
			if args[v.Index] == nil {
				continue
			}
			val = args[v.Index]
		default:
			return nil, nil, false
		}
		switch col.Type {
		case "INTEGER":
			if _, isInt := val.(int64); !isInt {
				if i, isInt := val.(int); isInt {
					val = int64(i)
				} else {
					return nil, nil, false
				}
			}
			if col.SQLType != "" && (enumValues(col.SQLType) != nil || setValues(col.SQLType) != nil) {
				return nil, nil, false
			}
			if col.SQLType != "" && declaredLimitsFor(col.SQLType).isYear {
				val = datetimeSearchValue(col, val)
			}
		case "TEXT":
			if _, isStr := val.(string); !isStr {
				return nil, nil, false
			}
			if col.SQLType == "" || !plainTextType(col.SQLType) {
				return nil, nil, false
			}
		default:
			return nil, nil, false
		}
		vals = append(vals, val)
	}
	return col, vals, true
}

// planCoveringInList plans a covering index-only scan for ORM-style
// `WHERE col IN (v1, v2, ...)` queries on single-column or composite indexes.
func (cat *Catalog) planCoveringInList(
	table *TableDef,
	stmt *query.SelectStmt,
	selectCols []selectColInfo,
	args []interface{},
) (*coveringIndexCandidate, *ColumnDef, []interface{}) {
	if table == nil || stmt == nil || stmt.Where == nil || stmt.AsOf != nil {
		return nil, nil, nil
	}
	if len(stmt.Joins) > 0 || len(stmt.GroupBy) > 0 || stmt.Having != nil || table.Partition != nil || table.Type == "foreign" || hasSubqueries(stmt) {
		return nil, nil, nil
	}
	alias := ""
	if stmt.From != nil {
		alias = stmt.From.Alias
	}
	conjuncts := andConjuncts(stmt.Where)
	if len(conjuncts) == 0 {
		return nil, nil, nil
	}
	var inCol *ColumnDef
	var inVals []interface{}
	var residual []query.Expression
	for _, cj := range conjuncts {
		if inCol == nil {
			if col, vals, ok := extractExactInList(table, alias, cj, args); ok {
				inCol, inVals = col, vals
				continue
			}
		}
		residual = append(residual, cj)
	}
	if inCol == nil {
		return nil, nil, nil
	}

	needed := make(map[int]struct{}, len(stmt.Columns)+len(residual)+2)
	if selectCols != nil {
		for _, ci := range selectCols {
			if ci.isAggregate || ci.hasEmbeddedAgg || ci.isWindow || len(ci.embeddedWindows) > 0 {
				return nil, nil, nil
			}
			if ci.index >= 0 && ci.index < len(table.Columns) {
				needed[ci.index] = struct{}{}
			}
			if ci.originalExpr != nil {
				if _, isStar := ci.originalExpr.(*query.StarExpr); isStar {
					return nil, nil, nil
				}
				if !collectExprTableColIndices(table, alias, ci.originalExpr, needed) {
					return nil, nil, nil
				}
			}
		}
	} else {
		for _, colExpr := range stmt.Columns {
			actual := colExpr
			if ae, ok := actual.(*query.AliasExpr); ok {
				actual = ae.Expr
			}
			if _, isStar := actual.(*query.StarExpr); isStar {
				return nil, nil, nil
			}
			var aggs []*query.FunctionCall
			collectAggregatesFromExpr(actual, &aggs)
			var wins []*query.WindowExpr
			query.CollectWindowExprs(actual, &wins)
			if len(aggs) > 0 || len(wins) > 0 {
				return nil, nil, nil
			}
			if !collectExprTableColIndices(table, alias, actual, needed) {
				return nil, nil, nil
			}
		}
	}
	for _, ob := range stmt.OrderBy {
		if ob != nil && !collectExprTableColIndices(table, alias, ob.Expr, needed) {
			return nil, nil, nil
		}
	}
	for _, r := range residual {
		if !collectExprTableColIndices(table, alias, r, needed) {
			return nil, nil, nil
		}
	}

	pkCol, pkColIdx, hasDecodablePK := canDecodeSinglePKColumn(table)
	names := make([]string, 0, 4)
	for name, idx := range cat.indexes {
		if idx != nil && idx.TableName == table.Name {
			names = append(names, name)
		}
	}
	sort.Strings(names)

	for _, name := range names {
		idx := cat.indexes[name]
		if idx.Status != IndexActive || idx.prefixKeyed() || len(idx.Columns) == 0 || cat.indexTrees[name] == nil {
			continue
		}
		if query.IsFunctionalKeyPart(idx.Columns[0]) || !strings.EqualFold(idx.Columns[0], inCol.Name) {
			continue
		}
		if !indexServesColumn(table, idx, idx.Columns[0]) || !indexCompleteForPrefix(table, idx, 1) {
			continue
		}
		idxPosByTableCol := make(map[int]int, len(idx.Columns))
		for pos, colName := range idx.Columns {
			if query.IsFunctionalKeyPart(colName) {
				continue
			}
			if ci := table.GetColumnIndex(colName); ci >= 0 && ci < len(table.Columns) {
				if _, exists := idxPosByTableCol[ci]; !exists {
					idxPosByTableCol[ci] = pos
				}
			}
		}
		neededIdxPos := make(map[int]int, len(needed))
		needPK := false
		covered := true
		for ci := range needed {
			if pos, inIdx := idxPosByTableCol[ci]; inIdx && canDecodeIndexColumn(idx, &table.Columns[ci]) {
				neededIdxPos[ci] = pos
				continue
			}
			if hasDecodablePK && ci == pkColIdx {
				needPK = true
				continue
			}
			covered = false
			break
		}
		if !covered {
			continue
		}
		return &coveringIndexCandidate{
			name:         name,
			idx:          idx,
			prefixK:      1,
			extraPreds:   residual,
			neededIdxPos: neededIdxPos,
			needPK:       needPK,
			pkCol:        pkCol,
			pkColIdx:     pkColIdx,
		}, inCol, inVals
	}
	return nil, nil, nil
}

// tryCoveringInListScan executes a planned covering index IN-list scan with
// zero primary table reads.
func (cat *Catalog) tryCoveringInListScan(
	table *TableDef,
	stmt *query.SelectStmt,
	selectCols []selectColInfo,
	args []interface{},
) ([][]interface{}, bool, error) {
	cand, inCol, inVals := cat.planCoveringInList(table, stmt, selectCols, args)
	if cand == nil {
		return nil, false, nil
	}
	if len(inVals) == 0 {
		cat.coveringScans.Add(1)
		return nil, true, nil
	}

	tree := cat.indexTrees[cand.name]
	seenKey := make(map[string]struct{}, len(inVals))
	type keyedRow struct {
		pk  string
		row []interface{}
	}
	var keyed []keyedRow

	decodeAndFilter := func(indexKey, pkStr string) ([]interface{}, bool, bool, error) {
		row := make([]interface{}, len(table.Columns))
		if len(cand.neededIdxPos) > 0 {
			keyParts, splitOK := splitCompositeIndexParts(indexKey, len(cand.idx.Columns))
			if !splitOK {
				return nil, false, false, nil
			}
			for ci, pos := range cand.neededIdxPos {
				val, decOK := decodeIndexKeyPart(keyParts[pos], &table.Columns[ci])
				if !decOK {
					return nil, false, false, nil
				}
				row[ci] = val
			}
		}
		if cand.needPK {
			val, decOK := decodeSinglePKKey(pkStr, cand.pkCol)
			if !decOK {
				return nil, false, false, nil
			}
			row[cand.pkColIdx] = val
		}
		for _, pred := range cand.extraPreds {
			matched, evalErr := evaluateWhere(cat, row, table.Columns, pred, args)
			if evalErr != nil {
				return nil, false, true, evalErr
			}
			if !matched {
				return nil, false, true, nil
			}
		}
		return row, true, true, nil
	}

	for _, v := range inVals {
		prefix := indexColumnKey(cand.idx, inCol, v)
		if _, dup := seenKey[prefix]; dup {
			continue
		}
		seenKey[prefix] = struct{}{}

		if cand.idx.Unique && len(cand.idx.Columns) == 1 {
			pkBytes, gerr := tree.Get([]byte(prefix))
			if gerr != nil {
				continue
			}
			pkStr := string(pkBytes)
			row, matched, decOK, evalErr := decodeAndFilter(prefix, pkStr)
			if evalErr != nil {
				return nil, false, evalErr
			}
			if !decOK {
				return nil, false, nil
			}
			if matched {
				keyed = append(keyed, keyedRow{pk: pkStr, row: row})
			}
			continue
		}

		iter, scanErr := tree.Scan([]byte(prefix+"\x00"), []byte(prefix+"\x00\xff"))
		if scanErr != nil {
			return nil, false, fmt.Errorf("failed to scan covering IN index %s: %w", cand.name, scanErr)
		}
		for iter.HasNext() {
			rawKey, pkBytes, nextErr := iter.Next()
			if nextErr != nil {
				iter.Close()
				return nil, false, fmt.Errorf("failed to read covering IN index %s: %w", cand.name, nextErr)
			}
			pkStr := string(pkBytes)
			indexKey := string(rawKey)
			if !cand.idx.Unique {
				suffixLen := len(pkStr) + 1
				if len(indexKey) <= suffixLen || indexKey[len(indexKey)-suffixLen] != '\x00' || !strings.HasSuffix(indexKey, pkStr) {
					iter.Close()
					return nil, false, nil
				}
				indexKey = indexKey[:len(indexKey)-suffixLen]
			}
			row, matched, decOK, evalErr := decodeAndFilter(indexKey, pkStr)
			if evalErr != nil {
				iter.Close()
				return nil, false, evalErr
			}
			if !decOK {
				iter.Close()
				return nil, false, nil
			}
			if matched {
				keyed = append(keyed, keyedRow{pk: pkStr, row: row})
			}
		}
		iter.Close()
	}

	if len(stmt.OrderBy) == 0 && len(keyed) > 1 {
		sort.Slice(keyed, func(i, j int) bool {
			return keyed[i].pk < keyed[j].pk
		})
	}
	result := make([][]interface{}, len(keyed))
	for i := range keyed {
		result[i] = keyed[i].row
	}
	cat.coveringScans.Add(1)
	return result, true, nil
}
