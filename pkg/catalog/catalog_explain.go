package catalog

import (
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Access paths for EXPLAIN. EXPLAIN asked the cost-based optimizer package,
// which the read paths do not consult, so it printed "Seq Scan" with a
// guessed 1,000 rows for lookups served by an index. These report what the
// read paths do with the same selection functions.

// PrimaryKeyAccess is the index name TableAccess and JoinAccess report for
// primary-key lookups.
const PrimaryKeyAccess = "PRIMARY"

// SelectAccessInfo describes how a SELECT's main table is accessed for EXPLAIN.
type SelectAccessInfo struct {
	Index         string
	Indexed       bool
	Covering      bool
	IndexOrdered  bool
	FullText      bool
	PrefixRecheck bool // true when served by a prefix-keyed index requiring table predicate recheck
	Rows          int64
	Partitions    []string // non-nil for partitioned tables: surviving partition names after pruning
	TableRows     int64    // the table's rows (EXPLAIN's filtered estimate is at least one of them)
}

// matchExprInWhere returns the first top-level AND conjunct that is a positive
// MatchExpr predicate (bare MATCH or MATCH > 0 / >= c / != 0).
func (c *Catalog) matchExprInWhere(where query.Expression) *query.MatchExpr {
	for _, cj := range andConjuncts(where) {
		if m := c.positiveMatchExpr(cj, nil); m != nil {
			return m
		}
	}
	return nil
}

// isCountStarOrLiteral reports whether stmt is a single COUNT(*) / COUNT(<literal>)
// query eligible for countIndexEquality.
func isCountStarOrLiteral(stmt *query.SelectStmt) bool {
	if stmt == nil || len(stmt.Columns) != 1 || len(stmt.Joins) > 0 || len(stmt.GroupBy) > 0 ||
		stmt.Having != nil || stmt.Limit != nil || stmt.Offset != nil || stmt.AsOf != nil {
		return false
	}
	col := stmt.Columns[0]
	if ae, ok := col.(*query.AliasExpr); ok {
		col = ae.Expr
	}
	fc, ok := col.(*query.FunctionCall)
	if !ok || !strings.EqualFold(fc.Name, "COUNT") || len(fc.Args) != 1 || fc.Filter != nil || fc.Distinct {
		return false
	}
	switch fc.Args[0].(type) {
	case *query.StarExpr, *query.NumberLiteral, *query.StringLiteral, *query.BooleanLiteral:
		return true
	}
	return false
}

// TableAccess reports how a read of tableName (alias: how the statement
// names it) filtered by where finds its rows: through an index or the
// primary key (indexed; index is the index name, PrimaryKeyAccess, or ""
// when several lookups combine) or by scanning the table. rows is the
// number of candidate keys of a lookup, else the table's row count.
// Placeholders count as unknown values, so a lookup on one reads as a scan.
func (c *Catalog) TableAccess(tableName, alias string, where query.Expression) (index string, indexed bool, rows int64) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	index, indexed, _, rows = c.tableAccessLocked(tableName, alias, where)
	return index, indexed, rows
}

// TableAccessInfo is TableAccess returning full SelectAccessInfo metadata,
// including pruned partition names (for partitioned tables) and PrefixRecheck
// (for prefix-keyed indexes). Used by EXPLAIN UPDATE, DELETE, and JOIN.
func (c *Catalog) TableAccessInfo(tableName, alias string, where query.Expression) SelectAccessInfo {
	c.mu.RLock()
	defer c.mu.RUnlock()
	idx, indexed, fulltext, rows := c.tableAccessLocked(tableName, alias, where)
	info := SelectAccessInfo{
		Index:    idx,
		Indexed:  indexed,
		FullText: fulltext,
		Rows:     rows,
	}
	if idx != "" && idx != PrimaryKeyAccess {
		if idxDef := c.indexes[idx]; idxDef != nil && idxDef.prefixKeyed() {
			info.PrefixRecheck = true
		}
	}
	if table, ok := c.tables[tableName]; ok {
		info.TableRows = int64(c.tableRowCount(table))
	}
	if table, ok := c.tables[tableName]; ok && table.Partition != nil {
		treeNames, partNames, _ := c.prunePartitionTreeNames(table, alias, where, nil)
		info.Partitions = partNames
		var prunedRows int64
		for _, tn := range treeNames {
			if tr, exists := c.tableTrees[tn]; exists {
				prunedRows += int64(tr.Size())
			}
		}
		if !indexed {
			info.Rows = prunedRows
		}
	}
	return info
}

func (c *Catalog) tableAccessLocked(tableName, alias string, where query.Expression) (index string, indexed bool, fulltext bool, rows int64) {
	table, ok := c.tables[tableName]
	if !ok {
		return "", false, false, 0
	}
	rows = int64(c.tableRowCount(table))
	if where == nil || table.Type == "foreign" {
		return "", false, false, rows
	}
	unqualified := unqualifyIndexExpr(where, table.Name, []string{alias})
	if c.invisibleColumns.Load() {
		unqualified = functionalIndexWhere(table, unqualified, []string{table.Name, alias})
	}
	keys, ok, err := c.indexKeysForWhere(table.Name, unqualified, nil)
	if err != nil || !ok {
		return "", false, false, rows
	}
	if idxName, _, _ := c.compositePrefixIndex(table.Name, unqualified, nil); idxName != "" {
		index = idxName
	} else if idxName, _, _ := c.findUsableIndexWithArgs(table.Name, unqualified, nil); idxName != "" {
		index = idxName
	} else if m := c.matchExprInWhere(unqualified); m != nil {
		if ftsIdx, _ := c.matchFTSIndexFor(table.Name, m); ftsIdx != nil {
			index = ftsIdx.DisplayName()
			fulltext = true
		}
	} else if pIdx := c.findPrefixKeyedIndexName(table.Name, unqualified, nil); pIdx != "" {
		index = pIdx
	} else if col, _ := c.whereLookupRanges(table, unqualified, nil); col >= 0 {
		// A range or IN list of one column (the primary key's or an
		// index's) read through its keys: EXPLAIN showed index_merge.
		name := table.Columns[col].Name
		if len(table.PrimaryKey) == 1 && strings.EqualFold(table.PrimaryKey[0], name) {
			index = "__PK__"
		} else {
			index = c.lookupIndexFor(table.Name, name)
		}
	} else if col := c.likeLookupColumn(table, unqualified, nil); col >= 0 {
		index = c.lookupIndexFor(table.Name, table.Columns[col].Name) // a LIKE prefix's range
	}
	if index == "__PK__" {
		index = PrimaryKeyAccess
	}
	return index, true, fulltext, int64(len(keys))
}

// SelectAccess reports full EXPLAIN access metadata for a SELECT statement,
// including covering index-only scans (Using index) and FULLTEXT index lookups.
func (c *Catalog) SelectAccess(stmt *query.SelectStmt) SelectAccessInfo {
	if stmt == nil || stmt.From == nil || stmt.From.Name == "" {
		return SelectAccessInfo{}
	}
	c.mu.RLock()
	defer c.mu.RUnlock()

	alias := stmt.From.Alias
	if alias == "" {
		alias = stmt.From.Name
	}
	idx, indexed, fulltext, rows := c.tableAccessLocked(stmt.From.Name, alias, stmt.Where)
	info := SelectAccessInfo{
		Index:    idx,
		Indexed:  indexed,
		FullText: fulltext,
		Rows:     rows,
	}
	if idx != "" && idx != PrimaryKeyAccess {
		if idxDef := c.indexes[idx]; idxDef != nil && idxDef.prefixKeyed() {
			info.PrefixRecheck = true
		}
	}

	table, ok := c.tables[stmt.From.Name]
	if !ok {
		return info
	}
	info.TableRows = int64(c.tableRowCount(table))
	if table.Partition != nil {
		treeNames, partNames, _ := c.prunePartitionTreeNames(table, alias, stmt.Where, nil)
		info.Partitions = partNames
		var prunedRows int64
		for _, tn := range treeNames {
			if tr, exists := c.tableTrees[tn]; exists {
				prunedRows += int64(tr.Size())
			}
		}
		if !indexed {
			info.Rows = prunedRows
		}
		return info
	}
	if table.Type == "foreign" || stmt.AsOf != nil {
		return info
	}

	// Check covering ordered index walk (ORDER BY <indexed col> LIMIT n,
	// with or without WHERE).
	if len(stmt.Joins) == 0 && len(stmt.GroupBy) == 0 && stmt.Having == nil && stmt.Limit != nil && len(stmt.OrderBy) == 1 {
		if ordIdx, want, ok := c.planCoveringOrderedIndex(table, stmt); ok {
			info.Index = ordIdx
			info.Indexed = true
			info.Covering = true
			info.IndexOrdered = true
			info.FullText = false
			if want > 0 && (info.Rows == 0 || int64(want) < info.Rows) {
				info.Rows = int64(want)
			}
			return info
		}
	}

	if stmt.Where == nil {
		return info
	}

	// Check COUNT(*)/COUNT(1) index-only fast path first.
	if isCountStarOrLiteral(stmt) {
		if countIdx, _, ok := c.countIndexEqualityIndex(table, stmt.From.Alias, stmt.Where, nil); ok {
			info.Index = countIdx
			info.Indexed = true
			info.Covering = true
			info.FullText = false
			return info
		}
	}

	// Check covering index-only SELECT plan (equality prefix, simple aggregates,
	// or text/date range & LIKE).
	if len(stmt.Joins) == 0 && len(stmt.GroupBy) == 0 && stmt.Having == nil {
		if cand, _ := c.planCoveringIndex(table, stmt, nil, nil); cand != nil {
			info.Index = cand.name
			info.Indexed = true
			info.Covering = true
			info.FullText = false
			return info
		}
		if cand, _, _ := c.planCoveringInList(table, stmt, nil, nil); cand != nil {
			info.Index = cand.name
			info.Indexed = true
			info.Covering = true
			info.FullText = false
			return info
		}
		if aggCols, ok := simpleAggregateExplainCols(table, stmt); ok {
			if cand, _ := c.planCoveringIndexForCols(table, stmt, aggCols, nil, false); cand != nil {
				info.Index = cand.name
				info.Indexed = true
				info.Covering = true
				info.FullText = false
				return info
			}
		}
		if rangeIdx, ok := c.planCoveringTextRangeIndex(table, stmt); ok {
			info.Index = rangeIdx
			info.Indexed = true
			info.Covering = true
			info.FullText = false
			return info
		}
	}

	// Check covering index-only GROUP BY plan.
	if len(stmt.Joins) == 0 && len(stmt.GroupBy) > 0 {
		if gbCols, ok := groupByExplainCols(table, stmt); ok {
			if cand, _ := c.planCoveringIndexForCols(table, stmt, gbCols, nil, true); cand != nil {
				info.Index = cand.name
				info.Indexed = true
				info.Covering = true
				info.FullText = false
				return info
			}
		}
	}

	return info
}

// groupByExplainCols gathers table column indices referenced by a GROUP BY
// query's SELECT, GROUP BY, HAVING, and ORDER BY clauses for EXPLAIN covering
// index detection.
func groupByExplainCols(table *TableDef, stmt *query.SelectStmt) (map[int]struct{}, bool) {
	if table == nil || stmt == nil || len(stmt.GroupBy) == 0 {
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
	out := make(map[int]struct{}, len(stmt.GroupBy)+len(stmt.Columns))
	walkExpr := func(e query.Expression, allowAlias bool) bool {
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
			if allowAlias {
				if _, isAlias := aliases[strings.ToLower(name)]; isAlias {
					return
				}
			}
			ok = false
		})
		return ok
	}
	for _, col := range stmt.Columns {
		actual := col
		if ae, ok := actual.(*query.AliasExpr); ok {
			actual = ae.Expr
		}
		if _, isStar := actual.(*query.StarExpr); isStar {
			return nil, false
		}
		var wins []*query.WindowExpr
		query.CollectWindowExprs(actual, &wins)
		if len(wins) > 0 {
			return nil, false
		}
		if !walkExpr(actual, false) {
			return nil, false
		}
	}
	for _, gb := range stmt.GroupBy {
		if _, isNum := gb.(*query.NumberLiteral); isNum {
			continue
		}
		if !walkExpr(gb, true) {
			return nil, false
		}
	}
	if !walkExpr(stmt.Having, true) {
		return nil, false
	}
	for _, ob := range stmt.OrderBy {
		if ob != nil && !walkExpr(ob.Expr, true) {
			return nil, false
		}
	}
	return out, true
}

// simpleAggregateExplainCols extracts the column indices of simple
// SUM/AVG/MIN/MAX/COUNT(col) select items when stmt matches
// trySimpleAggregateFastPath's shape.
func simpleAggregateExplainCols(table *TableDef, stmt *query.SelectStmt) (map[int]struct{}, bool) {
	if table == nil || stmt == nil || len(stmt.Columns) == 0 || len(stmt.OrderBy) > 0 || stmt.Limit != nil {
		return nil, false
	}
	cols := make(map[int]struct{}, len(stmt.Columns))
	for _, col := range stmt.Columns {
		actual := col
		if ae, ok := actual.(*query.AliasExpr); ok {
			actual = ae.Expr
		}
		fc, ok := actual.(*query.FunctionCall)
		if !ok || len(fc.Args) != 1 || fc.Filter != nil || fc.Distinct {
			return nil, false
		}
		fn := toUpperFast(fc.Name)
		if fn != "SUM" && fn != "AVG" && fn != "MIN" && fn != "MAX" && fn != "COUNT" {
			return nil, false
		}
		if _, isStar := fc.Args[0].(*query.StarExpr); isStar {
			continue
		}
		id, ok := fc.Args[0].(*query.Identifier)
		if !ok {
			return nil, false
		}
		ci := table.GetColumnIndex(id.Name)
		if ci < 0 {
			return nil, false
		}
		cols[ci] = struct{}{}
	}
	return cols, true
}

// JoinAccess reports the index (or PrimaryKeyAccess) a JOIN reads its
// table's matching rows through, for an ON equality with the left tables;
// "" when the join reads the whole table.
func (c *Catalog) JoinAccess(join *query.JoinClause) string {
	if join.Condition == nil || join.Natural || len(join.Using) > 0 ||
		join.Type == query.TokenRight || join.Type == query.TokenFull || join.Type == query.TokenCross {
		return ""
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	table := c.joinBaseTable(join.Table)
	if table == nil {
		return ""
	}
	alias := join.Table.Name
	if join.Table.Alias != "" {
		alias = join.Table.Alias
	}
	for _, conj := range andConjuncts(join.Condition) {
		col, _, found := joinEquality(conj, alias, table)
		if !found {
			continue
		}
		switch idx := c.indexForColumn(table.Name, col); idx {
		case "":
		case "__PK__":
			return PrimaryKeyAccess
		default:
			return idx
		}
	}
	return ""
}
