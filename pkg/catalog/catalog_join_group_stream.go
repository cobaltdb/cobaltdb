package catalog

import (
	"fmt"
	"reflect"
	"strings"
	"sync/atomic"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Streaming grouped joins. A grouped join held every joined row (1M
// joined rows: ~800 MB) before grouping them. When the aggregates fold
// into accumulators (streamableAggregates, as for single-table GROUP BY,
// catalog_group_stream.go) and the main table is read in batches
// (joinBatchable), each batch of joined rows the WHERE holds for is folded
// into its groups row by row and dropped: memory follows the groups, each
// keeping its first joined row (non-aggregate items, HAVING, the group
// order) and its accumulators. Rows reach each group in the order of the
// full pass, so results, float sums included, are the same. A first row
// keeps only the joined columns something reads from it
// (joinFirstRowColumns), the others NULL: whole joined rows of two wide
// tables cost ~800 MB for 470K groups.

// joinGroupsPruned counts streamed grouped joins whose first rows kept
// only some columns.
var joinGroupsPruned atomic.Int64

// JoinGroupsPruned returns how many streamed grouped joins kept only the
// columns read of their groups' first rows so far.
func JoinGroupsPruned() int64 { return joinGroupsPruned.Load() }

// joinFirstRowColumns marks the joined columns a group's first row must
// keep: every column whose name the non-aggregate items, HAVING or GROUP
// BY mention (a grouped ORDER BY reads hidden select items) (by name alone, whatever the qualifier, so extra
// columns may be kept but none is missed; joined lookups match names
// case-insensitively). nil keeps every column: a star, NATURAL or USING
// joins (coalesced columns), an item without an expression, or a name that
// is neither a joined column nor a select alias.
func joinFirstRowColumns(stmt *query.SelectStmt, selectCols []selectColInfo, specs []groupBySpec, allColumns []ColumnDef) []bool {
	if selectHasStar(stmt) {
		return nil
	}
	for _, j := range stmt.Joins {
		if j.Natural || len(j.Using) > 0 {
			return nil
		}
	}
	byName := make(map[string][]int, len(allColumns))
	for i, col := range allColumns {
		n := strings.ToLower(col.Name)
		byName[n] = append(byName[n], i)
	}
	aliases := make(map[string]bool)
	for _, col := range stmt.Columns {
		if ae, ok := col.(*query.AliasExpr); ok {
			aliases[strings.ToLower(ae.Alias)] = true
		}
	}
	keep := make([]bool, len(allColumns))
	all := false
	mark := func(name string) {
		n := strings.ToLower(name)
		idxs, ok := byName[n]
		if !ok {
			if dot := strings.LastIndexByte(n, '.'); dot >= 0 {
				idxs, ok = byName[n[dot+1:]]
			}
		}
		if !ok && !aliases[n] {
			all = true
		}
		for _, i := range idxs {
			keep[i] = true
		}
	}
	visit := func(e query.Expression) {
		if e != nil {
			visitColumnNames(reflect.ValueOf(e), 0, mark)
		}
	}
	for i, ci := range selectCols {
		if ci.isAggregate {
			continue
		}
		if idxs, ok := byName[strings.ToLower(ci.name)]; ok {
			for _, j := range idxs {
				keep[j] = true
			}
		}
		expr := selectItemExpr(stmt, ci, i)
		if expr == nil && ci.sourceExpr == nil {
			return nil
		}
		visit(expr)
		visit(ci.sourceExpr)
	}
	visit(stmt.Having)
	for _, spec := range specs {
		if spec.index >= 0 && spec.index < len(keep) {
			keep[spec.index] = true
		}
		visit(spec.expr)
	}
	for _, gb := range stmt.GroupBy {
		visit(gb)
	}
	if all {
		return nil
	}
	return keep
}

// joinGroupStreamable reports whether a grouped join may stream.
func (c *Catalog) joinGroupStreamable(stmt *query.SelectStmt, selectCols []selectColInfo) bool {
	if groupStreamOff.Load() || !c.joinBatchable(stmt) {
		return false
	}
	cols, _, ok := withEmbeddedAggregates(stmt, selectCols)
	return ok && streamableAggregates(cols, false) && !c.distinctApproxSums(cols, nil)
}

// joinGroups is a streamed grouped join's groups: the main table's and
// the joined row's columns, the GROUP BY specs, the folder (nil without
// joined rows) and the groups held, with their order of first appearance
// (nil once groups went to runs, folder.spilled).
type joinGroups struct {
	mainCols, allColumns []ColumnDef
	specs                []groupBySpec
	g                    *groupFolder
	order                []string
	states               map[string]*groupState
}

// streamJoinGroups reads the joined rows a batch at a time and accumulates
// their groups. Past groupSpillBytes the groups held go to a run, as on
// the single-table path, when every aggregate merges exactly
// (newGroupSpillFor; SUM/AVG of a joined integer or exact DECIMAL column).
func (c *Catalog) streamJoinGroups(stmt *query.SelectStmt, pushed joinFilters, args []interface{}, selectCols []selectColInfo, chain joinChainFunc) (*joinGroups, error) {
	jg := &joinGroups{states: make(map[string]*groupState)}
	var err error
	jg.mainCols, err = c.eachJoinedBatch(stmt, pushed, args, chain, func(b joinedBatch) error {
		g := jg.g
		if g == nil {
			allColumns := b.cols
			jg.allColumns = allColumns
			// ORDER BY of a case-insensitive group column sorts folded
			// (see executeSelectWithJoinAndGroupBy).
			c.markGroupOrderByFolds(stmt, selectCols, allColumns)
			main := b.main
			if main > len(allColumns) {
				main = len(allColumns)
			}
			jg.specs = c.joinGroupBySpecs(stmt, allColumns[:main], allColumns)
			keep := joinFirstRowColumns(stmt, selectCols, jg.specs, allColumns)
			if keep != nil {
				joinGroupsPruned.Add(1)
			}
			folderCols, embedded, _ := withEmbeddedAggregates(stmt, selectCols)
			argCols := make([]int, len(folderCols))
			for i, ci := range folderCols {
				argCols[i] = -1
				if ci.isAggregate {
					argCols[i] = resolveJoinAggregateColumn(ci, allColumns)
				}
			}
			g = newGroupFolder(c, folderCols, allColumns, keep, func(i int, ci selectColInfo, row []interface{}) (interface{}, bool, error) {
				var evalErr error
				v, ok := c.collectAggregateInput(ci, row, allColumns, args, func() (interface{}, bool) {
					// Hidden COUNT(*) may retain a StarExpr argument.
					if ci.aggregateCol == "*" && (ci.aggregateType == "COUNT" || ci.aggregateExpr == nil) {
						return int64(1), true
					} else if ci.aggregateExpr != nil {
						v, err := evaluateExpression(c, row, allColumns, ci.aggregateExpr, args)
						if err != nil {
							evalErr = fmt.Errorf("failed to evaluate %s argument: %w", ci.aggregateType, err)
						}
						return v, err == nil
					}
					if idx := argCols[i]; idx >= 0 && idx < len(row) {
						return row[idx], true
					}
					return nil, false
				})
				return v, ok, evalErr
			})
			g.embedded = embedded
			g.spill = c.newGroupSpillFor(folderCols, func(name string) bool {
				// The column a joined aggregate reads (resolveJoinAggregateColumn).
				for i, ci := range folderCols {
					if ci.isAggregate && ci.aggregateCol == name && argCols[i] >= 0 {
						return exactSumColumnDef(allColumns[argCols[i]])
					}
				}
				return false
			})
			jg.g = g
		}
		for _, row := range b.rows {
			key := c.joinGroupKey(row, jg.specs, jg.allColumns, args)
			st := jg.states[key]
			if st == nil {
				st = g.newState(row, key)
				jg.states[key] = st
				if !g.spilled() {
					jg.order = append(jg.order, key)
				}
			}
			if err := g.feed(st, row); err != nil {
				return err
			}
		}
		if s := g.spill; s != nil && !s.off {
			if limit := groupSpillBytes.Load(); limit > 0 && g.bytes >= limit {
				written, err := g.spillGroups(jg.states)
				if err != nil {
					return err
				}
				if written {
					jg.states = make(map[string]*groupState)
					jg.order = nil
					g.bytes = 0
				}
			}
		}
		return nil
	})
	if g := jg.g; g != nil && !g.spilled() {
		g.spill.close()
		g.spill = nil
	}
	if err != nil {
		if jg.g != nil {
			jg.g.spill.close()
		}
		return nil, err
	}
	return jg, nil
}

// streamedJoinGroupResult is executeSelectWithJoinAndGroupBy for a grouped
// join whose groups stream (joinGroupStreamable): the groups' result rows
// in their order (first appearance, or by key for sort-based aggregates,
// sortedJoinGroupOrder), the empty-input row, HAVING. Groups that went to
// runs are merged (mergeSpilledGroups) and, with ORDER BY ... LIMIT and no
// windows over the groups, only the rows the page can hold are kept.
func (c *Catalog) streamedJoinGroupResult(stmt *query.SelectStmt, pushed joinFilters, args []interface{}, selectCols []selectColInfo, returnColumns []string, chain joinChainFunc, emit RowSink) ([]string, [][]interface{}, error) {
	jg, err := c.streamJoinGroups(stmt, pushed, args, selectCols, chain)
	if err != nil {
		return nil, nil, err
	}
	g := jg.g
	aggIdx := aggregateIndexes(selectCols)
	star := selectHasStar(stmt)
	rowOf := func(st *groupState) ([]interface{}, bool, error) {
		first := g.firstRow(st)
		row, err := c.joinGroupStateRow(g, st, first, aggIdx, stmt, selectCols, star, jg.allColumns, args)
		if err != nil || row == nil || stmt.Having == nil {
			return row, err == nil, err
		}
		matched, err := evaluateHaving(c, row, selectCols, jg.allColumns, first, stmt.Having, args)
		return row, matched && err == nil, err
	}
	byKey := len(stmt.OrderBy) == 0 && !stmt.Rollup && sortBasedAggregates(stmt)
	// A bound sink takes the rows as they are made (emitGroupRows' way),
	// unless spilled groups go in the order of key values an expression
	// gives (its error puts them in first-appearance order, known only
	// once every group is placed).
	var em *groupRowEmitter
	if emit != nil && !(g != nil && g.spilled() && byKey && !specsAreColumns(jg.specs)) {
		em = &groupRowEmitter{sink: emit, cols: returnColumns}
	}
	if g != nil && g.spilled() {
		var top *groupRowOrder
		topN := 0
		if !hasGroupWindows(selectCols) {
			top, topN = c.groupTopN(stmt, selectCols, jg.allColumns, nil, args)
		}
		rows, err := c.mergeSpilledGroups(g, jg.states, stmt, len(selectCols), jg.allColumns, args, jg.specs, byKey, top, topN, rowOf, em)
		if err == nil && em != nil {
			err = em.flush()
		}
		return returnColumns, rows, err
	}
	order := jg.order
	if g != nil && len(order) > 1 && byKey {
		order = c.sortedJoinGroupOrder(jg.allColumns, stmt, args, jg.specs, firstRowGroups(g, jg.states, order), order)
	}
	var resultRows [][]interface{}
	if em == nil {
		resultRows = make([][]interface{}, 0, len(order))
	}
	for _, key := range order {
		st := jg.states[key]
		delete(jg.states, key)
		row, keep, err := rowOf(st)
		if err != nil {
			return nil, nil, err
		}
		switch {
		case !keep:
		case em != nil:
			if err := em.add(row); err != nil {
				return nil, nil, err
			}
		default:
			resultRows = append(resultRows, row)
		}
	}
	if len(order) == 0 && len(stmt.GroupBy) == 0 {
		rows, err := c.joinEmptyAggregateRows(stmt, selectCols, jg.allColumns, args)
		if err == nil && len(rows) > 0 && stmt.Having != nil {
			var matched bool
			matched, err = evaluateHaving(c, rows[0], selectCols, jg.allColumns, make([]interface{}, len(jg.allColumns)), stmt.Having, args)
			if !matched {
				rows = nil
			}
		}
		if err != nil || em == nil {
			return returnColumns, rows, err
		}
		resultRows = rows
	}
	if em == nil {
		return returnColumns, resultRows, nil
	}
	for _, row := range resultRows {
		if err := em.add(row); err != nil {
			return nil, nil, err
		}
	}
	return returnColumns, nil, em.flush()
}

// specsAreColumns reports whether every GROUP BY item is a column of the
// joined row (whose key values cannot fail).
func specsAreColumns(specs []groupBySpec) bool {
	for _, s := range specs {
		if s.index < 0 {
			return false
		}
	}
	return true
}

// hasGroupWindows reports window functions over the groups, which read
// every group before ORDER BY and LIMIT.
func hasGroupWindows(selectCols []selectColInfo) bool {
	for _, ci := range selectCols {
		if ci.isWindow || len(ci.embeddedWindows) > 0 {
			return true
		}
	}
	return false
}

// joinEmptyAggregateRows is the result of an aggregating join without
// GROUP BY over no rows, before HAVING: one row (aggregates over nothing,
// constants evaluated on an all-NULL row), or none when the select list
// has no aggregate.
func (c *Catalog) joinEmptyAggregateRows(stmt *query.SelectStmt, selectCols []selectColInfo, allColumns []ColumnDef, args []interface{}) ([][]interface{}, error) {
	emptyRow, hasAggregate := emptyJoinAggregateRow(selectCols)
	for i, ci := range selectCols {
		if ci.hasEmbeddedAgg {
			val, err := c.evaluateExprWithGroupAggregatesJoin(ci.originalExpr, nil, allColumns, args)
			if err != nil {
				return nil, err
			}
			emptyRow[i] = val
			hasAggregate = true
		}
	}
	if !hasAggregate {
		return nil, nil
	}
	fillEmptyAggregateConstants(c, stmt, selectCols, emptyRow, allColumns, args)
	return [][]interface{}{emptyRow}, nil
}

// joinGroupStateRow is a streamed group's result row
// (computeJoinGroupAggregates over its state and first row).
func (c *Catalog) joinGroupStateRow(g *groupFolder, st *groupState, first []interface{}, aggIdx []int, stmt *query.SelectStmt, selectCols []selectColInfo, star bool, allColumns []ColumnDef, args []interface{}) ([]interface{}, error) {
	firstRows := [][]interface{}{first}
	row := make([]interface{}, len(selectCols))
	for i, ci := range selectCols {
		if ci.isAggregate {
			row[i] = st.aggregateResult(aggIdx[i], ci)
			continue
		}
		if ci.hasEmbeddedAgg {
			v, err := c.embeddedAggregateValue(g, st, i, ci, first, allColumns, args)
			if err != nil {
				return nil, err
			}
			row[i] = v
			continue
		}
		v, err := c.joinGroupItem(stmt, ci, i, star, allColumns, firstRows, args)
		if err != nil {
			return nil, err
		}
		row[i] = v
	}
	return row, nil
}

// selectHasStar reports whether the select list has a bare star.
func selectHasStar(stmt *query.SelectStmt) bool {
	for _, col := range stmt.Columns {
		if _, ok := col.(*query.StarExpr); ok {
			return true
		}
	}
	return false
}
