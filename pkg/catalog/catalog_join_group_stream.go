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
	return ok && streamableAggregates(cols)
}

// streamJoinGroups reads the joined rows a batch at a time and accumulates
// their groups. It returns the main table's and the joined row's columns,
// the GROUP BY specs, the groups' first rows (as one-row groups), their
// order of first appearance and their states.
func (c *Catalog) streamJoinGroups(stmt *query.SelectStmt, pushed joinFilters, args []interface{}, selectCols []selectColInfo, chain joinChainFunc) (mainCols, allColumns []ColumnDef, specs []groupBySpec, firstRows map[string][][]interface{}, order []string, states map[string]*groupState, err error) {
	firstRows = make(map[string][][]interface{})
	states = make(map[string]*groupState)
	var g *groupFolder
	var keep []bool
	var masked []interface{} // a new group's row, the columns not kept NULL
	mainCols, err = c.eachJoinedBatch(stmt, pushed, args, chain, func(b joinedBatch) error {
		if g == nil {
			allColumns = b.cols
			// ORDER BY of a case-insensitive group column sorts folded
			// (see executeSelectWithJoinAndGroupBy).
			c.markGroupOrderByFolds(stmt, selectCols, allColumns)
			main := b.main
			if main > len(allColumns) {
				main = len(allColumns)
			}
			specs = c.joinGroupBySpecs(stmt, allColumns[:main], allColumns)
			keep = joinFirstRowColumns(stmt, selectCols, specs, allColumns)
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
			cols := allColumns
			g = newGroupFolder(c, folderCols, cols, nil, func(i int, ci selectColInfo, row []interface{}) (interface{}, bool, error) {
				var evalErr error
				v, ok := c.collectAggregateInput(ci, row, cols, args, func() (interface{}, bool) {
					// Hidden COUNT(*) may retain a StarExpr argument.
					if ci.aggregateCol == "*" && (ci.aggregateType == "COUNT" || ci.aggregateExpr == nil) {
						return int64(1), true
					} else if ci.aggregateExpr != nil {
						v, err := evaluateExpression(c, row, cols, ci.aggregateExpr, args)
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
		}
		for _, row := range b.rows {
			key := c.joinGroupKey(row, specs, allColumns, args)
			st := states[key]
			if st == nil {
				first := row
				if keep != nil {
					masked = append(masked[:0], row...)
					for i := range masked {
						if i >= len(keep) || !keep[i] {
							masked[i] = nil
						}
					}
					first = masked
				}
				st = g.newState(first, key)
				states[key] = st
				firstRows[key] = [][]interface{}{st.first}
				order = append(order, key)
			}
			if err := g.feed(st, row); err != nil {
				return err
			}
		}
		return nil
	})
	return mainCols, allColumns, specs, firstRows, order, states, err
}

// joinGroupStateRows is computeJoinGroupAggregates over accumulated groups.
func (c *Catalog) joinGroupStateRows(stmt *query.SelectStmt, selectCols []selectColInfo, allColumns []ColumnDef, order []string, states map[string]*groupState, args []interface{}) ([][]interface{}, error) {
	star := selectHasStar(stmt)
	aggIdx := aggregateIndexes(selectCols)
	// The folder's columns and items' calls, as streamJoinGroups made them.
	cols, embedded, _ := withEmbeddedAggregates(stmt, selectCols)
	g := &groupFolder{selectCols: cols, aggIdx: aggregateIndexes(cols), embedded: embedded}
	resultRows := make([][]interface{}, 0, len(order))
	for _, gk := range order {
		st := states[gk]
		first := [][]interface{}{st.first}
		row := make([]interface{}, len(selectCols))
		for i, ci := range selectCols {
			if ci.isAggregate {
				row[i] = st.aggregateResult(aggIdx[i], ci)
				continue
			}
			if ci.hasEmbeddedAgg {
				v, err := c.embeddedAggregateValue(g, st, i, ci, st.first, allColumns, args)
				if err != nil {
					return nil, err
				}
				row[i] = v
				continue
			}
			v, err := c.joinGroupItem(stmt, ci, i, star, allColumns, first, args)
			if err != nil {
				return nil, err
			}
			row[i] = v
		}
		resultRows = append(resultRows, row)
	}
	return resultRows, nil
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
