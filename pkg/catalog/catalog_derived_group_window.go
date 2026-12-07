package catalog

import (
	"fmt"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Window functions of a grouped or aggregating outer query over one
// derived result: a derived table, a view evaluated as one or a
// materialized CTE (#67). MySQL evaluates windows over the groups that
// survive HAVING, before ORDER BY, DISTINCT and LIMIT
// (https://dev.mysql.com/doc/refman/8.4/en/window-functions-usage.html),
// and an aggregate a window reads is the group's value (SUM(SUM(v)) OVER
// ()). applyOuterQueryAggregates computed the groups' aggregates and
// first-row values but no window item, so every window came back NULL.
// The groups' rows are handed to the shared grouped-window evaluation
// (evaluateWindowFunctions over group rows, as the table and join paths
// do) with the same hidden columns: aggregates only windows read
// (addHiddenOrderByAggregates over windowAggregateRefs) and group values
// the select list leaves out or aliases (addHiddenWindowGroupColumns).

// derivedGroupWindows fills the window items of the group rows of stmt
// (one row per group, its stmt.Columns values; groups holds each group's
// source rows over columns) and returns the rows and groups in the order
// the windows leave them (the last sorted window's, as MySQL returns rows
// without ORDER BY). Statements without window items, and select lists
// the select column analysis does not take item for item, are returned
// unchanged (stars are expanded first, groupedResultStars).
func (cat *Catalog) derivedGroupWindows(stmt *query.SelectStmt, rows [][]interface{}, groups [][][]interface{}, columns []ColumnDef, args []interface{}) ([][]interface{}, [][][]interface{}, error) {
	hasWindow := false
	for _, col := range stmt.Columns {
		if query.ExprContainsWindow(col) {
			hasWindow = true
			break
		}
	}
	if !hasWindow || len(rows) == 0 {
		return rows, groups, nil
	}
	ref := ""
	if stmt.From != nil {
		ref = stmt.From.Name
		if stmt.From.Alias != "" {
			ref = stmt.From.Alias
		}
	}
	table := &TableDef{Name: ref, Columns: columns}
	selectCols, _, _, err := cat.buildSelectColumnInfo(stmt, table, ref)
	if err != nil || len(selectCols) != len(stmt.Columns) {
		return rows, groups, nil
	}
	visible := len(selectCols)
	aug, _ := addHiddenOrderByAggregates(windowAggregateRefs(selectCols), selectCols, ref)
	if len(stmt.GroupBy) > 0 {
		names := make(map[string]bool, len(columns))
		for _, c := range columns {
			names[strings.ToLower(c.Name)] = true
		}
		sourceHas := func(name string) bool { return names[strings.ToLower(name)] }
		aug, _ = addHiddenWindowGroupColumns(windowAggregateRefs(aug), aug, sourceHas)
	}

	// The aggregate call each hidden aggregate column computes.
	var calls []*query.FunctionCall
	for _, r := range windowAggregateRefs(aug) {
		collectAggregatesFromExpr(r.Expr, &calls)
	}
	hiddenCall := make(map[int]*query.FunctionCall, len(calls))
	for _, fc := range calls {
		if j := matchAggregateSelectCol(fc, aug); j >= visible {
			if _, ok := hiddenCall[j]; !ok {
				hiddenCall[j] = fc
			}
		}
	}

	// Each group row carries its hidden values and, last, its group's
	// position, so the groups follow the rows the windows reorder.
	pos := len(aug)
	aug = append(aug, selectColInfo{name: "\x00group", index: -1})
	work := make([][]interface{}, len(rows))
	for i, r := range rows {
		row := make([]interface{}, len(aug))
		copy(row, r[:visible])
		first := make([]interface{}, len(columns))
		if len(groups[i]) > 0 {
			first = groups[i][0]
		}
		for j := visible; j < pos; j++ {
			ci := aug[j]
			if fc, ok := hiddenCall[j]; ok {
				v, err := cat.computeViewAggregate(toUpperFast(fc.Name), fc, groups[i], columns, args)
				if err != nil {
					return nil, nil, err
				}
				row[j] = v
			} else if ci.originalExpr != nil {
				if v, err := evaluateExpression(cat, first, columns, ci.originalExpr, args); err == nil {
					row[j] = v
				}
			}
		}
		row[pos] = i
		work[i] = row
	}
	work = cat.evaluateWindowFunctions(work, aug, nil, stmt, args, nil)

	outRows := make([][]interface{}, len(work))
	outGroups := make([][][]interface{}, len(work))
	for k, row := range work {
		outRows[k] = row[:visible:visible]
		if i, ok := row[pos].(int); ok && i < len(groups) {
			outGroups[k] = groups[i]
		}
	}
	return outRows, outGroups, nil
}

// groupedResultStars returns stmt with its `*` and `alias.*` items
// replaced by the derived result's columns, in place (audit #534 of
// #67): the grouped path evaluated a star as one expression, a single
// NULL column, and the group rows and their windows (derivedGroupWindows)
// must see the columns MySQL expands it to. A qualified star naming no
// table of the FROM clause is MySQL's 1051 "Unknown table".
func groupedResultStars(stmt *query.SelectStmt, columns []ColumnDef) (*query.SelectStmt, error) {
	star := false
	for _, col := range stmt.Columns {
		s, ok := col.(*query.StarExpr)
		if !ok {
			continue
		}
		star = true
		if s.Table != "" && stmt.From != nil && !strings.EqualFold(s.Table, stmt.From.Alias) && !strings.EqualFold(s.Table, stmt.From.Name) {
			return nil, fmt.Errorf("Unknown table '%s'", s.Table) //nolint:staticcheck // MySQL's 1051 text
		}
	}
	if !star {
		return stmt, nil
	}
	names := make([]string, len(columns))
	for i, c := range columns {
		names[i] = c.Name
	}
	return expandResultStars(stmt, names), nil
}
