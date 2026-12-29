package catalog

import (
	"sort"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// emptyWindowsPreSort is the row order MySQL feeds windows that all have
// an empty OVER () when the statement has an ORDER BY: it sorts the rows
// by that ORDER BY first, since such windows need no sort of their own,
// so SELECT id, ROW_NUMBER() OVER () FROM t ORDER BY id DESC numbers the
// highest id 1. Not for grouped statements, an ORDER BY reading a window
// result, or a non-deterministic one (MySQL keeps the read order there).
// nil when it does not apply.
func (c *Catalog) emptyWindowsPreSort(rows [][]interface{}, selectCols []selectColInfo, table *TableDef, stmt *query.SelectStmt, args []interface{}, fullRows [][]interface{}) []int {
	if len(rows) < 2 {
		return nil
	}
	cols, ok := emptyWindowsSortFirst(stmt, selectCols)
	if !ok {
		return nil
	}
	keys := make([][]interface{}, len(rows))
	for i, row := range rows {
		var fRow []interface{}
		if i < len(fullRows) {
			fRow = fullRows[i]
		}
		keys[i] = make([]interface{}, len(stmt.OrderBy))
		for k, ob := range stmt.OrderBy {
			if j := cols[k]; j >= 0 && j < len(row) {
				keys[i][k] = row[j]
			} else {
				keys[i][k] = c.evalWindowExprOnRow(ob.Expr, row, selectCols, table, args, fRow)
			}
		}
	}
	order := make([]int, len(rows))
	for i := range order {
		order[i] = i
	}
	sort.SliceStable(order, func(a, b int) bool {
		ka, kb := keys[order[a]], keys[order[b]]
		for k, ob := range stmt.OrderBy {
			x, y := ka[k], kb[k]
			if ob.NullsSpecified && (x == nil) != (y == nil) {
				return (x == nil) == ob.NullsFirst
			}
			cmp := compareValues(x, y)
			if cmp == 0 {
				continue
			}
			if ob.Desc {
				return cmp > 0
			}
			return cmp < 0
		}
		return false
	})
	return order
}

// emptyWindowsSortFirst reports whether emptyWindowsPreSort applies, with
// each ORDER BY item's select column (-1: evaluate the expression).
func emptyWindowsSortFirst(stmt *query.SelectStmt, selectCols []selectColInfo) ([]int, bool) {
	if stmt == nil || len(stmt.OrderBy) == 0 || len(stmt.GroupBy) > 0 {
		return nil, false
	}
	windows := 0
	for _, ci := range selectCols {
		if ci.isAggregate || ci.hasEmbeddedAgg {
			return nil, false
		}
		wes := ci.embeddedWindows
		if ci.isWindow && ci.windowExpr != nil {
			wes = append([]*query.WindowExpr{ci.windowExpr}, wes...)
		}
		for _, we := range wes {
			if ci.orderByKey > 0 || len(we.PartitionBy) > 0 || len(we.OrderBy) > 0 {
				return nil, false
			}
			windows++
		}
	}
	if windows == 0 {
		return nil, false
	}
	// A join is sorted before windowing only when the ORDER BY reads the
	// first table alone (MySQL sorts that table before joining).
	if len(stmt.Joins) > 0 && !orderReadsOnlyFirstTable(stmt, selectCols) {
		return nil, false
	}
	// Each ORDER BY item's value per row: its generated sort key column,
	// a select column by position, or the expression over the row.
	cols := make([]int, len(stmt.OrderBy))
	for k, ob := range stmt.OrderBy {
		if ob == nil || ob.Expr == nil || query.HasNonDeterministicFunction(ob.Expr) || exprHasWindow(ob.Expr) {
			return nil, false
		}
		cols[k] = -1
		for i, ci := range selectCols {
			if ci.orderByKey == k+1 {
				cols[k] = i
			}
		}
		if cols[k] >= 0 {
			continue
		}
		if n, ok := ob.Expr.(*query.NumberLiteral); ok && n.Value == float64(int(n.Value)) && int(n.Value) >= 1 && int(n.Value) <= len(selectCols) {
			cols[k] = int(n.Value) - 1
		}
		if id, ok := ob.Expr.(*query.Identifier); ok && cols[k] < 0 {
			for i, ci := range selectCols {
				if strings.EqualFold(ci.name, id.Name) && !ci.aliasesOther(id.Name) {
					cols[k] = i
					break
				}
			}
		}
		if cols[k] >= 0 {
			if ci := selectCols[cols[k]]; ci.isWindow || len(ci.embeddedWindows) > 0 {
				return nil, false // ORDER BY a window result
			}
		}
	}
	return cols, true
}

// orderReadsOnlyFirstTable reports whether every column the ORDER BY of a
// join reads belongs to its FROM table: qualified by its alias (or name),
// or an unqualified select column of that table.
func orderReadsOnlyFirstTable(stmt *query.SelectStmt, selectCols []selectColInfo) bool {
	if stmt.From == nil || stmt.From.Name == "" {
		return false
	}
	first := stmt.From.Alias
	if first == "" {
		first = stmt.From.Name
	}
	ok := true
	for _, ob := range stmt.OrderBy {
		walkColumnRefs(ob.Expr, func(e query.Expression) {
			switch x := e.(type) {
			case *query.QualifiedIdentifier:
				if !strings.EqualFold(x.Table, first) {
					ok = false
				}
			case *query.Identifier:
				name := x.Name
				if dot := strings.LastIndexByte(name, '.'); dot >= 0 {
					if !strings.EqualFold(name[:dot], first) {
						ok = false
					}
					return
				}
				found := false
				for _, ci := range selectCols {
					if strings.EqualFold(ci.name, name) {
						found = strings.EqualFold(ci.tableName, first) || strings.EqualFold(ci.tableName, stmt.From.Name)
						break
					}
				}
				if !found {
					ok = false
				}
			}
		})
	}
	return ok
}
