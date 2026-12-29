package catalog

import (
	"fmt"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// MySQL sorts a window's rows with filesort, by its PARTITION BY and then
// its ORDER BY keys, which leaves tied rows as filesort's sort leaves
// them (std::sort: unstable past 16 rows), not in their input order:
// ROW_NUMBER() OVER (ORDER BY g) numbers the rows of one g as SELECT ...
// ORDER BY g lists them. windowFilesortOrder gives that order for a
// single-table statement MySQL reads by a table scan (mysqlFilesortPlan's
// conditions, keyed by the window's keys): the rows' indexes, read in
// order (nil: as given), as the window's sort leaves them; nil when the
// plan cannot tell. Each partition's own stable sort then keeps it.
func (c *Catalog) windowFilesortOrder(we *query.WindowExpr, rows, fullRows [][]interface{}, selectCols []selectColInfo, table *TableDef, stmt *query.SelectStmt, args []interface{}, order []int) []int {
	if filesortTiesOff || table == nil || stmt == nil || stmt.From == nil || len(stmt.Joins) > 0 ||
		len(stmt.GroupBy) > 0 || stmt.Having != nil || (table.Partition != nil && (table.Type == "foreign" || stmt.Where != nil)) ||
		(c.enableRLS && c.rlsManager != nil) || !updateSetSequential() || len(rows) < 2 {
		return nil
	}
	for _, ci := range selectCols {
		if ci.isAggregate {
			return nil
		}
	}
	for _, kind := range windowOrderJSONKinds(we, selectCols, table) {
		if kind != 0 {
			return nil
		}
	}
	keys := make([]query.Expression, 0, len(we.PartitionBy)+len(we.OrderBy))
	keys = append(keys, we.PartitionBy...)
	for _, ob := range we.OrderBy {
		keys = append(keys, ob.Expr)
	}
	keyCols := make([]*ColumnDef, len(keys))
	for i, k := range keys {
		switch x := k.(type) {
		case *query.Identifier:
			if j := table.GetColumnIndex(x.Name); j >= 0 {
				keyCols[i] = &table.Columns[j]
			}
		case *query.QualifiedIdentifier:
			if j := table.GetColumnIndex(x.Column); j >= 0 {
				keyCols[i] = &table.Columns[j]
			}
		default:
			keyCols[i] = expressionSortColumn(k, table)
		}
	}
	plan, _ := c.filesortTablePlan(table, stmt, keyCols)
	if plan == nil || plan.inputCols != nil || plan.keyInput {
		return nil
	}
	plan.maxRows = -1
	if int64(len(rows))*int64(8+32*len(selectCols)) > filesortSortBufferBytes {
		return nil
	}
	folds := append(append([]foldKind(nil), padFolds(c.windowExprsFold(we.PartitionBy, selectCols, table), len(we.PartitionBy))...),
		padFolds(c.windowOrderFolds(we, selectCols, table), len(we.OrderBy))...)
	input := order
	if input == nil {
		input = make([]int, len(rows))
		for i := range input {
			input[i] = i
		}
	}
	vals := make([][]interface{}, len(input))
	for n, i := range input {
		var fRow []interface{}
		if i < len(fullRows) {
			fRow = fullRows[i]
		}
		v := make([]interface{}, len(keys))
		for k, e := range keys {
			v[k] = foldAt(folds, k, c.evalWindowExprOnRow(e, rows[i], selectCols, table, args, fRow))
		}
		vals[n] = v
	}
	np := len(we.PartitionBy)
	less := func(a, b int) bool {
		for k := range keys {
			va, vb := vals[a][k], vals[b][k]
			desc, nullsFirst := false, true
			if k >= np {
				ob := we.OrderBy[k-np]
				desc, nullsFirst = ob.Desc, !ob.Desc
				if ob.NullsSpecified {
					nullsFirst = ob.NullsFirst
				}
			}
			if va == nil || vb == nil {
				if va == nil && vb == nil {
					continue
				}
				if va == nil {
					return nullsFirst
				}
				return !nullsFirst
			}
			cmp := compareValues(va, vb)
			if cmp == 0 {
				continue
			}
			if desc {
				return cmp > 0
			}
			return cmp < 0
		}
		return false
	}
	idx, ok := plan.order(len(input), less)
	if !ok || len(idx) != len(input) {
		return nil
	}
	out := make([]int, len(idx))
	for n, j := range idx {
		out[n] = input[j]
	}
	return out
}

// padFolds is folds as n kinds (folds may be nil: none fold).
func padFolds(folds []foldKind, n int) []foldKind {
	if len(folds) == n {
		return folds
	}
	return make([]foldKind, n)
}

// sameWindowOrdering reports windows a and b sorting rows alike, as
// MySQL's Window::equal_sort compares them: their PARTITION BY keys
// (ascending) followed by their ORDER BY keys, the same expressions in
// the same directions (PARTITION BY g ORDER BY x sorts as ORDER BY g, x).
// A window without keys sorts nothing and matches none.
func sameWindowOrdering(a, b *query.WindowExpr) bool {
	if a == nil || b == nil {
		return false
	}
	ka, kb := windowSortKeys(a), windowSortKeys(b)
	if len(ka) == 0 || len(ka) != len(kb) {
		return false
	}
	for i := range ka {
		if ka[i] != kb[i] {
			return false
		}
	}
	return true
}

// windowSortKeys is a window's sort keys as texts, direction marked.
func windowSortKeys(we *query.WindowExpr) []string {
	keys := make([]string, 0, len(we.PartitionBy)+len(we.OrderBy))
	for _, e := range we.PartitionBy {
		keys = append(keys, exprToSQL(e))
	}
	for _, ob := range we.OrderBy {
		k := exprToSQL(ob.Expr)
		if ob.Desc {
			k += " DESC"
		}
		if ob.NullsSpecified {
			k += fmt.Sprintf(" NULLS %v", ob.NullsFirst)
		}
		keys = append(keys, k)
	}
	return keys
}

// windowEvalOrder is the order MySQL evaluates a statement's window
// columns in (Window::reorder_and_eliminate_sorts): scanning the windows
// in select order, a later window sorting like the current one is swapped
// next to it and becomes the current one, so windows sorting alike are
// evaluated one after the other (the later ones without a sort), and the
// rows come out in the last evaluated window's order. reordered reports a
// sequence other than select order.
func windowEvalOrder(selectCols []selectColInfo) (cols []int, reordered bool) {
	for i, ci := range selectCols {
		if ci.isWindow && ci.windowExpr != nil {
			cols = append(cols, i)
		}
	}
	for i := 0; i < len(cols)-1; i++ {
		for j := i + 1; j < len(cols); j++ {
			if sameWindowOrdering(selectCols[cols[i]].windowExpr, selectCols[cols[j]].windowExpr) {
				if j != i+1 {
					cols[i+1], cols[j] = cols[j], cols[i+1]
					reordered = true
				}
				i++
			}
		}
	}
	return cols, reordered
}

// windowsLeaveOrderBySort reports a statement whose ORDER BY MySQL sorts
// with filesort after its windows, over the rows in the last window's
// order (even when that window's keys are the ORDER BY's): not when
// windows sit inside expressions or the rows are sorted before empty
// windows (emptyWindowsPreSort).
func windowsLeaveOrderBySort(stmt *query.SelectStmt, selectCols []selectColInfo) bool {
	if _, ok := emptyWindowsSortFirst(stmt, selectCols); ok {
		return false
	}
	for _, ci := range selectCols {
		if len(ci.embeddedWindows) > 0 {
			return false
		}
	}
	return true
}

// integerKeyExpr reports a sort key that is integer arithmetic (+ - * %
// DIV, unary minus) of integer columns and integer literals: a fixed-
// length BIGINT sort key.
func integerKeyExpr(e query.Expression, table *TableDef) bool {
	switch x := e.(type) {
	case *query.NumberLiteral:
		return !strings.ContainsAny(x.Raw, ".eE")
	case *query.Identifier, *query.QualifiedIdentifier:
		name := derivedSourceName(x)
		j := table.GetColumnIndex(name)
		if j < 0 {
			return false
		}
		d, ok := mysqlDeclaredColumnType(table.Columns[j].SQLType)
		if !ok {
			return false
		}
		switch d.dataType {
		case "tinyint", "smallint", "mediumint", "int", "integer", "bigint":
			return true
		}
		return false
	case *query.UnaryExpr:
		return x.Operator == query.TokenMinus && integerKeyExpr(x.Expr, table)
	case *query.BinaryExpr:
		switch x.Operator {
		case query.TokenPlus, query.TokenMinus, query.TokenStar, query.TokenPercent:
			return integerKeyExpr(x.Left, table) && integerKeyExpr(x.Right, table)
		}
	case *query.FunctionCall:
		if strings.EqualFold(x.Name, "INTDIV") || strings.EqualFold(x.Name, "MOD") {
			return len(x.Args) == 2 && integerKeyExpr(x.Args[0], table) && integerKeyExpr(x.Args[1], table)
		}
	}
	return false
}

// expressionSortColumn stands for an expression sort key whose kind is
// known in a filesort plan, or is nil: integer arithmetic is a fixed-
// length BIGINT key, a string function of character columns under a 0900
// collation a variable-length one (its result keeps their collation).
func expressionSortColumn(e query.Expression, table *TableDef) *ColumnDef {
	if integerKeyExpr(e, table) {
		return &ColumnDef{Type: "INTEGER", SQLType: "bigint"}
	}
	fc, ok := e.(*query.FunctionCall)
	if !ok {
		return nil
	}
	switch strings.ToUpper(fc.Name) {
	case "CONCAT", "CONCAT_WS", "LOWER", "UPPER", "LCASE", "UCASE", "LEFT", "RIGHT", "SUBSTRING", "SUBSTR",
		"TRIM", "LTRIM", "RTRIM", "REPLACE", "REVERSE", "LPAD", "RPAD":
	default:
		return nil
	}
	coll := ""
	length := int64(0)
	sums := strings.EqualFold(fc.Name, "CONCAT") || strings.EqualFold(fc.Name, "CONCAT_WS")
	for ai, a := range fc.Args {
		n := int64(0)
		switch x := a.(type) {
		case *query.StringLiteral:
			if x.Hex || x.Introducer != "" {
				return nil
			}
			n = int64(len([]rune(x.Value)))
		case *query.NumberLiteral:
			n = int64(len(x.Raw))
		case *query.Identifier, *query.QualifiedIdentifier:
			j := table.GetColumnIndex(derivedSourceName(a))
			if j < 0 {
				return nil
			}
			col := &table.Columns[j]
			d, ok := mysqlDeclaredColumnType(col.SQLType)
			if !ok {
				return nil
			}
			switch d.dataType {
			case "char", "varchar":
				if filesortVarlen(col) != 1 {
					return nil
				}
				n, _ = d.charLen.(int64)
				coll = col.Collation
			case "tinyint", "smallint", "mediumint", "int", "integer", "bigint":
				// A number argument converts to text in the
				// character argument's collation, its display width
				// long.
				n = 11
				if d.dataType == "bigint" {
					n = 20
				}
			default:
				return nil
			}
		default:
			return nil
		}
		if sums || ai == 0 {
			length += n // CONCAT sums its arguments' lengths
		}
	}
	if coll == "" || length <= 0 {
		return nil
	}
	return &ColumnDef{Type: "TEXT", SQLType: fmt.Sprintf("varchar(%d)", length), Collation: coll}
}
