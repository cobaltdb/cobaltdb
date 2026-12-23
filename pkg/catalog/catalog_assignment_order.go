package catalog

import (
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// firstAssignmentError is the error a strict write of row fails with
// once enforceColumnTypes refused one of its values (typeErr). MySQL
// stores a row field by field in the order the statement assigns them
// (fill_record over the INSERT's column list, else the table's columns),
// so the first value that fails names the error, a value an ENUM or
// UNSIGNED column refuses (1265/1264, the check its type implies, which
// this engine evaluates after the conversions) included: INSERT INTO t
// VALUES ('bad enum member', 'abc') is 1265 for the ENUM column, and
// INSERT INTO t (i, e) VALUES ('abc', 'bad') 1366 for the integer.
// Columns the statement does not name come last.
//
// With oldRow (an UPDATE), cols are its SET columns and only they are
// looked at; one left unchanged skips the check its type implies, as in
// checkRowConstraintsFrom.
func (c *Catalog) firstAssignmentError(table *TableDef, cols []string, row, oldRow []interface{}, args []interface{}, typeErr error) error {
	if lenient, _ := lenientWrite(); lenient {
		return typeErr
	}
	probe := append([]interface{}(nil), row...)
	order := assignmentOrder(table, cols)
	if oldRow != nil {
		order = order[:assignedCount(table, cols)]
	}
	for _, k := range order {
		if k >= len(probe) || probe[k] == nil {
			continue
		}
		col := table.Columns[k]
		one := []interface{}{probe[k]}
		if err := enforceColumnTypes(&TableDef{Name: table.Name, Columns: []ColumnDef{col}}, one); err != nil {
			return err // this column's own conversion fails first
		}
		probe[k] = one[0]
		if col.Check == nil || unchangedColumnValue(oldRow, probe, k) {
			continue
		}
		implied := implicitTypeCheck(col)
		if implied == "" {
			continue
		}
		expr, err := parseStoredExpression(implied, table.Columns)
		if err != nil {
			continue
		}
		if result, err := evaluateExpression(c, probe, table.Columns, expr, args); err == nil && result != nil && !toBool(result) {
			return columnCheckError(col, true)
		}
	}
	return typeErr
}

// assignedCount is how many of the table's columns cols names.
func assignedCount(table *TableDef, cols []string) int {
	n := 0
	for i := range table.Columns {
		for _, name := range cols {
			if strings.EqualFold(table.Columns[i].Name, name) {
				n++
				break
			}
		}
	}
	return n
}

// updateSetColumns names the columns an UPDATE's SET assigns, in order.
func updateSetColumns(stmt *query.UpdateStmt) []string {
	if stmt == nil {
		return nil
	}
	cols := make([]string, len(stmt.Set))
	for i, sc := range stmt.Set {
		cols[i] = sc.Column
	}
	return cols
}

// assignmentOrder lists the table's column positions in the order a
// statement naming cols assigns them: cols first, then the others.
func assignmentOrder(table *TableDef, cols []string) []int {
	order := make([]int, 0, len(table.Columns))
	seen := make([]bool, len(table.Columns))
	for _, name := range cols {
		for i := range table.Columns {
			if !seen[i] && strings.EqualFold(table.Columns[i].Name, name) {
				seen[i] = true
				order = append(order, i)
				break
			}
		}
	}
	for i := range table.Columns {
		if !seen[i] {
			order = append(order, i)
		}
	}
	return order
}

// insertColumnList is an INSERT's column list (none for a nil statement).
func insertColumnList(stmt *query.InsertStmt) []string {
	if stmt == nil {
		return nil
	}
	return stmt.Columns
}
