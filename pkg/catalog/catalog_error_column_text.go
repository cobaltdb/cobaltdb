package catalog

import (
	"strings"
	"sync"
)

// ErrorColumnText names a column of the evaluated row in an error
// message's expression as MySQL does: `db`.`t`.`a`, t being the
// reference's qualifier or else the table the column comes from (a
// joined row's source table, or the scanned table). A name that is no
// column of the row (a routine variable, an outer reference) keeps its
// bare quoted form.
func (ctx *EvalContext) ErrorColumnText(table, column string) (string, bool) {
	if ctx == nil || ctx.Catalog == nil {
		return "", false
	}
	found := false
	for i := range ctx.Columns {
		col := &ctx.Columns[i]
		if !strings.EqualFold(col.Name, column) {
			continue
		}
		if table != "" && col.sourceTbl != "" && !strings.EqualFold(col.sourceTbl, table) {
			continue
		}
		found = true
		if table == "" {
			table = col.sourceTbl
		}
		break
	}
	if !found {
		return "", false
	}
	if table == "" {
		table = ctx.TableName
	}
	if table == "" {
		table = ctx.Catalog.tableOwningColumns(ctx.Columns)
	}
	if table == "" || strings.HasPrefix(table, "__") {
		return "", false // a temporary or derived table's internal name
	}
	return "`" + ctx.Catalog.currentSchemaName() + "`.`" + table + "`.`" + column + "`", true
}

// errorTables holds, per goroutine, the table a single-table UPDATE or
// DELETE runs on (bindErrorTable), which names the columns of its rows in
// error messages: its rows carry no table name.
var errorTables sync.Map // goroutine ID -> *TableDef

// bindErrorTable binds table for the goroutine's statement; the returned
// function puts the previous binding back (a trigger body's statement
// nests inside its table's).
func bindErrorTable(table *TableDef) func() {
	id := goroutineID()
	prev, had := errorTables.Load(id)
	errorTables.Store(id, table)
	return func() {
		if had {
			errorTables.Store(id, prev)
		} else {
			errorTables.Delete(id)
		}
	}
}

// tableOwningColumns names the bound statement table when columns is its
// definition's column slice (a subquery's rows over another table are
// not), or "".
func (c *Catalog) tableOwningColumns(columns []ColumnDef) string {
	v, ok := errorTables.Load(goroutineID())
	if !ok || len(columns) == 0 {
		return ""
	}
	t := v.(*TableDef)
	if len(t.Columns) != len(columns) || &t.Columns[0] != &columns[0] {
		return ""
	}
	return t.Name
}
