package catalog

import (
	"strings"
	"sync"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// MySQL copies a column's value into another column field to field
// (Copy_field) when a statement assigns a plain column reference of the
// same kind: VARCHAR to VARCHAR or VARBINARY to VARBINARY, of one
// character set. A value too long for its target is then cut with
// WARN_DATA_TRUNCATED, which strict mode makes the error 1265 "Data
// truncated for column", where storing any other value is 1406 "Data
// too long" (UPDATE t SET short = long_col, INSERT INTO t (short)
// SELECT long_col FROM s, a multi-table UPDATE's SET a.short = b.long).

// fieldCopies holds, per goroutine, the target columns ("table\x00column",
// lower case) the running statement copies field to field.
var fieldCopies sync.Map

// bindFieldCopies adds the columns of table that the calling goroutine's
// statement copies field to field until the returned function runs.
func bindFieldCopies(table string, cols []string) func() {
	if len(cols) == 0 {
		return func() {}
	}
	gid := goroutineID()
	old, had := fieldCopies.Load(gid)
	m := map[string]bool{}
	if had {
		for k, v := range old.(map[string]bool) {
			m[k] = v
		}
	}
	for _, col := range cols {
		m[strings.ToLower(table)+"\x00"+strings.ToLower(col)] = true
	}
	fieldCopies.Store(gid, m)
	return func() {
		if had {
			fieldCopies.Store(gid, old)
		} else {
			fieldCopies.Delete(gid)
		}
	}
}

// isFieldCopy reports a column the running statement copies field to
// field (bindFieldCopies).
func isFieldCopy(table, col string) bool {
	v, ok := fieldCopies.Load(goroutineID())
	if !ok {
		return false
	}
	return v.(map[string]bool)[strings.ToLower(table)+"\x00"+strings.ToLower(col)]
}

// fieldCopyTypes reports a source column MySQL copies into dst field to
// field: both VARCHAR, or both VARBINARY, of the same character set.
func fieldCopyTypes(src, dst *ColumnDef) bool {
	if src == nil || dst == nil {
		return false
	}
	s, ok := mysqlDeclaredColumnType(src.SQLType)
	if !ok {
		return false
	}
	d, ok := mysqlDeclaredColumnType(dst.SQLType)
	if !ok || s.dataType != d.dataType {
		return false
	}
	switch s.dataType {
	case "varbinary":
		return true
	case "varchar":
		return src.ForeignCharset == dst.ForeignCharset
	}
	return false
}

// columnRefIn returns the column of table that e names (a bare name, or
// one qualified by the table's name or alias), or nil.
func columnRefIn(e query.Expression, table *TableDef, names ...string) *ColumnDef {
	var col string
	switch x := e.(type) {
	case *query.Identifier:
		col = x.Name
	case *query.QualifiedIdentifier:
		match := false
		for _, n := range names {
			if n != "" && strings.EqualFold(x.Table, n) {
				match = true
			}
		}
		if !match {
			return nil
		}
		col = x.Column
	default:
		return nil
	}
	if i := table.GetColumnIndex(col); i >= 0 {
		return &table.Columns[i]
	}
	return nil
}

// updateFieldCopies is the columns a single-table UPDATE's SET copies
// field to field from the table's own columns.
func updateFieldCopies(table *TableDef, stmt *query.UpdateStmt) []string {
	var cols []string
	for _, set := range stmt.Set {
		i := table.GetColumnIndex(set.Column)
		if i < 0 {
			continue
		}
		if src := columnRefIn(set.Value, table, stmt.Table, stmt.Alias, table.Name); fieldCopyTypes(src, &table.Columns[i]) {
			cols = append(cols, set.Column)
		}
	}
	return cols
}

// insertSelectFieldCopies is the target columns an INSERT ... SELECT of
// one table copies field to field from its select items.
func (c *Catalog) insertSelectFieldCopies(stmt *query.InsertStmt) []string {
	sel := stmt.Select
	if sel == nil || sel.From == nil || sel.From.Name == "" || len(sel.Joins) > 0 {
		return nil
	}
	src, err := c.getTableLocked(sel.From.Name)
	if err != nil {
		return nil
	}
	table, err := c.getTableLocked(stmt.Table)
	if err != nil {
		return nil
	}
	var cols []string
	for j, item := range sel.Columns {
		if a, ok := item.(*query.AliasExpr); ok {
			item = a.Expr
		}
		var dst *ColumnDef
		if len(stmt.Columns) > 0 {
			if j < len(stmt.Columns) {
				if idx := table.GetColumnIndex(stmt.Columns[j]); idx >= 0 {
					dst = &table.Columns[idx]
				}
			}
		} else if j < len(table.Columns) {
			dst = &table.Columns[j]
		}
		if dst != nil && fieldCopyTypes(columnRefIn(item, src, sel.From.Alias, sel.From.Name), dst) {
			cols = append(cols, dst.Name)
		}
	}
	return cols
}
