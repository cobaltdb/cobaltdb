package catalog

import "strings"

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
	if table == "" || strings.HasPrefix(table, "__") {
		return "", false // a temporary or derived table's internal name
	}
	return "`" + ctx.Catalog.currentSchemaName() + "`.`" + table + "`.`" + column + "`", true
}
