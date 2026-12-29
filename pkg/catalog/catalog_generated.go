package catalog

import (
	"fmt"
	"reflect"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Generated columns: [GENERATED ALWAYS] AS (expr) [VIRTUAL | STORED].
// Both kinds are stored: every write computes the column from the row
// (computeGeneratedColumns, called where rows are validated), and a value
// given for one is an error, as in MySQL (3105). The expression is kept as
// SQL text (ColumnDef.Generated) and parsed again on load.

// generatedColumnSQL renders a generated column's expression for storage
// and checks that it parses back, since a definition that cannot be loaded
// would make the database unopenable.
func generatedColumnSQL(col *query.ColumnDef) (string, query.Expression, error) {
	if col.Generated == nil {
		return "", nil, nil
	}
	text := exprToSQL(col.Generated)
	parsed, err := query.ParseExpression(text)
	if err != nil || strings.Contains(strings.ToUpper(text), "SELECT") {
		return "", nil, fmt.Errorf("generated column '%s': unsupported expression", col.Name)
	}
	return text, parsed, nil
}

// generatedKind is ColumnDef.GeneratedKind for a column definition.
func generatedKind(col *query.ColumnDef) string {
	switch {
	case col.Generated == nil:
		return ""
	case col.GeneratedStored:
		return "STORED"
	}
	return "VIRTUAL"
}

// errGeneratedColumnValue is MySQL's error for a value given to a generated
// column.
func errGeneratedColumnValue(column, table string) error {
	return fmt.Errorf("The value specified for generated column '%s' in table '%s' is not allowed.", column, table) //nolint:staticcheck // MySQL's message (3105)
}

// hasGeneratedColumns reports whether the table has a generated column.
func (t *TableDef) hasGeneratedColumns() bool {
	for i := range t.Columns {
		if t.Columns[i].generatedExpr != nil {
			return true
		}
	}
	return false
}

// checkSetGeneratedColumns rejects UPDATE ... SET of a generated column.
func checkSetGeneratedColumns(table *TableDef, setColumnIndices []int) error {
	for _, idx := range setColumnIndices {
		if idx >= 0 && idx < len(table.Columns) && table.Columns[idx].generatedExpr != nil {
			return errGeneratedColumnValue(table.Columns[idx].Name, table.Name)
		}
	}
	return nil
}

// computeGeneratedColumns sets the table's generated columns in row from
// the other values, in column order (a generated column may use the ones
// declared before it), then coerces them to their column types.
func (c *Catalog) computeGeneratedColumns(table *TableDef, row []interface{}) error {
	if !table.hasGeneratedColumns() {
		return nil
	}
	// The inputs get their column types first, so '5' in an INTEGER column
	// adds as 5.
	if err := enforceColumnTypes(table, row); err != nil {
		return err
	}
	for i := range table.Columns {
		col := &table.Columns[i]
		if col.generatedExpr == nil || i >= len(row) {
			continue
		}
		v, err := evaluateExpression(c, row, table.Columns, col.generatedExpr, nil)
		if err != nil {
			return fmt.Errorf("generated column '%s': %w", col.Name, err)
		}
		row[i] = v
		if col.NotNull && v == nil {
			return fmt.Errorf("NOT NULL constraint failed: column '%s' cannot be null", col.Name)
		}
	}
	return nil
}

// generatedDependents lists, in column order, the generated columns of
// table that read column idx, directly or through another such column.
func generatedDependents(table *TableDef, idx int) []int {
	if idx < 0 || idx >= len(table.Columns) || !table.hasGeneratedColumns() {
		return nil
	}
	changed := []string{table.Columns[idx].Name}
	var out []int
	for j := range table.Columns {
		col := &table.Columns[j]
		if j == idx || col.generatedExpr == nil {
			continue
		}
		for _, name := range changed {
			if expressionReadsColumn(col.generatedExpr, name) {
				out = append(out, j)
				changed = append(changed, col.Name)
				break
			}
		}
	}
	return out
}

// loadGeneratedExpr parses a loaded column's generated expression.
func loadGeneratedExpr(tableName string, col *ColumnDef) error {
	if col.Generated == "" || col.generatedExpr != nil {
		return nil
	}
	parsed, err := query.ParseExpression(col.Generated)
	if err != nil {
		return fmt.Errorf("load catalog: failed to parse generated expression for table %s column %s: %w", tableName, col.Name, err)
	}
	col.generatedExpr = parsed
	return nil
}

// ensureColumnNotUsedByGenerated refuses to drop or rename a column that a
// generated column's expression reads, with MySQL's error 3108. Both used
// to succeed and leave the expression naming a missing column, so every
// later write to the table failed.
func ensureColumnNotUsedByGenerated(table *TableDef, column string) error {
	for i := range table.Columns {
		col := &table.Columns[i]
		if col.generatedExpr == nil || strings.EqualFold(col.Name, column) {
			continue
		}
		if expressionReadsColumn(col.generatedExpr, column) {
			if col.Hidden {
				return fmt.Errorf("Column '%s' has a functional index dependency and cannot be dropped or renamed.", column) //nolint:staticcheck // MySQL's message (3837)
			}
			return fmt.Errorf("Column '%s' has a generated column dependency.", column) //nolint:staticcheck // MySQL's message (3108)
		}
	}
	return nil
}

// expressionReadsColumn reports whether expr references column (bare or
// qualified).
func expressionReadsColumn(expr query.Expression, column string) bool {
	found := false
	var walk func(v reflect.Value)
	walk = func(v reflect.Value) {
		if found {
			return
		}
		switch v.Kind() {
		case reflect.Interface, reflect.Pointer:
			if v.IsNil() {
				return
			}
			switch x := v.Interface().(type) {
			case *query.Identifier:
				found = strings.EqualFold(x.Name, column)
				return
			case *query.QualifiedIdentifier:
				found = strings.EqualFold(x.Column, column)
				return
			case query.UserVariables:
				return
			}
			walk(v.Elem())
		case reflect.Struct:
			for i := 0; i < v.NumField(); i++ {
				if v.Type().Field(i).IsExported() {
					walk(v.Field(i))
				}
			}
		case reflect.Slice:
			for i := 0; i < v.Len(); i++ {
				walk(v.Index(i))
			}
		}
	}
	walk(reflect.ValueOf(expr))
	return found
}

// virtualPrimaryKeyColumn is MySQL's 3106 for a primary key over a VIRTUAL
// generated column (a STORED one may be a key part).
func virtualPrimaryKeyColumn(table *TableDef, columns []string) error {
	for _, name := range columns {
		for i := range table.Columns {
			if strings.EqualFold(table.Columns[i].Name, name) && table.Columns[i].GeneratedKind == "VIRTUAL" {
				return fmt.Errorf("'Defining a virtual generated column as primary key' is not supported for generated columns.") //nolint:staticcheck // MySQL's message (3106)
			}
		}
	}
	return nil
}

// generatedAutoIncrementError is MySQL's 3109 for a generated column that
// reads an AUTO_INCREMENT column of table (whose value is not known when
// the row is computed): CREATE TABLE, ADD COLUMN and MODIFY/CHANGE, of
// either column.
func generatedAutoIncrementError(table *TableDef) error {
	for i := range table.Columns {
		gen := &table.Columns[i]
		if gen.generatedExpr == nil {
			continue
		}
		for j := range table.Columns {
			if auto := &table.Columns[j]; auto.AutoIncrement && j != i && expressionReadsColumn(gen.generatedExpr, auto.Name) {
				return fmt.Errorf("Generated column '%s' cannot refer to auto-increment column.", gen.Name) //nolint:staticcheck // MySQL's message (3109)
			}
		}
	}
	return nil
}

// AlterGeneratedDefaultError returns MySQL's 1221 for a DEFAULT on a
// generated column an ALTER TABLE adds or changes, which MySQL refuses
// before it looks at the table.
func AlterGeneratedDefaultError(actions []*query.AlterTableStmt) error {
	for _, a := range actions {
		switch a.Action {
		case "ADD", "MODIFY", "CHANGE":
			if a.Column.Generated != nil && a.Column.Default != nil {
				return errGeneratedColumnDefault
			}
		}
	}
	return nil
}

// AlterGeneratedColumnError returns the errors MySQL raises about
// generated columns once a multi-action ALTER TABLE's CHECK names are
// resolved (3821), walking the table's columns in order: a dropped or
// renamed column a generated column the statement keeps reads (3108) and
// a MODIFY/CHANGE that changes a column's STORED status (3106), then a
// dropped or renamed column a functional index the statement keeps reads
// (3837).
func (c *Catalog) AlterGeneratedColumnError(table string, actions []*query.AlterTableStmt) error {
	c.mu.RLock()
	defer c.mu.RUnlock()
	t, ok := c.tables[table]
	if !ok {
		return nil
	}
	gone := map[string]bool{}    // dropped or renamed
	dropped := map[string]bool{} // dropped
	changes := map[string]*query.ColumnDef{}
	for _, a := range actions {
		switch a.Action {
		case "DROP":
			name := a.Column.Name
			if name == "" {
				name = a.NewName
			}
			gone[strings.ToLower(name)] = true
			dropped[strings.ToLower(name)] = true
		case "RENAME_COLUMN":
			if !strings.EqualFold(a.OldName, a.NewName) {
				gone[strings.ToLower(a.OldName)] = true
			}
		case "CHANGE":
			if !strings.EqualFold(a.OldName, a.Column.Name) {
				gone[strings.ToLower(a.OldName)] = true
			}
			changes[strings.ToLower(a.OldName)] = &a.Column
		case "MODIFY":
			changes[strings.ToLower(a.Column.Name)] = &a.Column
		}
	}
	// The hidden columns of functional indexes the statement drops go
	// with them.
	droppedKeys := map[string]bool{}
	for _, a := range actions {
		if a.Action == "DROP_INDEX" {
			droppedKeys[strings.ToLower(a.ConstraintName)] = true
		}
	}
	for _, idx := range c.indexes {
		if idx.TableName == table && droppedKeys[strings.ToLower(idx.DisplayName())] {
			for _, col := range idx.Columns {
				dropped[strings.ToLower(col)] = true
			}
		}
	}
	readBy := func(col *ColumnDef, hidden bool) bool {
		for j := range t.Columns {
			g := &t.Columns[j]
			gl := strings.ToLower(g.Name)
			if g.generatedExpr == nil || g == col || g.Hidden != hidden || dropped[gl] || changes[gl] != nil {
				continue
			}
			if expressionReadsColumn(g.generatedExpr, col.Name) {
				return true
			}
		}
		return false
	}
	for i := range t.Columns {
		col := &t.Columns[i]
		lower := strings.ToLower(col.Name)
		if gone[lower] && readBy(col, false) {
			return fmt.Errorf("Column '%s' has a generated column dependency.", col.Name) //nolint:staticcheck // MySQL's message (3108)
		}
		if m := changes[lower]; m != nil && !dropped[lower] {
			toGenerated, fromGenerated := m.Generated != nil, col.generatedExpr != nil
			if (toGenerated && fromGenerated && generatedKind(m) != col.GeneratedKind && col.GeneratedKind != "") ||
				(toGenerated && !fromGenerated && generatedKind(m) != "STORED") ||
				(!toGenerated && fromGenerated && col.GeneratedKind != "STORED") {
				return fmt.Errorf("'Changing the STORED status' is not supported for generated columns.") //nolint:staticcheck // MySQL's message (3106)
			}
		}
	}
	// Functional indexes' dependencies are checked after every column.
	for i := range t.Columns {
		col := &t.Columns[i]
		if gone[strings.ToLower(col.Name)] && readBy(col, true) {
			return fmt.Errorf("Column '%s' has a functional index dependency and cannot be dropped or renamed.", col.Name) //nolint:staticcheck // MySQL's message (3837)
		}
	}
	return nil
}
