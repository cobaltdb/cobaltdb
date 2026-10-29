package catalog

import (
	"fmt"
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

// errGeneratedColumnValue is MySQL's error for a value given to a generated
// column.
func errGeneratedColumnValue(column, table string) error {
	return fmt.Errorf("the value specified for generated column '%s' in table '%s' is not allowed", column, table)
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
