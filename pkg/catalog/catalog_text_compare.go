package catalog

import (
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// compareTextValues orders two values as compareValues does, except that
// two strings compare as strings. compareValues reads date- and
// time-shaped strings as the temporal values they spell: a date equals
// its midnight date-time (padDateAgainstDatetime), fractions are padded
// (padDatetimeFractions) and TIME texts order as durations
// (compareLongTimes), which DATE/DATETIME/TIME values need. A character
// column holds text: MySQL orders '2024-01-02' before
// '2024-01-02 00:00:00' there, and never finds them equal.
func compareTextValues(a, b interface{}) int {
	if x, ok := toString(a); ok {
		if y, ok := toString(b); ok {
			return strings.Compare(x, y)
		}
	}
	return compareValues(a, b)
}

// characterColumn reports a CHAR, VARCHAR, TEXT, BINARY, VARBINARY or
// BLOB column, or a derived result's column with a collation
// (columnsWithCollations: column references, COLLATE and
// collation-keeping functions; temporal columns have none): its values
// are text, compared with compareTextValues when no collation folds them.
// ENUM and SET columns sort by position and bit mask instead, and other
// columns of no declared type are left to compareValues.
func characterColumn(col *ColumnDef) bool {
	if col == nil {
		return false
	}
	if col.SQLType == "" {
		return (col.Type == "" || strings.EqualFold(col.Type, "TEXT")) && col.Collation != "" && !isResultMarker(col.Collation)
	}
	d, ok := mysqlDeclaredColumnType(col.SQLType)
	if !ok {
		return false
	}
	switch d.dataType {
	case "char", "varchar", "tinytext", "text", "mediumtext", "longtext",
		"binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob":
		return true
	}
	return false
}

// characterOperand reports a reference to a character column of columns
// (characterColumn), also under COLLATE.
func (ctx *EvalContext) characterOperand(e query.Expression) bool {
	switch x := e.(type) {
	case *query.Identifier:
		return characterColumn(ctx.columnNamed("", x.Name))
	case *query.QualifiedIdentifier:
		return characterColumn(ctx.columnNamed(x.Table, x.Column))
	case *query.FunctionCall:
		if x.Name == query.CollateFunction && len(x.Args) > 0 {
			return ctx.characterOperand(x.Args[0])
		}
	}
	return false
}
