package catalog

import (
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// FunctionalKeyPart describes a functional key part (the hidden column a
// functional index reads) as information_schema.STATISTICS and SHOW INDEX
// report it: no column name, the expression in MySQL's canonical form
// ((`a` + 1); it was the stored text, (a + 1)), and NULLABLE "" when the
// expression cannot be NULL (MySQL derives it from the expression: it was
// always YES).
func FunctionalKeyPart(t *TableDef, col ColumnDef) (column interface{}, expression interface{}, nullable string) {
	nullable = "YES"
	if expr, err := parseStoredExpression(col.Generated, t.Columns); err == nil && notNullExpression(t, expr) {
		nullable = ""
	}
	return nil, mysqlGeneratedText(col.Generated), nullable
}

// notNullPreservingFunctions return a non-NULL value for non-NULL
// arguments.
var notNullPreservingFunctions = map[string]bool{
	"UPPER": true, "LOWER": true, "UCASE": true, "LCASE": true, "LENGTH": true,
	"CHAR_LENGTH": true, "ABS": true, "CONCAT": true, "TRIM": true, "LTRIM": true,
	"RTRIM": true, "REVERSE": true, "LEFT": true, "RIGHT": true, "SUBSTRING": true,
	"SUBSTR": true, "MD5": true, "SHA1": true, "SHA2": true, "COALESCE": true,
	"IFNULL": true, "LPAD": true, "RPAD": true, "REPLACE": true, "SIGN": true,
}

// notNullExpression reports whether expr cannot be NULL over t's rows:
// literals, NOT NULL columns and + - * or the functions above of such.
func notNullExpression(t *TableDef, expr query.Expression) bool {
	switch e := expr.(type) {
	case *query.NumberLiteral, *query.StringLiteral, *query.BooleanLiteral:
		return true
	case *query.Identifier:
		col := columnByName(t, e.Name)
		return col != nil && (col.NotNull || col.PrimaryKey || containsFold(t.PrimaryKey, e.Name))
	case *query.UnaryExpr:
		return e.Operator == query.TokenMinus && notNullExpression(t, e.Expr)
	case *query.BinaryExpr:
		switch e.Operator {
		case query.TokenPlus, query.TokenMinus, query.TokenStar:
			return notNullExpression(t, e.Left) && notNullExpression(t, e.Right)
		}
	case *query.FunctionCall:
		if !notNullPreservingFunctions[strings.ToUpper(e.Name)] || len(e.Args) == 0 {
			return false
		}
		for _, a := range e.Args {
			if !notNullExpression(t, a) {
				return false
			}
		}
		return true
	}
	return false
}

// virtualColumnKey reports whether idx reads a virtual generated column
// (a functional key part's hidden column, or a declared VIRTUAL one).
func virtualColumnKey(t *TableDef, idx *IndexDef) bool {
	for _, name := range idx.Columns {
		if col := columnByName(t, name); col != nil && col.Generated != "" &&
			(col.Hidden || strings.EqualFold(col.GeneratedKind, "VIRTUAL")) {
			return true
		}
	}
	return false
}
