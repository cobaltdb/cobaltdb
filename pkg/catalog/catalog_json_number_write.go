package catalog

import (
	"fmt"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// refusedJSONNumber is a number a statement writes to a JSON column in a
// MySQL session; checkJSONColumnValue refuses it with MySQL's 3140.
type refusedJSONNumber struct{ text string }

func (r refusedJSONNumber) String() string { return r.text }

// refuseJSONNumber marks a number written to a JSON column when its
// expression is numeric by its syntax: a number or boolean literal,
// arithmetic, a comparison, a non-JSON column, a CAST to a non-JSON type
// or a function that is neither JSON-typed nor passes its argument's type
// through (IF, COALESCE, MIN, ...). MySQL refuses such values ("Invalid
// JSON text: not a JSON text, may need CAST", 3140), even with IGNORE;
// a string, CAST(n AS JSON) and JSON functions give JSON values. Embedded
// sessions keep storing the number.
func refuseJSONNumber(expr query.Expression, col *ColumnDef, val interface{}, ctx *EvalContext) (interface{}, bool) {
	if col == nil || col.Type != "JSON" || expr == nil || !updateSetSequential() {
		return val, false
	}
	switch val.(type) {
	case int, int32, int64, uint64, float32, float64, bool, query.Decimal:
	default:
		return val, false
	}
	if !numericSyntax(expr, ctx) {
		return val, false
	}
	return refusedJSONNumber{text: fmt.Sprint(val)}, true
}

// jsonPassThroughFunctions return one of their arguments, so their type
// is the argument's: IF(c, CAST(1 AS JSON), NULL) is JSON.
var jsonPassThroughFunctions = map[string]bool{
	"IF": true, "IFNULL": true, "COALESCE": true, "NULLIF": true, "MIN": true, "MAX": true,
	"ANY_VALUE": true, "GREATEST": true, "LEAST": true, "JSON_VALUE": true, "IIF": true,
	"FIRST_VALUE": true, "LAST_VALUE": true, "NTH_VALUE": true, "LAG": true, "LEAD": true,
}

func numericSyntax(e query.Expression, ctx *EvalContext) bool {
	if query.JSONOperandKind(e) != 0 {
		return false
	}
	switch x := e.(type) {
	case *query.AliasExpr:
		return numericSyntax(x.Expr, ctx)
	case *query.NumberLiteral, *query.BooleanLiteral, *query.BinaryExpr, *query.UnaryExpr:
		return true
	case *query.Identifier:
		return ctx != nil && !ctx.IsJSONColumn("", x.Name)
	case *query.QualifiedIdentifier:
		return ctx != nil && !ctx.IsJSONColumn(x.Table, x.Column)
	case *query.CastExpr:
		return true // CAST AS JSON is a JSON operand
	case *query.FunctionCall:
		return !jsonPassThroughFunctions[strings.ToUpper(x.Name)]
	}
	return false
}
