package catalog

import (
	"fmt"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// refusedJSONNumber is a value a statement writes to a JSON column in a
// MySQL session that MySQL takes for no JSON text: a number, a DATE,
// DATETIME or TIME value (checkJSONColumnValue refuses them with 3140)
// or a binary string (3144).
type refusedJSONNumber struct {
	text  string
	kind  refusedJSONKind
	ttype string // refusedTemporal: DATE, DATETIME or TIME
}

type refusedJSONKind int

const (
	refusedNumber refusedJSONKind = iota
	refusedTemporal
	refusedBinary
)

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
	switch v := val.(type) {
	case int, int32, int64, uint64, float32, float64, bool, query.Decimal:
		if !numericSyntax(expr, ctx) {
			return val, false
		}
		return refusedJSONNumber{text: fmt.Sprint(val)}, true
	case string, StringBox, []byte:
		text := fmt.Sprint(v)
		if b, ok := v.([]byte); ok {
			text = string(b)
		}
		if binarySyntax(expr, ctx) {
			// x'7b7d', a BLOB column: MySQL's 3144.
			return refusedJSONNumber{text: text, kind: refusedBinary}, true
		}
		if ctx == nil || query.JSONOperandKind(expr) != 0 {
			return val, false
		}
		var ttype string
		switch x := unaliased(expr).(type) {
		case *query.Identifier, *query.QualifiedIdentifier:
			// A DATE or TIME column copied in is its text, which
			// MySQL parses as JSON (and refuses with RapidJSON's
			// reason).
		case *query.SubqueryExpr:
			if col := subqueryItemColumn(x, ctx); col != nil {
				ttype = temporalColumnType(col)
			}
		default:
			ttype = ctx.TemporalType(x, text)
		}
		if ttype != "" {
			// NOW(), CURDATE(), (SELECT d FROM t): "may need CAST".
			return refusedJSONNumber{text: text, kind: refusedTemporal, ttype: ttype}, true
		}
	}
	return val, false
}

// binarySyntax reports an expression MySQL types as a binary string: a
// hexadecimal or bit-value literal, a _binary string, CAST AS BINARY or
// a BINARY, VARBINARY or BLOB column.
func binarySyntax(e query.Expression, ctx *EvalContext) bool {
	switch x := unaliased(e).(type) {
	case *query.StringLiteral:
		return x.Hex || strings.EqualFold(x.Introducer, "_binary")
	case *query.CastExpr:
		return strings.EqualFold(x.TypeName, "BINARY")
	case *query.Identifier:
		col := ctx.columnNamed("", x.Name)
		return col != nil && binaryStringColumn(col)
	case *query.QualifiedIdentifier:
		col := ctx.columnNamed(x.Table, x.Column)
		return col != nil && binaryStringColumn(col)
	case *query.SubqueryExpr:
		col := subqueryItemColumn(x, ctx)
		return col != nil && binaryStringColumn(col)
	}
	return false
}

// subqueryItemColumn is the column the single item of a scalar subquery
// reads from its one FROM table ((SELECT d FROM t)), nil otherwise.
func subqueryItemColumn(x *query.SubqueryExpr, ctx *EvalContext) *ColumnDef {
	if ctx == nil || ctx.Catalog == nil || x.Query == nil || len(x.Query.Columns) != 1 ||
		x.Query.From == nil || x.Query.From.Name == "" || len(x.Query.Joins) != 0 {
		return nil
	}
	name := ""
	switch item := unaliased(x.Query.Columns[0]).(type) {
	case *query.Identifier:
		name = item.Name
	case *query.QualifiedIdentifier:
		name = item.Column
	default:
		return nil
	}
	t, err := ctx.Catalog.getTableLocked(x.Query.From.Name)
	if err != nil {
		return nil
	}
	for i := range t.Columns {
		if strings.EqualFold(t.Columns[i].Name, name) {
			return &t.Columns[i]
		}
	}
	return nil
}

// temporalColumnType is DATE, DATETIME (TIMESTAMP too) or TIME for such
// a column, else "".
func temporalColumnType(col *ColumnDef) string {
	l := declaredLimitsFor(col.SQLType)
	switch {
	case col.SQLType == "":
		return ""
	case l.isTime:
		return "TIME"
	case l.temporal == temporalDate:
		return "DATE"
	case l.temporal != temporalNone:
		return "DATETIME"
	}
	return ""
}

// refusedJSONExpr is an expression the VALUES path refuses again as r:
// INSERT ... SELECT writes its rows as literals.
func refusedJSONExpr(r refusedJSONNumber) query.Expression {
	switch r.kind {
	case refusedTemporal:
		return &query.CastExpr{Expr: &query.StringLiteral{Value: r.text}, TypeName: r.ttype, Length: -1, Scale: -1}
	case refusedBinary:
		return &query.StringLiteral{Value: r.text, Hex: true}
	}
	return &query.NumberLiteral{Raw: r.text}
}

// jsonPassThroughFunctions return one of their arguments, so their type
// is the argument's: IF(c, CAST(1 AS JSON), NULL) is JSON.
var jsonPassThroughFunctions = map[string]bool{
	"IF": true, "IFNULL": true, "COALESCE": true, "NULLIF": true, "MIN": true, "MAX": true,
	"ANY_VALUE": true, "GREATEST": true, "LEAST": true, "JSON_VALUE": true, "IIF": true,
	"FIRST_VALUE": true, "LAST_VALUE": true, "NTH_VALUE": true, "LAG": true, "LEAD": true,
}

// passThroughValueArgs are the arguments whose types decide a
// pass-through function's result type: IF's branches, NULLIF's first
// argument, an aggregate's or window function's argument, every argument
// of COALESCE, IFNULL, GREATEST and LEAST. JSON_VALUE has none (its
// RETURNING clause types it).
func passThroughValueArgs(name string, args []query.Expression) []query.Expression {
	switch name {
	case "JSON_VALUE":
		return nil
	case "IF", "IIF":
		if len(args) > 1 {
			return args[1:]
		}
		return nil
	case "COALESCE", "IFNULL", "GREATEST", "LEAST":
		return args
	}
	if len(args) > 0 {
		return args[:1]
	}
	return nil
}

// numericResultArgs reports value arguments (or CASE branches) that make
// a numeric result in MySQL: every one but NULL is numeric-typed, and one
// is not NULL. IF(c, d, f) of a DECIMAL and a DOUBLE column is a DOUBLE,
// so MySQL refuses it in a JSON column (3140), while IF(c, s, f) with a
// VARCHAR s is a string, whose text is parsed as JSON.
func numericResultArgs(args []query.Expression, ctx *EvalContext) bool {
	found := false
	for _, a := range args {
		switch x := unaliased(a).(type) {
		case *query.NullLiteral:
			continue
		case *query.Identifier, *query.QualifiedIdentifier:
			var col *ColumnDef
			if ctx != nil {
				if id, ok := x.(*query.Identifier); ok {
					col = ctx.columnNamed("", id.Name)
				} else {
					q := x.(*query.QualifiedIdentifier)
					col = ctx.columnNamed(q.Table, q.Column)
				}
			}
			if col == nil || (col.Type != "INTEGER" && col.Type != "REAL" && col.Type != "BOOLEAN") || binaryStringColumn(col) {
				return false
			}
		default:
			if !numericSyntax(a, ctx) {
				return false
			}
		}
		found = true
	}
	return found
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
	case *query.PlaceholderExpr:
		// A parameter bound as a number (the binary protocol's integer and
		// floating types, as drivers send numbers and booleans) is a
		// number to MySQL; strings are JSON text.
		if ctx == nil || x.Index < 0 || x.Index >= len(ctx.Args) {
			return false
		}
		switch ctx.Args[x.Index].(type) {
		case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64, bool:
			return true
		}
		return false
	case *query.Identifier:
		return ctx != nil && !ctx.IsJSONColumn("", x.Name)
	case *query.QualifiedIdentifier:
		return ctx != nil && !ctx.IsJSONColumn(x.Table, x.Column)
	case *query.CastExpr:
		return true // CAST AS JSON is a JSON operand
	case *query.FunctionCall:
		name := strings.ToUpper(x.Name)
		if !jsonPassThroughFunctions[name] {
			return true
		}
		return numericResultArgs(passThroughValueArgs(name, x.Args), ctx)
	case *query.CaseExpr:
		branches := make([]query.Expression, 0, len(x.Whens)+1)
		for _, w := range x.Whens {
			branches = append(branches, w.Result)
		}
		if x.Else != nil {
			branches = append(branches, x.Else)
		}
		return numericResultArgs(branches, ctx)
	case *query.SubqueryExpr:
		// (SELECT 1): the item's type, read without the subquery's
		// columns (a column there is left to its value).
		if col := subqueryItemColumn(x, ctx); col != nil {
			return col.Type == "INTEGER" || col.Type == "REAL" || col.Type == "BOOLEAN"
		}
		if x.Query != nil && len(x.Query.Columns) == 1 {
			switch item := unaliased(x.Query.Columns[0]).(type) {
			case *query.Identifier, *query.QualifiedIdentifier, *query.SubqueryExpr:
				return false
			default:
				return numericSyntax(item, nil)
			}
		}
	}
	return false
}
