package engine

import (
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// nullTyped reports whether expr has MySQL's NULL type: a NULL literal,
// or a choice among NULL-typed values only (IF, IFNULL, COALESCE, CASE,
// GREATEST/LEAST, NULLIF and ANY_VALUE/MIN/MAX of one), which MySQL sends
// as a NULL column (they went out as VARCHAR).
func nullTyped(expr query.Expression) bool {
	switch e := expr.(type) {
	case *query.NullLiteral:
		return true
	case *query.AliasExpr:
		return nullTyped(e.Expr)
	case *query.CaseExpr:
		for _, w := range e.Whens {
			if !nullTyped(w.Result) {
				return false
			}
		}
		return e.Else == nil || nullTyped(e.Else)
	case *query.FunctionCall:
		args := e.Args
		switch strings.ToUpper(e.Name) {
		case "IF", "IIF":
			if len(args) != 3 {
				return false
			}
			args = args[1:]
		case "NULLIF", "ANY_VALUE", "MIN", "MAX":
			if len(args) == 0 || e.Distinct {
				return false
			}
			args = args[:1]
		case "IFNULL", "COALESCE", "GREATEST", "LEAST":
		default:
			return false
		}
		if len(args) == 0 {
			return false
		}
		for _, a := range args {
			if !nullTyped(a) {
				return false
			}
		}
		return true
	}
	return false
}

// nullDateArithmetic is MySQL's type for date arithmetic of a NULL-typed
// date (DATE_ADD(NULL, ...), ADDTIME(NULL, t)): a string as long as a
// date-time with microseconds.
const nullDateArithmetic = "CHAR(29)"

// nullOperandType is the type MySQL gives an expression over a NULL-typed
// operand, whose value is NULL: arithmetic, unary minus and the numeric
// functions read a NULL literal as a string, so they are DOUBLE; DIV and
// the integer functions are BIGINT; CAST takes its target type.
func nullOperandType(expr query.Expression) (string, bool) {
	switch e := expr.(type) {
	case *query.BinaryExpr:
		switch e.Operator {
		case query.TokenPlus, query.TokenMinus, query.TokenStar, query.TokenSlash, query.TokenPercent:
			if nullTyped(e.Left) || nullTyped(e.Right) {
				if _, isInterval := e.Right.(*query.IntervalExpr); isInterval {
					if nullTyped(e.Left) && e.Operator != query.TokenStar && e.Operator != query.TokenSlash && e.Operator != query.TokenPercent {
						return nullDateArithmetic, true // NULL + INTERVAL 1 DAY
					}
					return "", false
				}
				return "DOUBLE", true
			}
		}
	case *query.UnaryExpr:
		if e.Operator == query.TokenMinus && nullTyped(e.Expr) {
			return "DOUBLE", true
		}
	case *query.CastExpr:
		if !nullTyped(e.Expr) {
			return "", false
		}
		switch strings.ToUpper(e.TypeName) {
		case "YEAR":
			return "YEAR", true
		case "BINARY":
			if e.Length <= 0 {
				return "VARBINARY(0)", true
			}
		}
	case *query.FunctionCall:
		if strings.EqualFold(e.Name, "TIMESTAMPADD") && len(e.Args) == 3 && nullTyped(e.Args[2]) {
			return nullDateArithmetic, true
		}
		if len(e.Args) == 0 || !nullTyped(e.Args[0]) {
			return "", false
		}
		switch strings.ToUpper(e.Name) {
		case "DATE_ADD", "DATE_SUB", "ADDDATE", "SUBDATE", "ADDTIME", "SUBTIME":
			return nullDateArithmetic, true
		case "ABS", "CEIL", "CEILING", "FLOOR", "ROUND", "TRUNCATE", "MOD", "SUM", "AVG":
			return "DOUBLE", true
		case "INTDIV", "UNIX_TIMESTAMP", "LAST_INSERT_ID", "UNCOMPRESSED_LENGTH":
			return "BIGINT", true
		}
	}
	return "", false
}
