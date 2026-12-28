package engine

import (
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// temporalStringDecl is MySQL's type for date arithmetic whose date
// operand is not temporal (DATE_ADD('2024-01-01', INTERVAL 1 DAY),
// ADDTIME(s, '1:00'), DATE_ADD(NULL, ...)): a string as long as a
// date-time with microseconds, sent as CHAR(29) and created as
// VARCHAR(29) by CREATE TABLE ... AS SELECT and view columns
// (columnDeclType).
const temporalStringDecl = "CHAR(29) TEMPORAL"

// columnDeclType is the column type a CTAS or view column takes for the
// declared result type t.
func columnDeclType(t string) string {
	if t == temporalStringDecl {
		return "VARCHAR(29)"
	}
	return plainLongText(t)
}

// dateArithmeticOperand is the date operand of a date arithmetic
// expression: d + INTERVAL, DATE_ADD(d, ...), ADDTIME(d, t),
// TIMESTAMPADD(unit, n, d).
func dateArithmeticOperand(e query.Expression) (query.Expression, bool) {
	if a, ok := e.(*query.AliasExpr); ok {
		e = a.Expr
	}
	switch x := e.(type) {
	case *query.BinaryExpr:
		if x.Operator == query.TokenPlus || x.Operator == query.TokenMinus {
			if _, ok := x.Right.(*query.IntervalExpr); ok {
				return x.Left, true
			}
			if _, ok := x.Left.(*query.IntervalExpr); ok && x.Operator == query.TokenPlus {
				return x.Right, true
			}
		}
	case *query.FunctionCall:
		switch strings.ToUpper(x.Name) {
		case "DATE_ADD", "DATE_SUB", "ADDDATE", "SUBDATE", "ADDTIME", "SUBTIME":
			if len(x.Args) == 2 {
				return x.Args[0], true
			}
		case "TIMESTAMPADD":
			if len(x.Args) == 3 {
				return x.Args[2], true
			}
		}
	}
	return nil, false
}

// dateArithmeticString reports date arithmetic MySQL types as a string:
// its date operand is a string or number literal, a column of another
// type, a string or integer function, or such arithmetic itself.
// Operands whose type is not known here (placeholders, subqueries) keep
// the temporal typing.
func dateArithmeticString(e query.Expression, lookup func(qualifier, column string) string) bool {
	arg, ok := dateArithmeticOperand(e)
	if !ok {
		return false
	}
	if nullTyped(arg) {
		return true
	}
	return knownNonTemporal(arg, lookup)
}

func knownNonTemporal(e query.Expression, lookup func(qualifier, column string) string) bool {
	if a, ok := e.(*query.AliasExpr); ok {
		e = a.Expr
	}
	column := func(t string) bool { return t != "" && !temporalType(t) }
	switch x := e.(type) {
	case *query.StringLiteral, *query.NumberLiteral:
		return true
	case *query.Identifier:
		return lookup != nil && column(lookup("", x.Name))
	case *query.QualifiedIdentifier:
		return lookup != nil && column(lookup(x.Table, x.Column))
	case *query.BinaryExpr:
		if dateArithmeticString(x, lookup) {
			return true
		}
		if _, ok := dateArithmeticOperand(x); ok {
			return false
		}
		_, ok := integerResultType(x, lookup)
		return ok
	case *query.FunctionCall:
		if dateArithmeticString(x, lookup) {
			return true
		}
		if temporalResultFunctions[strings.ToUpper(x.Name)] {
			return false
		}
		if _, ok := stringFunctionType(x, lookup); ok {
			return true
		}
		_, ok := integerResultType(x, lookup)
		return ok
	}
	return false
}
