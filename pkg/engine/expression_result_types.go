package engine

import (
	"math"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Types of numeric function results and literals. Without them CREATE
// TABLE ... AS SELECT typed ABS(i), ROUND(i), a DIV b, a % b, COALESCE(i,
// 0), CASE ... and literals from their values: TEXT over an empty table,
// bigint otherwise, and DECIMAL results of ROUND/TRUNCATE, division and
// COALESCE were DECIMAL(65,s). They follow MySQL 8.4's types here.

// valueBranches are the arguments whose values a function returns:
// COALESCE/IFNULL/GREATEST/LEAST all, IF the last two, NULLIF the first,
// CASE its results. NULL literals are left out. ok is false for other
// expressions.
func valueBranches(e query.Expression) ([]query.Expression, bool) {
	var out []query.Expression
	switch x := e.(type) {
	case *query.CaseExpr:
		if x.Else == nil {
			return nil, false // a missing ELSE is NULL of no type
		}
		for _, w := range x.Whens {
			out = append(out, w.Result)
		}
		out = append(out, x.Else)
	case *query.FunctionCall:
		switch strings.ToUpper(x.Name) {
		case "COALESCE", "IFNULL", "GREATEST", "LEAST":
			out = append(out, x.Args...)
		case "IF":
			if len(x.Args) != 3 {
				return nil, false
			}
			out = append(out, x.Args[1:]...)
		case "NULLIF":
			if len(x.Args) != 2 {
				return nil, false
			}
			out = append(out, x.Args[0])
		default:
			return nil, false
		}
	default:
		return nil, false
	}
	kept := out[:0]
	for _, b := range out {
		if _, isNull := b.(*query.NullLiteral); !isNull {
			kept = append(kept, b)
		}
	}
	return kept, len(kept) > 0
}

// integerFunctionLength is the display length of an integer-valued
// function or branch expression: ABS of an integer keeps its length,
// ROUND/TRUNCATE/CEIL/FLOOR of an integer (or CEIL/FLOOR of a small
// DECIMAL) are BIGINT, a DIV b has a's length, a % b the longer
// operand's, and COALESCE/IF/CASE/GREATEST/... of integers their longest
// branch's. ok is false otherwise.
func integerFunctionLength(e query.Expression, lookup func(qualifier, column string) string, depth int) (int, bool) {
	if depth > 32 {
		return 0, false
	}
	if branches, ok := valueBranches(e); ok {
		n := 0
		for _, b := range branches {
			l, ok := integerOperandLength(b, lookup, depth+1)
			if !ok {
				return 0, false
			}
			n = maxInt(n, l)
		}
		return n, true
	}
	switch x := e.(type) {
	case *query.BinaryExpr:
		if x.Operator != query.TokenPercent {
			return 0, false
		}
		return integerFunctionLength(&query.FunctionCall{Name: "MOD", Args: []query.Expression{x.Left, x.Right}}, lookup, depth+1)
	case *query.FunctionCall:
		switch name := strings.ToUpper(x.Name); name {
		case "ABS":
			if len(x.Args) == 1 {
				if n, ok := unsignedColumnLength(x.Args[0], lookup); ok {
					return n, true // ABS(u) of an INT UNSIGNED is int unsigned
				}
				return integerOperandLength(x.Args[0], lookup, depth+1)
			}
		case "ROUND", "TRUNCATE", "CEIL", "CEILING", "FLOOR":
			if len(x.Args) < 1 {
				return 0, false
			}
			if _, ok := integerOperandLength(x.Args[0], lookup, depth+1); ok {
				return 21, true
			}
			if _, ok := unsignedColumnLength(x.Args[0], lookup); ok {
				return 21, true // bigint unsigned
			}
			if name == "CEIL" || name == "CEILING" || name == "FLOOR" {
				if n, ok := floorCeilDigits(x.Args[0], lookup, depth+1); ok && n <= 18 {
					return 21, true // MySQL: bigint up to 18 digits
				}
			}
		case "INTDIV":
			if len(x.Args) == 2 {
				if l, ok := integerOperandLength(x.Args[0], lookup, depth+1); ok {
					return l, true
				}
				if s, k := scaleOf(x.Args[0], lookup, depth+1); k == scaleDecimal {
					if p, ok := decimalPrecision(x.Args[0], lookup, depth+1); ok {
						return p - s + 1, true // the dividend's integer digits
					}
				}
			}
		case "MOD":
			if len(x.Args) == 2 {
				l, lok := integerOperandLength(x.Args[0], lookup, depth+1)
				r, rok := integerOperandLength(x.Args[1], lookup, depth+1)
				if lok && rok {
					return maxInt(l, r), true
				}
			}
		}
	}
	return 0, false
}

// integerLiteralType is the type of an integer literal: int when it fits
// 32 bits, as MySQL types it, else BIGINT.
func integerLiteralType(e query.Expression) (string, bool) {
	neg := false
	if u, ok := e.(*query.UnaryExpr); ok && u.Operator == query.TokenMinus {
		e, neg = u.Expr, true
	}
	n, ok := e.(*query.NumberLiteral)
	if ok && !neg && unsignedLiteral(n.Raw) {
		return "BIGINT UNSIGNED", true
	}
	if !ok || n.Raw == "" || strings.ContainsAny(n.Raw, ".eExX") || query.BigIntegerLiteral(n.Raw) {
		return "", false
	}
	v := n.Value
	if neg {
		v = -v
	}
	if v >= math.MinInt32 && v <= math.MaxInt32 {
		return intDecl, true
	}
	return "BIGINT", true
}

// doubleFunction reports ROUND/TRUNCATE/ABS/CEIL/FLOOR of a DOUBLE and
// COALESCE/IF/CASE/GREATEST/... with a DOUBLE branch, which MySQL types
// DOUBLE.
func doubleFunction(e query.Expression, lookup func(qualifier, column string) string) bool {
	if branches, ok := valueBranches(e); ok {
		double := false
		for _, b := range branches {
			if s, isLit := b.(*query.StringLiteral); query.TextTypedExpression(b) || (isLit && s.Hex) || stringColumnBranch(b, lookup) {
				return false // a string branch makes the result a string
			}
			double = double || doubleOperand(b, lookup, 1)
		}
		return double
	}
	if c, ok := e.(*query.CastExpr); ok && !c.Array {
		switch strings.ToUpper(c.TypeName) {
		case "DOUBLE", "REAL":
			return true // CAST(s AS DOUBLE), also over no rows
		}
	}
	fc, ok := e.(*query.FunctionCall)
	if !ok {
		return false
	}
	if doubleMathFunctions[strings.ToUpper(fc.Name)] {
		return true // RAND() too
	}
	if len(fc.Args) < 1 {
		return false
	}
	switch strings.ToUpper(fc.Name) {
	case "ROUND", "TRUNCATE", "ABS", "CEIL", "CEILING", "FLOOR":
		if doubleOperand(fc.Args[0], lookup, 1) {
			return true
		}
		// CEIL/FLOOR of a DATE, DATETIME, TIMESTAMP or TIME column and
		// ROUND/TRUNCATE of one without fractional digits are DOUBLE in
		// MySQL (its fractional ones are DOUBLE there too, but keep their
		// digits, which a DECIMAL carries).
		var typ string
		switch x := fc.Args[0].(type) {
		case *query.Identifier:
			typ = lookup("", x.Name)
		case *query.QualifiedIdentifier:
			typ = lookup(x.Table, x.Column)
		}
		kind, fsp := temporalKindFSP(strings.ToUpper(strings.TrimSpace(typ)))
		switch strings.ToUpper(fc.Name) {
		case "CEIL", "CEILING", "FLOOR":
			return kind != ""
		case "ROUND", "TRUNCATE":
			return kind != "" && fsp == 0
		}
	}
	return false
}

// stringColumnBranch reports a value branch that is a character, binary,
// BLOB, ENUM, SET or JSON column: NULLIF(name, 'x') is a string, though arithmetic reads
// such columns as DOUBLE (doubleOperand).
func stringColumnBranch(b query.Expression, lookup func(qualifier, column string) string) bool {
	var typ string
	switch x := b.(type) {
	case *query.Identifier:
		typ = lookup("", x.Name)
	case *query.QualifiedIdentifier:
		typ = lookup(x.Table, x.Column)
	default:
		return false
	}
	if typ == "" {
		return false
	}
	// Binary, BLOB and JSON columns too: IF(c, bl, NULL) is a string
	// (a BLOB in CREATE TABLE ... AS SELECT), not the DOUBLE its
	// arithmetic gives.
	return stringValuedColumn(b, lookup)
}

// doubleMathFunctions always return a DOUBLE in MySQL. Without them a
// COM_STMT_PREPARE probe, which reads no rows, declared EXP(x) or
// ATAN2(y, x) a VARCHAR, and clients typing results from the prepare
// response (Prisma) read their values as strings.
var doubleMathFunctions = map[string]bool{
	"SQRT": true, "POW": true, "POWER": true, "EXP": true, "LN": true, "LOG": true,
	"LOG2": true, "LOG10": true, "SIN": true, "COS": true, "TAN": true, "COT": true,
	"ASIN": true, "ACOS": true, "ATAN": true, "ATAN2": true, "RAND": true,
	"RADIANS": true, "DEGREES": true,
}

// stringLiteralType is VARCHAR(n) for a string literal of n characters,
// and for CASE/IF/COALESCE/... whose results are such literals, n their
// longest (MySQL's CTAS column of 'abc' is varchar(3), of the empty
// string varchar(0)); a bare hex or bit
// literal is VARBINARY(n) of its n bytes.
func stringLiteralType(e query.Expression) (string, bool) {
	if s, ok := e.(*query.StringLiteral); ok && s.Hex && len(s.Value) > 0 {
		// X'41' and b'101' are binary strings: VARBINARY(bytes).
		return "VARBINARY(" + strconv.Itoa(len(s.Value)) + ")", true
	}
	if s, ok := e.(*query.StringLiteral); ok && strings.EqualFold(s.Introducer, "_binary") {
		return "VARBINARY(" + strconv.Itoa(len(s.Value)) + ")", true // _binary 'ab'
	}
	branches, ok := valueBranches(e)
	if !ok {
		branches = []query.Expression{e}
	}
	n := 0
	for _, b := range branches {
		s, ok := b.(*query.StringLiteral)
		if !ok || s.Hex || strings.EqualFold(s.Introducer, "_binary") {
			return "", false
		}
		n = maxInt(n, utf8.RuneCountInString(s.Value))
	}
	if len(branches) == 0 {
		return "", false
	}
	return "VARCHAR(" + strconv.Itoa(n) + ")", true // '' is VARCHAR(0)
}
