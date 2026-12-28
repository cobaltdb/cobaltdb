package query

import (
	"encoding/hex"
	"fmt"
	"math"
	"strings"
)

// errorExprText writes e as MySQL prints an expression in an error
// message ("BIGINT value is out of range in 'abs((-(9223372036854775807)
// - 1))'"): a negative literal as -(n), operations parenthesized,
// functions in lower case, columns quoted. ok is false for shapes it does
// not know, whose value is written instead.
//
// Columns are named through ev when it is an ErrorColumnNamer.
func errorExprText(ev Evaluator, e Expression) (string, bool) {
	switch x := e.(type) {
	case *BooleanLiteral:
		if x.Value {
			return "true", true // conv(true,10,2), as MySQL writes TRUE
		}
		return "false", true
	case *NumberLiteral:
		if x.Session != "" {
			return sessionFunctionText(x.Session), true
		}
		if x.Source != nil {
			return errorExprText(ev, x.Source) // min(`u`), not its value
		}
		if strings.HasPrefix(x.Raw, "-") {
			return "-(" + x.Raw[1:] + ")", true
		}
		return x.Raw, x.Raw != ""
	case *StringLiteral:
		if x.Session != "" {
			return sessionFunctionText(x.Session), true // database(), not its value
		}
		if x.Hex && !x.Bit && x.Value != "" {
			return "0x" + hex.EncodeToString([]byte(x.Value)), true // (0x41 - 66)
		}
		if x.Hex {
			return "", false
		}
		return "'" + strings.ReplaceAll(x.Value, "'", "\\'") + "'", true
	case *Identifier:
		if n, ok := ev.(ErrorColumnNamer); ok {
			if text, ok := n.ErrorColumnText("", x.Name); ok {
				return text, true
			}
		}
		return "`" + x.Name + "`", true
	case *QualifiedIdentifier:
		if n, ok := ev.(ErrorColumnNamer); ok {
			if text, ok := n.ErrorColumnText(x.Table, x.Column); ok {
				return text, true
			}
		}
		return "`" + x.Table + "`.`" + x.Column + "`", true
	case *AliasExpr:
		return errorExprText(ev, x.Expr)
	case *UnaryExpr:
		if x.Operator == TokenBitNot {
			inner, ok := errorExprText(ev, x.Expr)
			return "~(" + inner + ")", ok
		}
		if x.Operator == TokenNot && !predicateSyntax(x.Expr) {
			inner, ok := errorExprText(ev, x.Expr)
			return "(0 = " + inner + ")", ok // NOT x is MySQL's (0 = x)
		}
		if x.Operator != TokenMinus {
			return "", false
		}
		inner, ok := errorExprText(ev, x.Expr)
		return "-(" + inner + ")", ok
	case *NullLiteral:
		if x.Session != "" {
			return sessionFunctionText(x.Session), true
		}
		return "NULL", true
	case *IsNullExpr:
		inner, ok := errorExprText(ev, x.Expr)
		if x.Not {
			return "(" + inner + " is not null)", ok
		}
		return "(" + inner + " is null)", ok
	case *BetweenExpr:
		v, vok := errorExprText(ev, x.Expr)
		lo, lok := errorExprText(ev, x.Lower)
		hi, hok := errorExprText(ev, x.Upper)
		not := ""
		if x.Not {
			not = "not "
		}
		return "(" + v + " " + not + "between " + lo + " and " + hi + ")", vok && lok && hok
	case *InExpr:
		if x.Subquery != nil || x.Compare != 0 || len(x.List) == 0 {
			return "", false
		}
		v, ok := errorExprText(ev, x.Expr)
		items := make([]string, len(x.List))
		for i, it := range x.List {
			t, iok := errorExprText(ev, it)
			ok = ok && iok
			items[i] = t
		}
		not := ""
		if x.Not {
			not = "not "
		}
		return "(" + v + " " + not + "in (" + strings.Join(items, ",") + "))", ok
	case *LikeExpr:
		if x.Escape != nil {
			return "", false
		}
		v, vok := errorExprText(ev, x.Expr)
		p, pok := errorExprText(ev, x.Pattern)
		not := ""
		if x.Not {
			not = "not "
		}
		return "(" + v + " " + not + "like " + p + ")", vok && pok
	case *IntervalExpr:
		v, ok := errorExprText(ev, x.Value)
		return "interval " + v + " " + strings.ToLower(x.Unit), ok && x.Unit != ""
	case *BinaryExpr:
		if x.Operator == TokenAnd || x.Operator == TokenOr {
			op := " and "
			if x.Operator == TokenOr {
				op = " or "
			}
			l, lok := logicalOperandText(ev, x.Left)
			r, rok := logicalOperandText(ev, x.Right)
			return "(" + l + op + r + ")", lok && rok
		}
		op, known := map[TokenType]string{TokenPlus: "+", TokenMinus: "-", TokenStar: "*", TokenSlash: "/", TokenPercent: "%",
			TokenBitAnd: "&", TokenBitOr: "|", TokenBitXor: "^", TokenShiftLeft: "<<", TokenShiftRight: ">>",
			TokenEq: "=", TokenNeq: "<>", TokenLt: "<", TokenGt: ">", TokenLte: "<=", TokenGte: ">=", TokenNullSafeEq: "<=>"}[x.Operator]
		if !known {
			return "", false
		}
		l, lok := errorExprText(ev, x.Left)
		r, rok := errorExprText(ev, x.Right)
		return "(" + l + " " + op + " " + r + ")", lok && rok
	case *CastExpr:
		inner, ok := errorExprText(ev, x.Expr)
		typ := strings.ToLower(x.TypeName)
		if typ == "" {
			return "", false
		}
		return "cast(" + inner + " as " + typ + ")", ok
	case *FunctionCall:
		parts := make([]string, len(x.Args))
		for i, a := range x.Args {
			t, ok := errorExprText(ev, a)
			if !ok {
				return "", false
			}
			parts[i] = t
		}
		if (strings.EqualFold(x.Name, "ROUND") || strings.EqualFold(x.Name, "TRUNCATE")) && len(parts) == 1 {
			parts = append(parts, "0") // round(x,0): MySQL adds the digits
		}
		if strings.EqualFold(x.Name, "ISNULL") && len(parts) == 1 {
			return "(" + parts[0] + " is null)", true // MySQL rewrites ISNULL(x)
		}
		name := strings.ToUpper(x.Name)
		switch {
		case (name == "BIN" || name == "OCT") && len(parts) == 1:
			base := "2"
			if name == "OCT" {
				base = "8"
			}
			return "conv(" + parts[0] + ",10," + base + ")", true // MySQL's parser makes them CONV
		case name == "INSTR" && len(parts) == 2:
			return "locate(" + parts[1] + "," + parts[0] + ")", true
		case name == "INTDIV" && len(parts) == 2:
			return "(" + parts[0] + " DIV " + parts[1] + ")", true
		case name == "MOD" && len(parts) == 2:
			return "(" + parts[0] + " % " + parts[1] + ")", true
		case name == "XOR" && len(parts) == 2:
			l, lok := logicalOperandText(ev, x.Args[0])
			r, rok := logicalOperandText(ev, x.Args[1])
			return "(" + l + " xor " + r + ")", lok && rok
		case (name == "ADDDATE" || name == "SUBDATE") && len(parts) == 2:
			op := " + "
			if name == "SUBDATE" {
				op = " - "
			}
			if _, isInterval := x.Args[1].(*IntervalExpr); isInterval {
				return "(" + parts[0] + op + parts[1] + ")", true
			}
			return "(" + parts[0] + op + "interval " + parts[1] + " day)", true
		case (name == "DATE_ADD" || name == "DATE_SUB") && len(parts) == 2:
			op := " + "
			if name == "DATE_SUB" {
				op = " - "
			}
			return "(" + parts[0] + op + parts[1] + ")", true
		}
		if canonical, ok := errorFunctionNames[name]; ok {
			name = canonical
		}
		return strings.ToLower(name) + "(" + strings.Join(parts, ",") + ")", true
	}
	return "", false
}

// ErrorColumnNamer writes a column of an error message's expression as
// MySQL does, qualified by its database and table (`db`.`t`.`a`); table
// is the reference's qualifier, "" when unqualified. ok is false when
// the column is not one of the evaluated row's.
type ErrorColumnNamer interface {
	ErrorColumnText(table, column string) (string, bool)
}

// absOverflow is MySQL's 1690 for ABS of BIGINT's smallest value, which
// has no positive BIGINT (it became the double 9.223372036854776e18).
func absOverflow(ev Evaluator, fc *FunctionCall, args []interface{}) error {
	if !strings.EqualFold(fc.Name, "ABS") || len(args) != 1 || len(fc.Args) != 1 {
		return nil
	}
	if n, ok := args[0].(int64); !ok || n != math.MinInt64 {
		return nil
	}
	text, ok := errorExprText(ev, fc.Args[0])
	if !ok {
		text = "-(9223372036854775808)"
	}
	return fmt.Errorf("BIGINT value is out of range in 'abs(%s)'", text)
}

// namedRangeError rewrites the 1690 of an operation's own arithmetic,
// which names the operand values ('(9223372036854775807 + 1)'), to name
// the expression as written, as MySQL does: '(`db`.`t`.`a` + 1)'.
func namedRangeError(ev Evaluator, e *BinaryExpr, err error) error {
	msg := err.Error()
	for _, prefix := range []string{"BIGINT value is out of range in '(", "BIGINT UNSIGNED value is out of range in '(", "DOUBLE value is out of range in '("} {
		if strings.HasPrefix(msg, prefix) {
			if text, ok := errorExprText(ev, e); ok {
				return fmt.Errorf("%s%s'", prefix[:len(prefix)-1], text)
			}
		}
	}
	return err
}

// errorFunctionNames are the names MySQL prints for synonyms in
// expression texts (Item::print: POWER is pow, LCASE lower, ...).
var errorFunctionNames = map[string]string{
	"POWER": "pow", "LCASE": "lower", "UCASE": "upper", "SUBSTRING": "substr", "MID": "substr",
	"CHARACTER_LENGTH": "char_length", "OCTET_LENGTH": "length", "STDDEV": "std",
	"STDDEV_POP": "std", "VAR_POP": "variance", "CEIL": "ceiling", "CURRENT_DATE": "curdate",
	"CURRENT_TIMESTAMP": "now", "LOCALTIME": "now", "LOCALTIMESTAMP": "now", "DAY": "dayofmonth",
	"CURRENT_TIME": "curtime", "SCHEMA": "database",
}

// predicateSyntax reports an expression MySQL treats as a truth value
// (comparisons, IS, IN, BETWEEN, LIKE, logical operators), which logical
// operators print as is; other operands are printed as (0 <> x).
func predicateSyntax(e Expression) bool {
	switch x := e.(type) {
	case *BinaryExpr:
		switch x.Operator {
		case TokenEq, TokenNeq, TokenLt, TokenGt, TokenLte, TokenGte, TokenNullSafeEq, TokenAnd, TokenOr:
			return true
		}
	case *UnaryExpr:
		return x.Operator == TokenNot
	case *IsNullExpr, *InExpr, *BetweenExpr, *LikeExpr, *ExistsExpr:
		return true
	case *FunctionCall:
		return strings.EqualFold(x.Name, "XOR")
	}
	return false
}

// logicalOperandText is an AND/OR/XOR operand's text: (0 <> x) for an
// operand that is no truth value, as MySQL prints it.
func logicalOperandText(ev Evaluator, e Expression) (string, bool) {
	t, ok := errorExprText(ev, e)
	if !predicateSyntax(e) {
		t = "(0 <> " + t + ")"
	}
	return t, ok
}

// sessionFunctionText is how MySQL prints the session function fn, whose
// value the parser substituted.
func sessionFunctionText(fn string) string {
	switch strings.ToUpper(fn) {
	case "SCHEMA":
		return "database()"
	case "SESSION_USER", "SYSTEM_USER":
		return "user()"
	}
	return strings.ToLower(fn) + "()"
}
