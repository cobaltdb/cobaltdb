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
	case *NumberLiteral:
		if x.Source != nil {
			return errorExprText(ev, x.Source) // min(`u`), not its value
		}
		if strings.HasPrefix(x.Raw, "-") {
			return "-(" + x.Raw[1:] + ")", true
		}
		return x.Raw, x.Raw != ""
	case *StringLiteral:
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
		if x.Operator != TokenMinus {
			return "", false
		}
		inner, ok := errorExprText(ev, x.Expr)
		return "-(" + inner + ")", ok
	case *BinaryExpr:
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
		return strings.ToLower(x.Name) + "(" + strings.Join(parts, ",") + ")", true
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
	for _, prefix := range []string{"BIGINT value is out of range in '(", "DOUBLE value is out of range in '("} {
		if strings.HasPrefix(msg, prefix) {
			if text, ok := errorExprText(ev, e); ok {
				return fmt.Errorf("%s%s'", prefix[:len(prefix)-1], text)
			}
		}
	}
	return err
}
