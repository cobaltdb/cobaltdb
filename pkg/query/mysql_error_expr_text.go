package query

import (
	"encoding/hex"
	"fmt"
	"math"
	"strings"
)

// mysqlErrorExprText writes e as MySQL prints an expression in an error
// message ("BIGINT value is out of range in 'abs((-(9223372036854775807)
// - 1))'"): a negative literal as -(n), operations parenthesized,
// functions in lower case, columns quoted. ok is false for shapes it does
// not know, whose value is written instead.
func mysqlErrorExprText(e Expression) (string, bool) {
	switch x := e.(type) {
	case *NumberLiteral:
		if x.Source != nil {
			return mysqlErrorExprText(x.Source) // min(`u`), not its value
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
		return "`" + x.Name + "`", true
	case *QualifiedIdentifier:
		return "`" + x.Table + "`.`" + x.Column + "`", true
	case *AliasExpr:
		return mysqlErrorExprText(x.Expr)
	case *UnaryExpr:
		if x.Operator == TokenBitNot {
			inner, ok := mysqlErrorExprText(x.Expr)
			return "~(" + inner + ")", ok
		}
		if x.Operator != TokenMinus {
			return "", false
		}
		inner, ok := mysqlErrorExprText(x.Expr)
		return "-(" + inner + ")", ok
	case *BinaryExpr:
		op, known := map[TokenType]string{TokenPlus: "+", TokenMinus: "-", TokenStar: "*", TokenSlash: "/", TokenPercent: "%",
			TokenBitAnd: "&", TokenBitOr: "|", TokenBitXor: "^", TokenShiftLeft: "<<", TokenShiftRight: ">>",
			TokenEq: "=", TokenNeq: "<>", TokenLt: "<", TokenGt: ">", TokenLte: "<=", TokenGte: ">=", TokenNullSafeEq: "<=>"}[x.Operator]
		if !known {
			return "", false
		}
		l, lok := mysqlErrorExprText(x.Left)
		r, rok := mysqlErrorExprText(x.Right)
		return "(" + l + " " + op + " " + r + ")", lok && rok
	case *CastExpr:
		inner, ok := mysqlErrorExprText(x.Expr)
		typ := strings.ToLower(x.TypeName)
		if typ == "" {
			return "", false
		}
		return "cast(" + inner + " as " + typ + ")", ok
	case *FunctionCall:
		parts := make([]string, len(x.Args))
		for i, a := range x.Args {
			t, ok := mysqlErrorExprText(a)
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

// absOverflow is MySQL's 1690 for ABS of BIGINT's smallest value, which
// has no positive BIGINT (it became the double 9.223372036854776e18).
func absOverflow(fc *FunctionCall, args []interface{}) error {
	if !strings.EqualFold(fc.Name, "ABS") || len(args) != 1 || len(fc.Args) != 1 {
		return nil
	}
	if n, ok := args[0].(int64); !ok || n != math.MinInt64 {
		return nil
	}
	text, ok := mysqlErrorExprText(fc.Args[0])
	if !ok {
		text = "-(9223372036854775808)"
	}
	return fmt.Errorf("BIGINT value is out of range in 'abs(%s)'", text)
}
