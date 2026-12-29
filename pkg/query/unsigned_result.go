package query

import (
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
)

// MySQL types integer + - * with an UNSIGNED operand as BIGINT UNSIGNED,
// so a negative result is error 1690: UPDATE t SET stock = stock - 1 of an
// UNSIGNED column at 0 fails instead of storing -1 (applications rely on
// it as a guard), and SELECT u - 1 of 0 fails too. The engine computed -1.

// UnsignedColumnEvaluator is implemented by evaluators that know which
// column references are UNSIGNED integer columns.
type UnsignedColumnEvaluator interface {
	ColumnIsUnsigned(table, column string) bool
}

// unsignedTyped reports whether e has an unsigned integer type: an
// UNSIGNED column, CAST(... AS UNSIGNED), or + - * over one.
func unsignedTyped(ev Evaluator, e Expression, depth int) bool {
	if depth > 32 {
		return false
	}
	switch x := e.(type) {
	case *Identifier:
		if ue, ok := ev.(UnsignedColumnEvaluator); ok {
			return ue.ColumnIsUnsigned("", x.Name)
		}
	case *QualifiedIdentifier:
		if ue, ok := ev.(UnsignedColumnEvaluator); ok {
			return ue.ColumnIsUnsigned(x.Table, x.Column)
		}
	case *CastExpr:
		return strings.Contains(strings.ToUpper(x.TypeName), "UNSIGNED")
	case *StringLiteral:
		return x.Hex && !x.Bit // a hex literal is BIGINT UNSIGNED: 0x41 - 66 is 1690 (b'1' - 2 is -1)
	case *NumberLiteral:
		// An integer literal past BIGINT is BIGINT UNSIGNED:
		// 9223372036854775808 DIV -1 is 1690.
		if x.Source == nil && x.Raw != "" && strings.Trim(x.Raw, "0123456789") == "" {
			u, err := strconv.ParseUint(x.Raw, 10, 64)
			return err == nil && u > math.MaxInt64
		}
		if x.Source != nil {
			// An aggregate's result substituted into its expression keeps
			// the aggregate's type: MIN(u) - 1 of an UNSIGNED u at 0 is 1690.
			return unsignedTyped(ev, x.Source, depth+1)
		}
	case *AliasExpr:
		return unsignedTyped(ev, x.Expr, depth+1)
	case *UnaryExpr:
		return x.Operator == TokenBitNot // ~x is BIGINT UNSIGNED
	case *BinaryExpr:
		switch x.Operator {
		case TokenPlus, TokenMinus, TokenStar:
			return unsignedTyped(ev, x.Left, depth+1) || unsignedTyped(ev, x.Right, depth+1)
		case TokenBitAnd, TokenBitOr, TokenBitXor, TokenShiftLeft, TokenShiftRight:
			return true // bit operators are BIGINT UNSIGNED: (1 & 1) - 2 is 1690
		}
	case *FunctionCall:
		if strings.EqualFold(x.Name, "INTDIV") && len(x.Args) == 2 {
			// a DIV b is unsigned when an operand is, whatever the other:
			// 0 - (0x41 DIV 2) is 1690.
			return unsignedTyped(ev, x.Args[0], depth+1) || unsignedTyped(ev, x.Args[1], depth+1)
		}
		if (strings.EqualFold(x.Name, "MIN") || strings.EqualFold(x.Name, "MAX") || strings.EqualFold(x.Name, "ANY_VALUE")) && len(x.Args) == 1 {
			return unsignedTyped(ev, x.Args[0], depth+1) // MIN/MAX/ANY_VALUE keep their argument's type
		}
		if strings.EqualFold(x.Name, "YEAR") {
			// YEAR(d) is a YEAR, unsigned in MySQL: YEAR(d) - 2025 is 1690;
			// EXTRACT(YEAR FROM d) - 3000 is -976.
			return len(x.Args) == 1 && !x.Extract
		}
		return unsignedFunctions[strings.ToUpper(x.Name)]
	}
	return false
}

// unsignedFunctions return an UNSIGNED integer in MySQL, so + - * with
// one going negative is 1690 (0 - CRC32('a')).
var unsignedFunctions = map[string]bool{
	"CRC32": true, "UUID_SHORT": true, "INET_ATON": true,
	"BIT_AND": true, "BIT_OR": true, "BIT_XOR": true,
}

// unsignedResultError is MySQL's 1690 for a negative integer result of
// e (+ - *) whose operands are integers and one is unsigned-typed; nil
// otherwise.
func unsignedResultError(ev Evaluator, e *BinaryExpr, left, right interface{}) error {
	if us, ok := ev.(UnsignedSubtractionEvaluator); ok && e.Operator == TokenMinus && us.NoUnsignedSubtraction() {
		return nil // sql_mode NO_UNSIGNED_SUBTRACTION: the difference is signed
	}
	switch e.Operator {
	case TokenPlus, TokenMinus, TokenStar:
	default:
		return nil
	}
	if b, isBool := left.(bool); isBool {
		left = boolInt(b) // a comparison is an integer: (0 << 0) - (1 >= 0)
	}
	if b, isBool := right.(bool); isBool {
		right = boolInt(b)
	}
	if !integerValue(left) || !integerValue(right) {
		return nil
	}
	if !unsignedTyped(ev, e.Left, 0) && !unsignedTyped(ev, e.Right, 0) {
		return nil
	}
	op := map[TokenType]string{TokenPlus: "+", TokenMinus: "-", TokenStar: "*"}[e.Operator]
	return fmt.Errorf("BIGINT UNSIGNED value is out of range in '(%s %s %s)'", operandText(ev, e.Left, left), op, operandText(ev, e.Right, right))
}

// unsignedTypedArithmetic computes integer + - * whose result passes
// BIGINT while an operand is unsigned-typed: MySQL's result is BIGINT
// UNSIGNED, so 9223372036854775807 + 0x41 is 9223372036854775872, and
// only a result past 2^64-1 is 1690. ok is false for every other case.
func unsignedTypedArithmetic(ev Evaluator, e *BinaryExpr, left, right interface{}) (interface{}, bool, error) {
	var r big.Int
	a, aok := left.(int64)
	b, bok := right.(int64)
	if !aok || !bok {
		return unsignedValueOverflow(ev, e, left, right)
	}
	x, y := big.NewInt(a), big.NewInt(b)
	switch e.Operator {
	case TokenPlus:
		r.Add(x, y)
	case TokenMinus:
		if us, ok := ev.(UnsignedSubtractionEvaluator); ok && us.NoUnsignedSubtraction() {
			return nil, false, nil
		}
		r.Sub(x, y)
	case TokenStar:
		r.Mul(x, y)
	default:
		return nil, false, nil
	}
	if r.IsInt64() || !unsignedTyped(ev, e.Left, 0) && !unsignedTyped(ev, e.Right, 0) {
		return nil, false, nil
	}
	if r.Sign() > 0 && r.IsUint64() {
		return r.Uint64(), true, nil
	}
	op := map[TokenType]string{TokenPlus: "+", TokenMinus: "-", TokenStar: "*"}[e.Operator]
	return nil, true, fmt.Errorf("BIGINT UNSIGNED value is out of range in '(%s %s %s)'", operandText(ev, e.Left, left), op, operandText(ev, e.Right, right))
}

// unsignedValueOverflow is the 1690 of integer + - * with a BIGINT
// UNSIGNED value past BIGINT whose result leaves 0..2^64-1, worded with
// the operands as written (MySQL's '(~(0) + 1)'); ok is false otherwise,
// the evaluator then computes the result.
func unsignedValueOverflow(ev Evaluator, e *BinaryExpr, left, right interface{}) (interface{}, bool, error) {
	toBig := func(v interface{}) (*big.Int, bool) {
		switch x := v.(type) {
		case int64:
			return big.NewInt(x), true
		case uint64:
			return new(big.Int).SetUint64(x), true
		}
		return nil, false
	}
	ua, aBig := left.(uint64)
	ub, bBig := right.(uint64)
	if !(aBig && ua > math.MaxInt64) && !(bBig && ub > math.MaxInt64) {
		return nil, false, nil
	}
	x, xok := toBig(left)
	y, yok := toBig(right)
	if !xok || !yok {
		return nil, false, nil
	}
	r := new(big.Int)
	switch e.Operator {
	case TokenPlus:
		r.Add(x, y)
	case TokenMinus:
		r.Sub(x, y)
	case TokenStar:
		r.Mul(x, y)
	default:
		return nil, false, nil
	}
	if r.Sign() >= 0 && r.IsUint64() {
		return nil, false, nil
	}
	op := map[TokenType]string{TokenPlus: "+", TokenMinus: "-", TokenStar: "*"}[e.Operator]
	return nil, true, fmt.Errorf("BIGINT UNSIGNED value is out of range in '(%s %s %s)'", operandText(ev, e.Left, left), op, operandText(ev, e.Right, right))
}

// unsignedDivError is MySQL's 1690 for a DIV of integers whose quotient
// is negative while an operand is unsigned-typed: CAST(1 AS UNSIGNED)
// DIV -1 and 0x41 DIV -1 fail, 5 DIV CAST(1 AS UNSIGNED) does not.
func unsignedDivError(ev Evaluator, e *FunctionCall, args []interface{}) error {
	if !strings.EqualFold(e.Name, "INTDIV") || len(e.Args) != 2 || len(args) != 2 {
		return nil
	}
	if !unsignedTyped(ev, e.Args[0], 0) && !unsignedTyped(ev, e.Args[1], 0) {
		return nil
	}
	if !integerValue(args[0]) || !integerValue(args[1]) {
		// A DECIMAL, DOUBLE or string operand: the quotient's sign
		// decides too (0x41 DIV '-3.5e1' and 0x41 DIV -0.5 are 1690).
		a, aok := divOperandFloat(args[0])
		b, bok := divOperandFloat(args[1])
		if !aok || !bok || b == 0 || math.Trunc(a/b) > -1 {
			return nil
		}
		return fmt.Errorf("BIGINT UNSIGNED value is out of range in '(%s DIV %s)'", operandText(ev, e.Args[0], args[0]), operandText(ev, e.Args[1], args[1]))
	}
	a, aSigned := args[0].(int64)
	b, bSigned := args[1].(int64)
	if _, big := args[0].(uint64); big && bSigned && b < 0 {
		aSigned, a, b = true, 1, -1 // past BIGINT DIV a negative: negative
	}
	if !aSigned || !bSigned || b == 0 || (a < 0) == (b < 0) || a/b == 0 {
		return nil // a uint64 divisor is past BIGINT, so the quotient is 0; a zero quotient fits
	}
	return fmt.Errorf("BIGINT UNSIGNED value is out of range in '(%s DIV %s)'", operandText(ev, e.Args[0], args[0]), operandText(ev, e.Args[1], args[1]))
}

// divOperandFloat reads a DIV operand as a number: text by its leading
// number.
func divOperandFloat(v interface{}) (float64, bool) {
	switch x := v.(type) {
	case int64:
		return float64(x), true
	case uint64:
		return float64(x), true
	case float64:
		return x, !math.IsNaN(x)
	case Decimal:
		f, err := strconv.ParseFloat(string(x), 64)
		return f, err == nil
	}
	if s, ok := stringArgument(v); ok {
		return leadingDouble(s), true
	}
	return 0, false
}

func integerValue(v interface{}) bool {
	switch v.(type) {
	case int64, int, uint64:
		return true
	}
	return false
}

// operandText writes an operand of the 1690 message as MySQL does: a
// column by its quoted name, anything else by its value.
func operandText(ev Evaluator, e Expression, v interface{}) string {
	if text, ok := errorExprText(ev, e); ok {
		return text // cast(0 as unsigned), not its value 0
	}
	return fmt.Sprint(v)
}

// UnsignedSubtractionEvaluator reports sql_mode NO_UNSIGNED_SUBTRACTION,
// under which a subtraction with an UNSIGNED operand is signed.
type UnsignedSubtractionEvaluator interface {
	NoUnsignedSubtraction() bool
}

// boolInt is a truth value as MySQL's integer 1 or 0.
func boolInt(b bool) int64 {
	if b {
		return 1
	}
	return 0
}
