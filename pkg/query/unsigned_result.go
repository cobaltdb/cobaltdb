package query

import (
	"fmt"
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
	case *BinaryExpr:
		switch x.Operator {
		case TokenPlus, TokenMinus, TokenStar:
			return unsignedTyped(ev, x.Left, depth+1) || unsignedTyped(ev, x.Right, depth+1)
		}
	}
	return false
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
	if !integerValue(left) || !integerValue(right) {
		return nil
	}
	if !unsignedTyped(ev, e.Left, 0) && !unsignedTyped(ev, e.Right, 0) {
		return nil
	}
	op := map[TokenType]string{TokenPlus: "+", TokenMinus: "-", TokenStar: "*"}[e.Operator]
	return fmt.Errorf("BIGINT UNSIGNED value is out of range in '(%s %s %s)'", operandText(e.Left, left), op, operandText(e.Right, right))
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
func operandText(e Expression, v interface{}) string {
	if text, ok := mysqlErrorExprText(e); ok {
		return text // cast(0 as unsigned), not its value 0
	}
	return fmt.Sprint(v)
}

// UnsignedSubtractionEvaluator reports sql_mode NO_UNSIGNED_SUBTRACTION,
// under which a subtraction with an UNSIGNED operand is signed.
type UnsignedSubtractionEvaluator interface {
	NoUnsignedSubtraction() bool
}
