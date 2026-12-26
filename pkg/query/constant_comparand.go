package query

// ConstantComparandEvaluator converts a constant string compared with a
// number once per statement: MySQL converts such a constant when it
// prepares the comparison (Arg_comparator's cached constant), so a
// string that is not wholly a number warns once ("Truncated incorrect
// DOUBLE value", or DECIMAL next to a DECIMAL-typed expression), not
// once per row. ok is false when s is a number or nothing is bound to
// collect the statement's conditions.
type ConstantComparandEvaluator interface {
	ConstantComparand(constExpr Expression, s string, numExpr Expression) (interface{}, bool)
}

// constantComparands applies ConstantComparand to a string literal or
// parameter compared with a number.
func constantComparands(ev Evaluator, leftExpr, rightExpr Expression, left, right interface{}) (interface{}, interface{}) {
	cc, ok := ev.(ConstantComparandEvaluator)
	if !ok {
		return left, right
	}
	if isNumberValue(left) {
		if s, isStr := right.(string); isStr && literalConstant(rightExpr) {
			if v, ok := cc.ConstantComparand(rightExpr, s, leftExpr); ok {
				right = v
			}
		}
	} else if isNumberValue(right) {
		if s, isStr := left.(string); isStr && literalConstant(leftExpr) {
			if v, ok := cc.ConstantComparand(leftExpr, s, rightExpr); ok {
				left = v
			}
		}
	}
	return left, right
}

func literalConstant(e Expression) bool {
	switch e.(type) {
	case *StringLiteral, *PlaceholderExpr:
		return true
	}
	return false
}
