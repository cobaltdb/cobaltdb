package query

import (
	"fmt"
	"strings"
)

// RegexpCharsetEvaluator is implemented by evaluators that know whether
// a regular expression function's operand is a binary string or a
// character string, and its collation (the catalog's EvalContext).
type RegexpCharsetEvaluator interface {
	// RegexpOperandCharset is "binary" with binary true for a binary
	// string operand, a character string's collation otherwise; known is
	// false when the syntax does not tell (numbers, temporal values,
	// expressions it does not type).
	RegexpOperandCharset(e Expression) (name string, binary, known bool)
}

// CharsetMismatchError is MySQL's 3995 (ER_CHARACTER_SET_MISMATCH): a
// regular expression function given a binary string and a character
// string (0x41 REGEXP 'a'), which ICU cannot match one against the
// other.
type CharsetMismatchError struct {
	Left, Right, Function string
}

func (e *CharsetMismatchError) Error() string {
	return fmt.Sprintf("Character set '%s' cannot be used in conjunction with '%s' in call to %s.", e.Left, e.Right, e.Function)
}

// regexpCharsetMismatch is the 3995 error for a regular expression
// function (REGEXP and RLIKE are REGEXP_LIKE) whose subject and pattern
// are a binary and a character string, as MySQL refuses them; nil
// otherwise.
func regexpCharsetMismatch(name string, exprs []Expression, ev Evaluator) error {
	if _, ok := regexpMatchTypeArg[strings.ToUpper(name)]; !ok || len(exprs) < 2 {
		return nil
	}
	re, ok := ev.(RegexpCharsetEvaluator)
	if !ok {
		return nil
	}
	left, lbin, lknown := re.RegexpOperandCharset(exprs[0])
	right, rbin, rknown := re.RegexpOperandCharset(exprs[1])
	if !lknown || !rknown || lbin == rbin {
		return nil
	}
	return &CharsetMismatchError{Left: left, Right: right, Function: strings.ToLower(name)}
}
