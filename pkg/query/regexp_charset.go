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
// are a binary and a character string, or REGEXP_REPLACE whose
// replacement is one and the subject and pattern (a number or NULL takes
// the other's) the other, as MySQL refuses them; nil otherwise.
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
	if lknown && rknown && lbin != rbin {
		return &CharsetMismatchError{Left: left, Right: right, Function: strings.ToLower(name)}
	}
	if strings.EqualFold(name, "REGEXP_REPLACE") && len(exprs) >= 3 {
		if !lknown {
			left, lbin, lknown = right, rbin, rknown
		}
		repl, pbin, pknown := re.RegexpOperandCharset(exprs[2])
		if lknown && pknown && lbin != pbin {
			// REGEXP_REPLACE('abc', 'b', 0x78)
			return &CharsetMismatchError{Left: left, Right: repl, Function: strings.ToLower(name)}
		}
	}
	return nil
}

// regexpPatternOfNullSubject compiles the pattern of a regular expression
// function whose subject is NULL, as MySQL compiles it before reading the
// subject: an empty pattern is 3685 and NULL REGEXP '(' 3691, not NULL.
func regexpPatternOfNullSubject(name string, args []interface{}, ev Evaluator) error {
	pos, ok := regexpMatchTypeArg[strings.ToUpper(name)]
	if !ok || len(args) < 2 || args[0] != nil || args[1] == nil {
		return nil
	}
	probe := []interface{}{"", args[1]}
	if strings.EqualFold(name, "REGEXP_LIKE") && pos < len(args) && args[pos] != nil {
		probe = append(probe, args[pos])
	}
	_, err := ev.EvalFunctionCall("REGEXP_LIKE", probe, false)
	return err
}

// RegexpCharsetMismatch is regexpCharsetMismatch for callers checking a
// statement before it runs (MySQL resolves every call, also one a CASE or
// MAKE_SET never evaluates).
func RegexpCharsetMismatch(name string, exprs []Expression, ev Evaluator) error {
	return regexpCharsetMismatch(name, exprs, ev)
}
