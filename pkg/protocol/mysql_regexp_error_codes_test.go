package protocol

import (
	"errors"
	"testing"
)

// The ICU errors MySQL sends for bad regular expressions keep their codes
// (they were 1105).
func TestRegexpErrorCodes(t *testing.T) {
	for msg, want := range map[string]uint16{
		"Illegal argument to a regular expression.":                                                  3685,
		"Index out of bounds in regular expression search.":                                          3686,
		"Syntax error in regular expression on line 1, character 3.":                                 3688,
		"Unrecognized escape sequence in regular expression.":                                        3689,
		"The regular expression contains a feature that is not implemented in this library version.": 3690,
		"Mismatched parenthesis in regular expression.":                                              3691,
		"Incorrect description of a {min,max} interval.":                                             3692,
		"The maximum is less than the minumum in a {min,max} interval.":                              3693, //nolint:misspell // MySQL's spelling
		"Invalid back-reference in regular expression.":                                              3694,
		"The look-behind assertion exceeds the limit in regular expression.":                         3695,
		"The regular expression contains an unclosed bracket expression.":                            3696,
		"The regular expression contains an [x-y] character range where x comes after y.":            3697,
		"Overflow in the regular expression backtrack stack.":                                        3698,
		"Timeout exceeded in regular expression match.":                                              3699,
		"A capture group has an invalid name.":                                                       3887,
		"Incorrect parameters in the call to native function 'regexp_substr'":                        1583,
		"Incorrect arguments to regexp_like":                                                         1210,
		"Incorrect arguments to regexp_instr: return_option must be 1 or 0.":                         1210,
	} {
		if got := mysqlErrorCode(errors.New(msg)); got != want {
			t.Errorf("%q: %d, want %d", msg, got, want)
		}
	}
}
