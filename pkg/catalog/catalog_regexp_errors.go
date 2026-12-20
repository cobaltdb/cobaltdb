package catalog

import (
	"errors"
	"fmt"
	"strings"
)

// MySQL's errors for regular expressions (ICU's, 3685-3699 and 3887),
// worded as MySQL sends them; the protocol maps them back to their codes
// by message (mysqlRegexpErrorCode).

var (
	errRegexpIllegalArgument = errors.New("Illegal argument to a regular expression.")                                                  //nolint:staticcheck // MySQL's message (3685)
	errRegexpIndexOutOfBound = errors.New("Index out of bounds in regular expression search.")                                          //nolint:staticcheck // MySQL's message (3686)
	errRegexpBadEscape       = errors.New("Unrecognized escape sequence in regular expression.")                                        //nolint:staticcheck // MySQL's message (3689)
	errRegexpUnimplemented   = errors.New("The regular expression contains a feature that is not implemented in this library version.") //nolint:staticcheck // MySQL's message (3690)
	errRegexpMismatchedParen = errors.New("Mismatched parenthesis in regular expression.")                                              //nolint:staticcheck // MySQL's message (3691)
	errRegexpBadInterval     = errors.New("Incorrect description of a {min,max} interval.")                                             //nolint:staticcheck // MySQL's message (3692)
	errRegexpMaxLessThanMin  = errors.New("The maximum is less than the minumum in a {min,max} interval.")                              //nolint:staticcheck,misspell // MySQL's message (3693), its spelling
	errRegexpBadBackRef      = errors.New("Invalid back-reference in regular expression.")                                              //nolint:staticcheck // MySQL's message (3694)
	errRegexpLookBehind      = errors.New("The look-behind assertion exceeds the limit in regular expression.")                         //nolint:staticcheck // MySQL's message (3695)
	errRegexpMissingBracket  = errors.New("The regular expression contains an unclosed bracket expression.")                            //nolint:staticcheck // MySQL's message (3696)
	errRegexpInvalidRange    = errors.New("The regular expression contains an [x-y] character range where x comes after y.")            //nolint:staticcheck // MySQL's message (3697)
	errRegexpBadGroupName    = errors.New("A capture group has an invalid name.")                                                       //nolint:staticcheck // MySQL's message (3887)
)

// errRegexpArguments is MySQL's 1210 for a function's bad match_type or
// return_option.
func errRegexpArguments(fn, detail string) error {
	if detail != "" {
		return fmt.Errorf("Incorrect arguments to %s: %s", strings.ToLower(fn), detail) //nolint:staticcheck // MySQL's message (1210)
	}
	return fmt.Errorf("Incorrect arguments to %s", strings.ToLower(fn)) //nolint:staticcheck // MySQL's message (1210)
}

// errRegexpParameters is MySQL's 1583 for a position before the subject.
func errRegexpParameters(fn string) error {
	return fmt.Errorf("Incorrect parameters in the call to native function '%s'", strings.ToLower(fn)) //nolint:staticcheck // MySQL's message (1583)
}
