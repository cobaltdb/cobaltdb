package catalog

import (
	"errors"
	"fmt"
	"regexp"
	"regexp/syntax"
	"strconv"
	"strings"
)

// MySQL compiles regular expressions with ICU and reports a bad pattern
// with ICU's error (3685-3697, 3887): "Mismatched parenthesis in regular
// expression.". CobaltDB compiles with Go's regexp; mysqlRegexpError
// words Go's syntax errors as the ICU errors MySQL sends for the same
// patterns (they were 1105 "invalid regex pattern: error parsing
// regexp: ..."), and icuPatternCheck refuses what ICU refuses but Go
// accepts: an empty pattern and a '{' that does not start an interval.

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

// regexpSyntaxError is ICU's 3688 at a 1-based character of the pattern.
func regexpSyntaxError(char int) error {
	return fmt.Errorf("Syntax error in regular expression on line 1, character %d.", char) //nolint:staticcheck // MySQL's message (3688)
}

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

// regexpFlagPrefix is the "(?flags)" the engine puts before a pattern for
// match types and collations.
var regexpFlagPrefix = regexp.MustCompile(`^\(\?[imsU-]*\)`)

// icuPatternCheck refuses a pattern ICU refuses but Go accepts.
func icuPatternCheck(pattern string) error {
	body := regexpFlagPrefix.ReplaceAllString(pattern, "")
	if body == "" {
		return errRegexpIllegalArgument
	}
	inClass := false
	for i := 0; i < len(body); i++ {
		switch c := body[i]; {
		case c == '\\':
			i++
			if i+1 < len(body) && body[i+1] == '{' {
				// \p{L}, \x{41}, \N{name}: the braces are the escape's.
				if end := strings.IndexByte(body[i+1:], '}'); end >= 0 {
					i += 1 + end
				}
			}
		case inClass:
			if c == ']' {
				inClass = false
			}
		case c == '[':
			inClass = true
			if i+1 < len(body) && body[i+1] == ']' {
				i++ // []...] holds a ]
			}
		case c == '{':
			// ICU reads every '{' outside a class as an interval.
			j := i + 1
			for j < len(body) && body[j] >= '0' && body[j] <= '9' {
				j++
			}
			if j == i+1 {
				if i == 0 {
					return regexpSyntaxError(1)
				}
				return errRegexpBadInterval
			}
			if j < len(body) && body[j] == ',' {
				j++
				for j < len(body) && body[j] >= '0' && body[j] <= '9' {
					j++
				}
			}
			if j >= len(body) || body[j] != '}' {
				return errRegexpBadInterval
			}
			if i == 0 {
				return regexpSyntaxError(1)
			}
			i = j
		}
	}
	return nil
}

// mysqlRegexpError words err, Go's error compiling pattern, as ICU's.
func mysqlRegexpError(pattern string, err error) error {
	var se *syntax.Error
	if !errors.As(err, &se) {
		return errRegexpIllegalArgument
	}
	prefix := len(regexpFlagPrefix.FindString(pattern))
	body := pattern[prefix:]
	switch se.Code {
	case syntax.ErrMissingParen, syntax.ErrUnexpectedParen:
		return errRegexpMismatchedParen
	case syntax.ErrMissingBracket:
		return errRegexpMissingBracket
	case syntax.ErrInvalidRepeatSize:
		if m := regexp.MustCompile(`^\{(\d+),(\d+)\}$`).FindStringSubmatch(se.Expr); m != nil {
			lo, _ := strconv.Atoi(m[1])
			hi, _ := strconv.Atoi(m[2])
			if hi < lo {
				return errRegexpMaxLessThanMin
			}
		}
		return errRegexpUnimplemented // a count past Go's 1000
	case syntax.ErrInvalidCharRange:
		if strings.HasPrefix(se.Expr, `\p`) || strings.HasPrefix(se.Expr, `\P`) {
			return errRegexpIllegalArgument // an unknown property
		}
		return errRegexpInvalidRange
	case syntax.ErrInvalidEscape, syntax.ErrTrailingBackslash:
		switch {
		case strings.HasPrefix(se.Expr, `\k`):
			return errRegexpBadGroupName
		case len(se.Expr) > 1 && se.Expr[1] >= '1' && se.Expr[1] <= '9':
			return errRegexpBadBackRef
		}
		return errRegexpBadEscape
	case syntax.ErrMissingRepeatArgument, syntax.ErrInvalidRepeatOp:
		at := len(body)
		if i := strings.Index(body, se.Expr); i >= 0 {
			at = i + len(se.Expr)
		}
		return regexpSyntaxError(at)
	case syntax.ErrInvalidPerlOp, syntax.ErrInvalidNamedCapture:
		if (strings.Contains(body, "(?<=") || strings.Contains(body, "(?<!")) && strings.ContainsAny(body, "*+") {
			return errRegexpLookBehind // unbounded, as ICU refuses it
		}
		return errRegexpUnimplemented // look-ahead and other ICU syntax
	}
	return errRegexpIllegalArgument
}
