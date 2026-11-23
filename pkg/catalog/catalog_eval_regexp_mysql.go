package catalog

import (
	"fmt"
	"unicode/utf8"
)

// MySQL's REGEXP_SUBSTR and REGEXP_INSTR. Positions and the returned index
// count characters, starting at 1. A match_type of 'i' makes the match
// case-insensitive, 'c' case-sensitive (the default here); 'm' and 'n' set
// the multi-line and dot-matches-newline flags.

func init() {
	scalarFunctionHandlers["REGEXP_SUBSTR"] = regexpSubstrHandler
	scalarFunctionHandlers["REGEXP_INSTR"] = regexpInstrHandler
}

// regexpMatchAt finds the occurrence-th match of pattern in s at or after
// character position pos. It returns the match's byte offsets in s, or
// ok=false when there is none.
func regexpMatchAt(fn, s, pattern string, pos, occurrence int64, matchType string) (start, end int, ok bool, err error) {
	flags := ""
	for _, c := range matchType {
		switch c {
		case 'i':
			flags += "i"
		case 'c':
			flags = ""
		case 'm':
			flags += "m"
		case 'n':
			flags += "s"
		case 'u':
		default:
			return 0, 0, false, errRegexpArguments(fn, "")
		}
	}
	if flags != "" {
		pattern = "(?" + flags + ")" + pattern
	}
	re, err := getCachedRegexp(pattern)
	if err != nil {
		return 0, 0, false, err
	}
	if pos < 1 && fn == "REGEXP_SUBSTR" {
		return 0, 0, false, errRegexpParameters(fn)
	}
	if pos < 1 || pos > int64(utf8.RuneCountInString(s))+1 {
		return 0, 0, false, errRegexpIndexOutOfBound
	}
	if occurrence < 1 {
		occurrence = 1
	}
	offset := 0
	for i := int64(1); i < pos; i++ {
		_, size := utf8.DecodeRuneInString(s[offset:])
		offset += size
	}
	matches := re.FindAllStringIndex(s[offset:], int(occurrence))
	if int64(len(matches)) < occurrence {
		return 0, 0, false, nil
	}
	m := matches[occurrence-1]
	return offset + m[0], offset + m[1], true, nil
}

// regexpArgs reads (expr, pattern, [pos, [occurrence, ...]]) and reports
// false when a used argument is NULL.
func regexpArgs(name string, args []interface{}, max int) (s, pattern string, ints []int64, matchType string, ok bool, err error) {
	if len(args) < 2 || len(args) > max {
		return "", "", nil, "", false, fmt.Errorf("incorrect parameter count in the call to native function '%s'", name)
	}
	for _, a := range args {
		if a == nil {
			return "", "", nil, "", false, nil
		}
	}
	s, pattern = ValueToStringKey(args[0]), ValueToStringKey(args[1])
	ints = []int64{1, 1, 0}
	for i := 2; i < len(args); i++ {
		if i == max-1 {
			matchType = ValueToStringKey(args[i])
			break
		}
		n, ok := toInt(args[i])
		if !ok {
			// A string is its number, as in MySQL's REGEXP_INSTR(s, p, '2').
			var f float64
			if f, ok = toFloat64(arithmeticOperand(args[i])); ok {
				n = int(f)
			}
		}
		if !ok {
			return "", "", nil, "", false, fmt.Errorf("%s: argument %d must be an integer", name, i+1)
		}
		ints[i-2] = int64(n)
	}
	return s, pattern, ints, matchType, true, nil
}

// REGEXP_SUBSTR(expr, pat[, pos[, occurrence[, match_type]]])
func regexpSubstrHandler(args []interface{}) (interface{}, error) {
	s, pattern, ints, matchType, ok, err := regexpArgs("REGEXP_SUBSTR", args, 5)
	if err != nil || !ok {
		return nil, err
	}
	start, end, found, err := regexpMatchAt("REGEXP_SUBSTR", s, pattern, ints[0], ints[1], matchType)
	if err != nil || !found {
		return nil, err
	}
	return s[start:end], nil
}

// REGEXP_INSTR(expr, pat[, pos[, occurrence[, return_option[, match_type]]]])
// returns the match's position, or the position after it when return_option
// is 1; 0 when there is no match.
func regexpInstrHandler(args []interface{}) (interface{}, error) {
	s, pattern, ints, matchType, ok, err := regexpArgs("REGEXP_INSTR", args, 6)
	if err != nil || !ok {
		return nil, err
	}
	if ints[2] != 0 && ints[2] != 1 {
		return nil, errRegexpArguments("REGEXP_INSTR", "return_option must be 1 or 0.")
	}
	start, end, found, err := regexpMatchAt("REGEXP_INSTR", s, pattern, ints[0], ints[1], matchType)
	if err != nil {
		return nil, err
	}
	if !found {
		return int64(0), nil
	}
	at := start
	if ints[2] == 1 {
		at = end
	}
	return int64(utf8.RuneCountInString(s[:at])) + 1, nil
}
