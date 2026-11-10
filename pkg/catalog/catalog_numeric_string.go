package catalog

import (
	"regexp"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// MySQL converts a string operand of arithmetic to the number at its start:
// '12abc' + 1 is 13, 'abc' + 0 is 0, ' 7' + 1 is 8 (with a warning). The
// engine failed with "cannot add non-numeric values". Strings shaped like
// dates and times keep failing: MySQL reads a DATE column as YYYYMMDD in a
// number context but a date string as its year, and a value cannot tell
// which it came from, so neither result would be reliable.

var numericPrefixRe = regexp.MustCompile(`^[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?`)

var temporalTextRe = regexp.MustCompile(`^-?[0-9]{1,4}-[0-9]{1,2}-[0-9]{1,2}|^-?[0-9]+:[0-9]{2}`)

// arithmeticOperand returns v, or for a string that is not a number its
// leading number (0 when there is none).
func arithmeticOperand(v interface{}) interface{} {
	if _, ok := toFloat64(v); ok {
		return v
	}
	var s string
	switch x := v.(type) {
	case string:
		s = x
	case []byte:
		s = string(x)
	case StringBox:
		s = x.String()
	case bool:
		// A JSON true/false (j->'$.flag' + 0) is 1/0, as in MySQL.
		return boolInt(x)
	case []interface{}, map[string]interface{}:
		// A JSON array or object in a number context is 0 (MySQL warns).
		return int64(0)
	case query.JSONText:
		// JSON null, arrays and objects from a JSON function: their text
		// has no leading number, so they count as 0.
		s = string(x)
	default:
		return v
	}
	s = strings.TrimLeft(s, " \t\n\r")
	if temporalTextRe.MatchString(s) {
		return v
	}
	prefix := numericPrefixRe.FindString(s)
	if prefix == "" {
		return int64(0)
	}
	if !strings.ContainsAny(prefix, ".eE") {
		if n, err := strconv.ParseInt(prefix, 10, 64); err == nil {
			return n
		}
	}
	f, err := strconv.ParseFloat(prefix, 64)
	if err != nil {
		return v
	}
	return f
}

// leadingNumberOperand is arithmeticOperand that also reads a date- or
// time-shaped string as its leading number ('2024-01-31' DIV 1 is 2024),
// for operators whose column operands were already converted to their
// temporal numbers (TemporalNumber).
func leadingNumberOperand(v interface{}) interface{} {
	v = arithmeticOperand(v)
	var s string
	switch x := v.(type) {
	case string:
		s = x
	case StringBox:
		s = x.String()
	default:
		return v
	}
	prefix := numericPrefixRe.FindString(strings.TrimLeft(s, " \t\n\r"))
	if prefix == "" {
		return int64(0)
	}
	if n, err := strconv.ParseInt(prefix, 10, 64); err == nil {
		return n
	}
	if f, err := strconv.ParseFloat(prefix, 64); err == nil {
		return f
	}
	return v
}

// Comparisons convert the same way: MySQL compares a number with a string
// as two doubles, so 0 = 'abc', 1 = '1abc' and 5 > '4x' are true. A
// string that was not a number was compared with the number's text
// ("0" vs "abc"), which made all three false. Only comparison operators,
// IN and BETWEEN use this (predicateCompare); sorting keeps
// compareValues, where values of one column share a type.

// isNumberValue reports whether v is a Go number or boolean.
func isNumberValue(v interface{}) bool {
	switch v.(type) {
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64, bool:
		return true
	}
	return false
}

// predicateCompare is compareValues with a non-numeric string compared
// with a number as its leading number (arithmeticOperand).
func predicateCompare(a, b interface{}) int {
	if a != nil && b != nil {
		if isNumberValue(a) {
			if _, isStr := toString(b); isStr {
				b = arithmeticOperand(b)
			}
		} else if isNumberValue(b) {
			if _, isStr := toString(a); isStr {
				a = arithmeticOperand(a)
			}
		}
	}
	return compareValues(a, b)
}
