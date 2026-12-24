package catalog

import (
	"math"
	"regexp"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// MySQL converts a string operand of arithmetic to the number at its start:
// '12abc' + 1 is 13, 'abc' + 0 is 0, ' 7' + 1 is 8 (with a warning). The
// engine failed with "cannot add non-numeric values". A date-shaped
// string counts by its leading number too ('2024-01-31' + 0 is 2024): a
// DATE/DATETIME/TIME column (or temporal function) reaches arithmetic as
// its number already (TemporalNumber: YYYYMMDD...), as do the numeric
// aggregates of such columns (enumAggregatesAsNumbers).

var numericPrefixRe = regexp.MustCompile(`^[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?`)

// arithmeticOperand returns v, or for a string that is not a number its
// leading number (0 when there is none).
func arithmeticOperand(v interface{}) interface{} {
	return numericOperand(v, true)
}

// quietArithmeticOperand is arithmeticOperand without the warning, for
// lookups and checks that are not the statement's own conversion.
func quietArithmeticOperand(v interface{}) interface{} {
	return numericOperand(v, false)
}

func numericOperand(v interface{}, warn bool) interface{} {
	if b, ok := v.(bool); ok {
		// TRUE/FALSE, predicate results and JSON true/false
		// (j->'$.flag' + 0) are the integers 1/0: integer arithmetic
		// (-1 * FALSE is BIGINT 0, not the DOUBLE -0).
		return boolInt(b)
	}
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
	written := s
	s = strings.TrimLeft(s, " \t\n\r")
	prefix := numericPrefixRe.FindString(s)
	if _, isJSON := v.(query.JSONText); warn && !isJSON && len(strings.TrimRight(s[len(prefix):], " \t\n\r")) > 0 {
		// MySQL's 1292 for a string that is not wholly a number.
		noteConversion(errTruncatedValue("DOUBLE", written))
	}
	if prefix == "" {
		return int64(0)
	}
	if !strings.ContainsAny(prefix, ".eE") {
		if n, err := strconv.ParseInt(prefix, 10, 64); err == nil {
			if n == 0 && strings.HasPrefix(prefix, "-") {
				// MySQL reads text as a DOUBLE: '-00:00:04' is -0.
				return math.Copysign(0, -1)
			}
			return n
		}
	}
	f, err := query.ParseDouble(prefix)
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
	if f, err := query.ParseDouble(prefix); err == nil {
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
			if s, isStr := toString(b); isStr {
				b = integerComparand(a, s, b)
			}
		} else if isNumberValue(b) {
			if s, isStr := toString(a); isStr {
				a = integerComparand(b, s, a)
			}
		}
	}
	return compareValues(a, b)
}

// integerComparand is the string s (the value v) compared with the number
// n: its exact integer when n is an integer and s is one, as MySQL
// converts a constant compared with an integer column (BIGINT ids past
// 2^53 bound as strings: q = '10010000000000005' matched ...004 and ...006
// through doubles, though an index lookup of the same value did not);
// otherwise its leading number (arithmeticOperand).
func integerComparand(n interface{}, s string, v interface{}) interface{} {
	switch n.(type) {
	case int64, int, int32, uint64, uint32:
		t := strings.TrimSpace(s)
		if i, err := strconv.ParseInt(t, 10, 64); err == nil {
			return i
		}
		if u, err := strconv.ParseUint(t, 10, 64); err == nil {
			return u
		}
	}
	return arithmeticOperand(v)
}
