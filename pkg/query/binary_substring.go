package query

import (
	"fmt"
	"strings"
	"unicode/utf8"
)

// StringConversionError is MySQL's 3854 (ER_CANNOT_CONVERT_STRING): a
// binary string that must become text holds bytes that are no UTF-8,
// as LOCATE(0xE9, 'xé') converts its binary substring to the string's
// character set.
type StringConversionError struct {
	Value string // the bytes, as MySQL writes them ('a\xE9')
}

func (e *StringConversionError) Error() string {
	return fmt.Sprintf("Cannot convert string '%s' from binary to utf8mb4", e.Value) //nolint:staticcheck // MySQL's message (3854)
}

// binarySubstringError is the error of INSTR, LOCATE or POSITION whose
// binary substring, converted to the searched text's character set
// (foldedLocate), is no UTF-8, and of REPLACE, SUBSTRING_INDEX,
// LPAD/RPAD, INSERT and TRIM whose binary argument next to a text subject
// is (REPLACE('abc', 0xFF, 'x') is 3854 in MySQL 8.4; CONCAT keeps a
// binary result instead); nil otherwise.
func binarySubstringError(name string, exprs []Expression, args []interface{}, ev Evaluator) error {
	var hayIdx int
	var needles []int
	nullStops := 0 // leading arguments whose NULL comes before the conversion
	switch strings.ToUpper(name) {
	case "FIELD":
		return fieldConversionError(exprs, args, ev)
	case "INSTR":
		hayIdx, needles = 0, []int{1}
	case "LOCATE", "POSITION":
		hayIdx, needles = 1, []int{0}
	case "REPLACE":
		// MySQL reads the subject and the search string, then converts:
		// REPLACE('12', 0xFF, NULL) is 3854, REPLACE('12', NULL, 0xFF) NULL.
		hayIdx, needles, nullStops = 0, []int{1, 2}, 2
	case "SUBSTRING_INDEX":
		hayIdx, needles, nullStops = 0, []int{1}, 3
	case "LPAD", "RPAD":
		hayIdx, needles = 0, []int{2}
	case "INSERT":
		hayIdx, needles = 0, []int{3}
	case "MYSQL_TRIM":
		hayIdx, needles = 0, []int{1}
	case "QUOTE":
		// QUOTE converts a binary argument to the connection's character
		// set: QUOTE(0xFF) is 3854.
		hayIdx, needles = -1, []int{0}
	default:
		return nil
	}
	if hayIdx < 0 {
		be, ok := ev.(BinaryStringEvaluator)
		if !ok || len(exprs) != 1 || len(args) != 1 || !be.IsBinaryString(exprs[0]) {
			return nil
		}
		if s, ok := args[0].(string); ok && !utf8.ValidString(s) {
			return &StringConversionError{Value: conversionErrorText(s)}
		}
		return nil
	}
	if len(exprs) != len(args) || hayIdx >= len(exprs) {
		return nil
	}
	be, ok := ev.(BinaryStringEvaluator)
	if !ok || be.IsBinaryString(exprs[hayIdx]) || args[hayIdx] == nil {
		return nil
	}
	for i := 0; i < nullStops && i < len(args); i++ {
		if args[i] == nil {
			return nil
		}
	}
	for _, needleIdx := range needles {
		if needleIdx >= len(exprs) || !be.IsBinaryString(exprs[needleIdx]) {
			continue
		}
		var s string
		switch x := args[needleIdx].(type) {
		case string:
			s = x
		case []byte:
			s = string(x)
		default:
			continue
		}
		if !utf8.ValidString(s) {
			return &StringConversionError{Value: conversionErrorText(s)}
		}
	}
	return nil
}

// fieldConversionError is the 3854 of FIELD whose first argument is
// text and a binary argument it is compared with, converted to the
// text's character set, is no UTF-8: FIELD('a', 0xFF) fails while
// FIELD('a', 'a', 0xFF) stops at its match, FIELD(0xFF, 'a') compares
// bytes and a number argument makes FIELD compare doubles.
func fieldConversionError(exprs []Expression, args []interface{}, ev Evaluator) error {
	be, ok := ev.(BinaryStringEvaluator)
	if !ok || len(exprs) != len(args) || len(args) < 2 || args[0] == nil || be.IsBinaryString(exprs[0]) {
		return nil
	}
	for _, a := range args {
		if a != nil && !isTextValue(a) && !isBytes(a) {
			return nil
		}
	}
	needle := binaryBitBytes(args[0])
	f := comparisonFold(ev, exprs[0], exprs[1])
	for i := 1; i < len(args); i++ {
		if args[i] == nil {
			continue
		}
		s := binaryBitBytes(args[i])
		if be.IsBinaryString(exprs[i]) && !utf8.ValidString(s) {
			return &StringConversionError{Value: conversionErrorText(s)}
		}
		if s == needle || f != nil && f.Fold(s) == f.Fold(needle) {
			return nil
		}
	}
	return nil
}

// conversionErrorText writes s as MySQL's 3854 does: printable ASCII as
// is, other bytes as \xHH.
func conversionErrorText(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if c := s[i]; c >= 0x20 && c < 0x7f {
			b.WriteByte(c)
		} else {
			fmt.Fprintf(&b, "\\x%02X", c)
		}
	}
	return b.String()
}

// binaryOrd is ORD of a binary string: its first byte, as MySQL counts a
// binary string's characters (ORD(0xC3A7) is 195, not the 'ç' code
// 50087).
func binaryOrd(name string, exprs []Expression, args []interface{}, ev Evaluator) (interface{}, bool) {
	if !strings.EqualFold(name, "ORD") || len(exprs) != 1 || len(args) != 1 {
		return nil, false
	}
	be, ok := ev.(BinaryStringEvaluator)
	if !ok || !be.IsBinaryString(exprs[0]) {
		return nil, false
	}
	var s string
	switch x := args[0].(type) {
	case string:
		s = x
	case []byte:
		s = string(x)
	default:
		return nil, false
	}
	if s == "" {
		return int64(0), true
	}
	return int64(s[0]), true
}
