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
// (foldedLocate), is no UTF-8; nil otherwise.
func binarySubstringError(name string, exprs []Expression, args []interface{}, ev Evaluator) error {
	var hayIdx, needleIdx int
	switch strings.ToUpper(name) {
	case "INSTR":
		hayIdx, needleIdx = 0, 1
	case "LOCATE", "POSITION":
		hayIdx, needleIdx = 1, 0
	default:
		return nil
	}
	if len(exprs) < 2 || len(exprs) != len(args) {
		return nil
	}
	be, ok := ev.(BinaryStringEvaluator)
	if !ok || !be.IsBinaryString(exprs[needleIdx]) || be.IsBinaryString(exprs[hayIdx]) || args[hayIdx] == nil {
		return nil
	}
	var s string
	switch x := args[needleIdx].(type) {
	case string:
		s = x
	case []byte:
		s = string(x)
	default:
		return nil
	}
	if utf8.ValidString(s) {
		return nil
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if c := s[i]; c >= 0x20 && c < 0x7f {
			b.WriteByte(c)
		} else {
			fmt.Fprintf(&b, "\\x%02X", c)
		}
	}
	return &StringConversionError{Value: b.String()}
}
