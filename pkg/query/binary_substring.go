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
	Value    string // the bytes, as MySQL writes them ('a\xE9')
	From, To string // the character sets; binary and utf8mb4 when empty
}

func (e *StringConversionError) Error() string {
	from, to := e.From, e.To
	if from == "" {
		from = "binary"
	}
	if to == "" {
		to = "utf8mb4"
	}
	return fmt.Sprintf("Cannot convert string '%s' from %s to %s", e.Value, from, to) //nolint:staticcheck // MySQL's message (3854)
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
	case "NULLIF":
		if len(exprs) == 2 && len(args) == 2 {
			return binaryLiteralConversionError(ev, exprs[0], exprs[1], args[0], args[1])
		}
		return nil
	case "CONCAT", "CONCAT_WS":
		return concatLiteralConversionError(ev, exprs, args)
	case "EXPORT_SET":
		// The on, off and separator strings aggregate like CONCAT's:
		// EXPORT_SET(1, CAST('a' AS CHAR), 0xFF) converts 0xFF (3854).
		if len(exprs) >= 3 && len(exprs) == len(args) {
			n := min(len(exprs), 4)
			return concatLiteralConversionError(ev, exprs[1:n], args[1:n])
		}
		return nil
	case "MAKE_SET", "ELT":
		// The strings aggregate like CONCAT's: MAKE_SET(5, 0x61FF62,
		// CAST(-2 AS CHAR(2))) converts the binary string (3854).
		if len(exprs) >= 2 && len(exprs) == len(args) {
			return concatLiteralConversionError(ev, exprs[1:], args[1:])
		}
		return nil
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
	if err := convertedLiteralError(exprs[hayIdx], exprs, needles); err != nil {
		return err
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

// conversionErrorText writes s as MySQL's 3854 does (convert_to_printable
// of six bytes): ASCII from 0x20 to 0x7F as is, other bytes as \xHH, and
// "..." when more follow.
func conversionErrorText(s string) string {
	var b strings.Builder
	for i := 0; i < len(s) && i < 6; i++ {
		if c := s[i]; c >= 0x20 && c <= 0x7f {
			b.WriteByte(c)
		} else {
			fmt.Fprintf(&b, "\\x%02X", c)
		}
	}
	if len(s) > 6 {
		b.WriteString("...") // convert_to_printable reads six bytes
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

// binaryLiteralConversionError is MySQL's 3854 for a comparison or NULLIF
// of text whose collation wins over a literal's (a character column, CAST
// AS CHAR) with a binary literal (0xE282, _binary '...') whose bytes are
// no UTF-8: MySQL converts the literal to the text's character set
// (s = 0xE282 fails, 'a' = 0xE282 compares bytes, as two literals do, and
// so does a binary column next to text); nil otherwise.
func binaryLiteralConversionError(ev Evaluator, a, b Expression, av, bv interface{}) error {
	if err := literalConvertedTo(ev, a, b, bv); err != nil {
		return err
	}
	return literalConvertedTo(ev, b, a, av)
}

// concatLiteralConversionError is binaryLiteralConversionError for
// CONCAT/CONCAT_WS: a binary literal argument next to a winning text
// argument (CONCAT(s, 0xE282) fails, CONCAT('a', 0xE282) is binary).
func concatLiteralConversionError(ev Evaluator, exprs []Expression, args []interface{}) error {
	if len(exprs) != len(args) {
		return nil
	}
	text := -1
	for i, e := range exprs {
		if winningText(ev, e) {
			text = i
			break
		}
	}
	if text < 0 {
		return nil
	}
	for i, e := range exprs {
		if err := literalConvertedTo(ev, exprs[text], e, args[i]); err != nil {
			return err
		}
	}
	return nil
}

func literalConvertedTo(ev Evaluator, textExpr, litExpr Expression, litVal interface{}) error {
	if !coercibleBinary(ev, litExpr) {
		return nil
	}
	var s string
	switch x := litVal.(type) {
	case string:
		s = x
	case []byte:
		s = string(x)
	default:
		return nil
	}
	if utf8.ValidString(s) || !winningText(ev, textExpr) {
		return nil
	}
	if name, ok := reportedCollation(ev, textExpr); ok {
		if cs, _, _ := strings.Cut(name, "_"); !multiByteCharsets[cs] {
			// An 8-bit character set takes any bytes: CONVERT(x USING
			// latin1) >= X'E282' compares, as MySQL's
			// my_well_formed_len_8bit accepts them.
			return nil
		}
	}
	return &StringConversionError{Value: conversionErrorText(s)}
}

// multiByteCharsets are MySQL's character sets whose byte sequences can
// be malformed; the others are 8-bit.
var multiByteCharsets = map[string]bool{
	"utf8mb4": true, "utf8mb3": true, "utf8": true, "ucs2": true, "utf16": true, "utf16le": true,
	"utf32": true, "big5": true, "sjis": true, "cp932": true, "gbk": true, "gb2312": true,
	"gb18030": true, "euckr": true, "ujis": true, "eucjpms": true,
}

// winningText reports e, text whose collation a literal yields to: a
// character column or CAST AS CHAR, or a collation-keeping function of
// one (CONCAT(CAST('a' AS CHAR), 'b')), not a binary string.
func winningText(ev Evaluator, e Expression) bool {
	if be, ok := ev.(BinaryStringEvaluator); ok && be.IsBinaryString(e) {
		return false
	}
	if IsCharCast(e) {
		return true
	}
	if ce, ok := ev.(CharacterColumnEvaluator); ok && ce.IsCharacterColumn(e) {
		return true
	}
	it, ok := ev.(ImplicitTextEvaluator)
	return ok && it.ImplicitText(e)
}

// ImplicitTextEvaluator reports text of implicit derivation: a character
// column, CAST AS CHAR, or a collation-keeping function of one (the
// catalog's EvalContext).
type ImplicitTextEvaluator interface {
	ImplicitText(e Expression) bool
}

// binaryLiteralShape reports a hex or _binary literal: the cheap test
// IN, LIKE and BETWEEN make before binaryLiteralConversionError.
func binaryLiteralShape(e Expression) bool {
	lit, ok := e.(*StringLiteral)
	return ok && (lit.Hex || strings.EqualFold(lit.Introducer, "_binary"))
}

// coercibleBinary reports a binary string of coercible collation: a hex
// or _binary literal, or a function of constants giving a binary string
// (UNHEX('E282'), CONCAT(0xE2, 'b'), INSERT(0xE282, ...)); not CAST AS
// BINARY or BINARY x, whose binary collation is implicit or explicit.
func coercibleBinary(ev Evaluator, e Expression) bool {
	switch x := e.(type) {
	case *StringLiteral:
		return x.Hex || strings.EqualFold(x.Introducer, "_binary")
	case *FunctionCall:
		if strings.EqualFold(x.Name, CollateFunction) || !constantOperand(x) {
			return false
		}
		be, ok := ev.(BinaryStringEvaluator)
		return ok && be.IsBinaryString(x)
	}
	return false
}

// convertedLiteralError is the 3854 of a string literal converted to the
// character set of a CONVERT(x USING cs) subject that cannot hold it:
// REPLACE(CONVERT('abc' USING latin1), 'b', '💡') converts '💡' to latin1,
// as the literal is the weaker (coercible) argument.
func convertedLiteralError(hay Expression, exprs []Expression, needles []int) error {
	c, ok := hay.(*CastExpr)
	if !ok || c.Charset == "" || strings.EqualFold(c.Charset, "binary") || !IsCharCast(c) {
		return nil
	}
	cs := strings.ToLower(c.Charset)
	for _, i := range needles {
		if i >= len(exprs) {
			continue
		}
		sl, ok := exprs[i].(*StringLiteral)
		if !ok || sl.Hex || sl.Introducer != "" && !strings.EqualFold(sl.Introducer, "_utf8mb4") {
			continue
		}
		if !CharsetHolds(cs, sl.Value) {
			return &StringConversionError{Value: conversionErrorText(sl.Value), From: "utf8mb4", To: cs}
		}
	}
	return nil
}
