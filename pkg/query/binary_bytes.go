package query

import (
	"fmt"
	"strings"
	"unicode/utf8"
)

// BinaryStringEvaluator is implemented by evaluators that know whether an
// expression is a binary string to MySQL (hex and _binary literals, CAST
// AS BINARY, BINARY/VARBINARY/BLOB columns, UNHEX and the other binary
// functions, string functions of one): the catalog's EvalContext.
type BinaryStringEvaluator interface {
	IsBinaryString(e Expression) bool
}

// byteWiseFunctions count characters, which in a binary string are its
// bytes: LEFT(UNHEX('C3A9C3A9'), 1) is 0xC3, CHAR_LENGTH(UNHEX('C3A9')) 2.
var byteWiseFunctions = map[string]bool{
	"CHAR_LENGTH": true, "CHARACTER_LENGTH": true, "LEFT": true, "RIGHT": true,
	"SUBSTRING": true, "SUBSTR": true, "MID": true, "REVERSE": true, "LPAD": true,
	"RPAD": true, "INSERT": true, "LOCATE": true, "INSTR": true, "POSITION": true,
	"SUBSTRING_INDEX": true,
}

// binaryByteArguments rewrites the text arguments of a character-counting
// function, one of whose arguments is a binary string, so that each byte
// is one character (U+0000-U+00FF), as MySQL works on a binary string's
// bytes (the other arguments are converted to binary). It reports whether
// it did; the result then goes back through bytesOfRunes.
func binaryByteArguments(name string, exprs []Expression, args []interface{}, ev Evaluator) bool {
	if !byteWiseFunctions[strings.ToUpper(name)] {
		return false
	}
	be, ok := ev.(BinaryStringEvaluator)
	if !ok {
		return false
	}
	// A binary argument makes the call binary (LOCATE('a', b) of a
	// VARBINARY b counts bytes), unless only literals and expressions are
	// binary next to a stronger text argument: a text column (LOCATE(0x61,
	// s) counts s's characters) or text beyond ASCII, to which MySQL
	// converts the binary string (LOCATE(UNHEX('61'), CONCAT('é',
	// 'a')) is 2).
	// Only comparisons (LOCATE, INSTR, POSITION) convert so; a string
	// result stays binary (LPAD(UNHEX('C3A9'), 3, 'é') pads a byte).
	upper := strings.ToUpper(name)
	comparison := upper == "LOCATE" || upper == "INSTR" || upper == "POSITION"
	binary, binaryColumn, textWins := false, false, false
	for i, x := range exprs {
		_, isColumn := x.(*Identifier)
		if _, qualified := x.(*QualifiedIdentifier); qualified {
			isColumn = true
		}
		if be.IsBinaryString(x) {
			binary = true
			binaryColumn = binaryColumn || isColumn
			continue
		}
		if isColumn {
			textWins = true
		} else if comparison && i < len(args) {
			if t, ok := args[i].(string); ok && !isASCIIText(t) {
				textWins = true
			}
		}
	}
	if textWins && !binaryColumn {
		binary = false
	}
	if comparison && len(exprs) >= 2 {
		// The string searched decides: a binary substring is converted to
		// its character set (LOCATE(UNHEX('62'), 'ABC') counts characters
		// and finds 'B' under the collation), a binary string searches
		// bytes (LOCATE('é', 0x78C3A9) is 2).
		hay := 1
		if upper == "INSTR" {
			hay = 0
		}
		binary = be.IsBinaryString(exprs[hay])
	}
	if (upper == "LPAD" || upper == "RPAD" || upper == "INSERT") && len(exprs) > 0 {
		// The string padded or changed decides: LPAD('ß', 3, 0x61) pads
		// characters ('aaß'), LPAD(0xC39F, 3, 'a') bytes.
		binary = be.IsBinaryString(exprs[0])
	}
	if !binary {
		return false
	}
	for i, a := range args {
		var s string
		switch x := a.(type) {
		case string:
			s = x
		case []byte:
			s = string(x)
		case fmt.Stringer:
			if _, isDecimal := a.(Decimal); isDecimal {
				continue
			}
			s = x.String()
		default:
			continue
		}
		if isASCIIText(s) {
			args[i] = s
			continue
		}
		r := make([]rune, len(s))
		for j := 0; j < len(s); j++ {
			r[j] = rune(s[j])
		}
		args[i] = string(r)
	}
	if upper == "INSERT" && len(args) == 4 {
		// INSERT returns a binary string unchanged when pos is past its
		// bytes (INSERT(X'E2822C', 4, 3, 'z') is X'E2822C'); the handler
		// checks pos against the text's UTF-8 length, which the bytes
		// above 0x7F, now two-byte characters, would exceed.
		if s, ok := args[0].(string); ok {
			n := int64(utf8.RuneCountInString(s))
			switch p := args[1].(type) {
			case int64:
				if p > n {
					args[1] = int64(0)
				}
			case float64:
				if p > float64(n) {
					args[1] = int64(0)
				}
			}
		}
	}
	return true
}

// binarySoundexArgument drops the bytes past ASCII from SOUNDEX's binary
// argument: MySQL's binary character set has only ASCII letters, so
// SOUNDEX(BINARY 'ßtest') is T230 (it took 'ß' for the first letter).
func binarySoundexArgument(e *FunctionCall, args []interface{}, ev Evaluator) {
	if !strings.EqualFold(e.Name, "SOUNDEX") || len(e.Args) != 1 || len(args) != 1 {
		return
	}
	be, ok := ev.(BinaryStringEvaluator)
	if !ok || !be.IsBinaryString(e.Args[0]) {
		return
	}
	var s string
	switch x := args[0].(type) {
	case string:
		s = x
	case []byte:
		s = string(x)
	default:
		return
	}
	if isASCIIText(s) {
		return
	}
	out := make([]byte, 0, len(s))
	for i := 0; i < len(s); i++ {
		if s[i] < 0x80 {
			out = append(out, s[i])
		}
	}
	args[0] = string(out)
}

// byteRunes is a text value with each byte as one character (U+0000 to
// U+00FF); other values are returned as they are.
func byteRunes(v interface{}) interface{} {
	var s string
	switch x := v.(type) {
	case string:
		s = x
	case []byte:
		s = string(x)
	case fmt.Stringer:
		if _, isDecimal := v.(Decimal); isDecimal {
			return v
		}
		s = x.String()
	default:
		return v
	}
	if isASCIIText(s) {
		return s
	}
	r := make([]rune, len(s))
	for j := 0; j < len(s); j++ {
		r[j] = rune(s[j])
	}
	return string(r)
}

// bytesOfRunes turns a string result of binaryByteArguments' arguments
// back into bytes.
func bytesOfRunes(v interface{}) interface{} {
	s, ok := v.(string)
	if !ok || isASCIIText(s) {
		return v
	}
	out := make([]byte, 0, utf8.RuneCountInString(s))
	for _, r := range s {
		if r > 0xFF {
			return v
		}
		out = append(out, byte(r))
	}
	return string(out)
}

func isASCIIText(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= 0x80 {
			return false
		}
	}
	return true
}
