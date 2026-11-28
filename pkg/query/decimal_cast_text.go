package query

import (
	"fmt"
	"strings"
)

// CAST(text AS DECIMAL) reads the number at the start of the text and
// warns about the rest as MySQL words it, "Truncated incorrect DECIMAL
// value: ' x'" (the text as given), which its strict mode makes the error
// of a data change. The cast went through the DOUBLE conversion, which
// said DOUBLE and trimmed the text. A column's value is read by the
// column (Field::val_decimal): a TEXT/BLOB value with text after its
// number is read quietly, and one with no number at all is 1366
// "Incorrect DECIMAL value: '0' for column '' at row -1" (CHAR/VARCHAR
// values add the 1292).

// LOBColumnEvaluator reports a TEXT or BLOB column (the catalog's
// EvalContext).
type LOBColumnEvaluator interface {
	LOBColumn(e Expression) bool
}

// isDecimalCastType reports whether CAST's type name is a DECIMAL type.
func isDecimalCastType(name string) bool {
	switch strings.ToUpper(name) {
	case "DECIMAL", "NUMERIC", "DEC", "FIXED":
		return true
	}
	return false
}

// isDoubleCastType reports whether CAST's type name is a floating type.
func isDoubleCastType(name string) bool {
	switch strings.ToUpper(name) {
	case "DOUBLE", "FLOAT", "REAL":
		return true
	}
	return false
}

// decimalCastText is v, the value of e that CAST AS DECIMAL converts,
// reduced to its leading number ("0" without one) after recording
// MySQL's conditions; values other than text are returned as they are.
func decimalCastText(ev Evaluator, e Expression, v interface{}) interface{} {
	var s string
	switch x := v.(type) {
	case string:
		s = x
	case fmt.Stringer:
		s = x.String()
	default:
		return v
	}
	trimmed := strings.TrimSpace(s)
	prefix := leadingDoubleRe.FindString(trimmed)
	if prefix != "" && prefix == trimmed {
		return v
	}
	cn, _ := ev.(ConversionNoter)
	note := func(err error) {
		if cn != nil {
			cn.NoteConversion(err)
		}
	}
	if isColumnRef(e) {
		lob := false
		if le, ok := ev.(LOBColumnEvaluator); ok {
			lob = le.LOBColumn(e)
		}
		if prefix == "" {
			note(fmt.Errorf("Incorrect DECIMAL value: '0' for column '' at row -1")) //nolint:staticcheck // MySQL's message (1366)
		}
		if lob {
			if prefix == "" {
				return "0"
			}
			return prefix
		}
	}
	note(fmt.Errorf("Truncated incorrect DECIMAL value: '%s'", s)) //nolint:staticcheck // MySQL's message (1292)
	if prefix == "" {
		return "0"
	}
	return prefix
}
