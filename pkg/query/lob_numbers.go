package query

import (
	"strconv"
	"strings"
)

// MySQL reads a TEXT or BLOB column as a number without a warning
// (Field_blob::val_real), while a CHAR/VARCHAR column or a literal warns
// about text after its leading number ("Truncated incorrect DOUBLE
// value"), which its strict mode makes the error of a data change. So
// `DELETE FROM t WHERE body = 0` over a TEXT body of 'abc' deletes the
// row in MySQL; the catalog's conversion (ConversionNoter) failed it.
// A VARCHAR value is quiet too when MySQL's length check misses it
// (QuietNumberEvaluator).

// QuietNumberEvaluator reports whether the value v of the column e reads
// as a number without a warning in MySQL (the catalog's EvalContext).
type QuietNumberEvaluator interface {
	QuietNumber(e Expression, v interface{}) bool
}

// lobNumber is v, the value of operand e, read as a number without a
// warning when e is a column MySQL reads so (TEXT, BLOB; v otherwise).
func lobNumber(ev Evaluator, e Expression, v interface{}) interface{} {
	if !isTextValue(v) || !isColumnRef(e) {
		return v
	}
	qe, ok := ev.(QuietNumberEvaluator)
	if !ok || !qe.QuietNumber(e, v) {
		return v
	}
	var s string
	switch x := v.(type) {
	case string:
		s = x
	default:
		s = toStringer(x)
	}
	prefix := leadingDoubleRe.FindString(strings.TrimLeft(s, " \t\n\r"))
	if prefix == "" {
		return int64(0)
	}
	if !strings.ContainsAny(prefix, ".eE") {
		if n, err := strconv.ParseInt(prefix, 10, 64); err == nil {
			return n
		}
	}
	f, err := ParseDouble(prefix)
	if err != nil {
		return v
	}
	return f
}

func toStringer(v interface{}) string {
	if s, ok := v.(interface{ String() string }); ok {
		return s.String()
	}
	return ""
}
