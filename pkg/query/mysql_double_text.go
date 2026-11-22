package query

import (
	"math"
	"strconv"
	"strings"
)

// MySQLDoubleText writes a DOUBLE as MySQL converts it to text (results,
// CONCAT, CAST AS CHAR): the shortest digits that read back the same
// value, in scientific notation from 1e15 up (1e20,
// 1.8446744073709552e19) and plain decimals below (0.0000000001).
func MySQLDoubleText(f float64) string {
	// Exponent form from 1e15 up (whole values only) and below 1e-15
	// (SIN(PI()) is 1.2246467991473532e-16), as MySQL writes doubles.
	if math.IsInf(f, 0) || math.IsNaN(f) || math.Abs(f) < 1e15 && (f == 0 || math.Abs(f) >= 1e-15) {
		return strconv.FormatFloat(f, 'f', -1, 64)
	}
	text := strconv.FormatFloat(f, 'e', -1, 64) // 1.5e+20
	mantissa, exp, _ := strings.Cut(text, "e")
	if n, err := strconv.Atoi(exp); err == nil && n >= 15 {
		// A value with digits after the point stays fixed (my_gcvt
		// uses the exponent only when the digits end before the point):
		// 1000000000000000.5, but 1e15 and 1.2345678901234568e16.
		digits := strings.TrimPrefix(strings.Replace(mantissa, ".", "", 1), "-")
		if len(digits) > n+1 {
			return strconv.FormatFloat(f, 'f', -1, 64)
		}
	}
	exp = strings.TrimLeft(strings.TrimPrefix(exp, "+"), "0")
	return mantissa + "e" + exp
}

// MySQLJSONDoubleText writes a JSON double as MySQL does: as
// MySQLDoubleText, with ".0" on a whole number written without an
// exponent ([100.0, 1e15]).
func MySQLJSONDoubleText(f float64) string {
	text := MySQLDoubleText(f)
	if !strings.ContainsAny(text, ".eIN") {
		text += ".0"
	}
	return text
}

// MySQLFloatText writes a FLOAT (single precision) column value as MySQL
// does: rounded to FLT_DIG (6) significant digits, then laid out like a
// double (123456792 is 123457000, 1.1754944e-38 is 1.17549e-38, 0.1 is
// 0.1). The float32 value's double digits (0.10000000149011612) showed.
func MySQLFloatText(f float64) string {
	if math.IsInf(f, 0) || math.IsNaN(f) || f == 0 {
		return MySQLDoubleText(f)
	}
	r, err := strconv.ParseFloat(strconv.FormatFloat(f, 'e', 5, 64), 64)
	if err != nil {
		return MySQLDoubleText(f)
	}
	return MySQLDoubleText(r)
}

// MySQLFloatStringText is MySQLFloatText as a string conversion (CONCAT,
// CAST AS CHAR) writes it: values below 1e-8 take the exponent form
// there (CONCAT(f) of 1.25e-9 is '1.25e-9', the column itself
// 0.00000000125).
func MySQLFloatStringText(f float64) string {
	text := MySQLFloatText(f)
	if f != 0 && math.Abs(f) < 1e-8 && !strings.Contains(text, "e") {
		r, err := strconv.ParseFloat(text, 64)
		if err == nil {
			t := strconv.FormatFloat(r, 'e', -1, 64)
			mantissa, exp, _ := strings.Cut(t, "e")
			return mantissa + "e-" + strings.TrimLeft(strings.TrimPrefix(exp, "-"), "0")
		}
	}
	return text
}
