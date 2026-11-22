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
