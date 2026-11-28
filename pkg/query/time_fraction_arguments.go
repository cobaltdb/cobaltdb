package query

import (
	"strconv"
	"strings"
)

// TIME(x), TIMEDIFF(x, y) and MAKETIME(h, m, s) show as many fractional
// digits as their number arguments have decimals, capped at six: a
// DECIMAL its scale (TIME(d) of a DECIMAL(6,2) 3.5 is 00:00:03.50), a
// DOUBLE six (TIME(3.5e0) is 00:00:03.500000, MAKETIME(1, 2, 0.1234567e0)
// rounded to 01:02:00.123457). The handlers saw a float64's shortest
// text (00:00:03.5) and MAKETIME truncated it.

// timeFractionPositions lists each function's arguments read as seconds
// with a fraction.
var timeFractionPositions = map[string][]int{
	"TIME": {0}, "TIMEDIFF": {0, 1}, "MAKETIME": {2},
}

// timeFractionArguments passes fn's DOUBLE and DECIMAL arguments on as
// Decimals at their result digits.
func timeFractionArguments(fn string, exprs []Expression, args []interface{}, ev Evaluator) {
	positions, ok := timeFractionPositions[strings.ToUpper(fn)]
	if !ok || len(exprs) != len(args) || strings.EqualFold(fn, "TIME") && len(args) != 1 {
		return
	}
	for _, i := range positions {
		if i >= len(args) {
			continue
		}
		f, isFloat := args[i].(float64)
		if !isFloat {
			continue
		}
		if ApproximateExpr(exprs[i], ev) {
			args[i] = Decimal(strconv.FormatFloat(f, 'f', 6, 64))
		} else if s, ok := decimalScaleOf(exprs[i], ev); ok && s > 0 {
			args[i] = Decimal(FloatAtScale(f, min(s, 6)))
		}
	}
}
