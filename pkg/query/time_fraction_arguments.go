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
		if i < len(args) {
			timeFractionArgument(exprs, args, i, ev)
		}
	}
}

// timeFractionArgument is timeFractionArguments for argument i.
func timeFractionArgument(exprs []Expression, args []interface{}, i int, ev Evaluator) {
	if scale, approx, ok := branchResultScale(exprs[i], ev); ok {
		// IF/CASE/IFNULL/COALESCE have the type of their branches:
		// SEC_TO_TIME(IF(c, 0, 2.5)) is 00:00:00.0, whichever branch
		// gives the value.
		var f float64
		switch x := args[i].(type) {
		case float64:
			f = x
		case int64:
			f = float64(x)
		case bool:
			if x {
				f = 1
			}
		default:
			return
		}
		if approx {
			scale = 6
		}
		args[i] = Decimal(strconv.FormatFloat(f, 'f', min(scale, 6), 64))
		return
	}
	f, isFloat := args[i].(float64)
	if !isFloat {
		if n, isInt := args[i].(int64); isInt && ApproximateExpr(exprs[i], ev) {
			// A whole DOUBLE: TIMEDIFF(-10, CEIL('')) is -00:00:10.000000.
			args[i] = Decimal(strconv.FormatFloat(float64(n), 'f', 6, 64))
		}
		return
	}
	if ApproximateExpr(exprs[i], ev) {
		args[i] = Decimal(strconv.FormatFloat(f, 'f', 6, 64))
	} else if s, ok := decimalScaleOf(exprs[i], ev); ok && s > 0 {
		args[i] = Decimal(FloatAtScale(f, min(s, 6)))
	}
}

// branchResultScale is the DECIMAL scale of an IF/CASE/IFNULL/COALESCE
// whose branches are DECIMAL values, integers or NULL (approx when one is
// a DOUBLE); ok is false for other expressions and for branches of other
// types or without a fraction.
func branchResultScale(e Expression, ev Evaluator) (scale int, approx, ok bool) {
	var branches []Expression
	switch x := e.(type) {
	case *FunctionCall:
		switch strings.ToUpper(x.Name) {
		case "IF":
			if len(x.Args) != 3 {
				return 0, false, false
			}
			branches = x.Args[1:]
		case "IFNULL", "COALESCE", "GREATEST", "LEAST":
			branches = x.Args
		default:
			return 0, false, false
		}
	case *CaseExpr:
		for _, w := range x.Whens {
			if w != nil {
				branches = append(branches, w.Result)
			}
		}
		if x.Else != nil {
			branches = append(branches, x.Else)
		}
	default:
		return 0, false, false
	}
	fraction := false
	for _, b := range branches {
		if _, null := b.(*NullLiteral); null {
			continue
		}
		if ApproximateExpr(b, ev) {
			approx, fraction = true, true
			continue
		}
		if sc, isDecimal := decimalScaleOf(b, ev); isDecimal {
			scale = max(scale, sc)
			fraction = fraction || sc > 0
			continue
		}
		if !integerOperand(b, ev) {
			return 0, false, false
		}
	}
	return scale, approx, fraction
}
