package query

import (
	"math"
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
	"TIME": {0}, "TIMEDIFF": {0, 1}, "MAKETIME": {2}, "TIMESTAMP": {1},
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
			f, isFloat := args[i].(float64)
			timeFractionArgument(exprs, args, i, ev)
			if d, isDec := args[i].(Decimal); isDec && isFloat && strings.EqualFold(fn, "MAKETIME") {
				args[i] = makeTimeSecondCarry(f, d, ApproximateExpr(exprs[i], ev))
			}
		}
	}
}

// makeTimeSecondCarry keeps MAKETIME's seconds f whole when rounding them
// to d's digits carried into the next second: MySQL checks the whole
// seconds first (59 passes) and rounds the fraction to microseconds
// afterwards, so MAKETIME(0, 0, 59.9999999) is 00:01:00.000000 where
// 60.000000 would be NULL. A DOUBLE is written with nine digits, as
// MySQL's warning shows it.
func makeTimeSecondCarry(f float64, d Decimal, approx bool) interface{} {
	whole, _, _ := strings.Cut(string(d), ".")
	if n, err := strconv.ParseFloat(whole, 64); err != nil || n == math.Trunc(f) {
		return d
	}
	if approx {
		return Decimal(strconv.FormatFloat(f, 'f', 9, 64))
	}
	return Decimal(strconv.FormatFloat(f, 'f', -1, 64))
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
		case uint64, Decimal:
			// Past BIGINT: written exactly at the scale
			// (SEC_TO_TIME(IF(c, 0.1, 18446744073709551615)) is 838:59:59.0).
			if !approx {
				args[i] = decimalAtScale(x, min(scale, 6))
			}
			return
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
		} else if isInt {
			if s, ok := decimalScaleOf(exprs[i], ev); ok && s > 0 {
				// A whole DECIMAL column value: SEC_TO_TIME(d) of 1.00 is
				// 00:00:01.00.
				args[i] = Decimal(FloatAtScale(float64(n), min(s, 6)))
			}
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

// preciseTimePositions are the arguments of TIMEDIFF, MAKETIME and
// SEC_TO_TIME that MySQL converts to a time at microseconds whatever
// digits their type shows; the result is then cut, not rounded, to its
// digits: TIMEDIFF(2/3, 0) is 00:00:00.6666 (2/3 holds 0.666666666),
// while TIME(2/3) rounds to the scale, 00:00:00.6667.
var preciseTimePositions = map[string][]int{
	"TIMEDIFF": {0, 1}, "MAKETIME": {2}, "SEC_TO_TIME": {0},
}

// preciseTimeArguments returns a copy of args whose DECIMAL arguments
// holding more fraction digits than their scale (quotients) are at
// microseconds, or nil when no argument does.
func preciseTimeArguments(e *FunctionCall, args []interface{}, ev Evaluator) []interface{} {
	positions, ok := preciseTimePositions[strings.ToUpper(e.Name)]
	if !ok || len(e.Args) != len(args) {
		return nil
	}
	var out []interface{}
	for _, i := range positions {
		if i >= len(args) {
			continue
		}
		f, isFloat := args[i].(float64)
		if !isFloat || ApproximateExpr(e.Args[i], ev) {
			continue
		}
		if _, _, branched := branchResultScale(e.Args[i], ev); branched {
			continue
		}
		scale, ok := decimalScaleOf(e.Args[i], ev)
		if !ok || scale >= 6 {
			continue
		}
		if held, ok := internalDecimalFrac(e.Args[i], ev, 0); !ok || held <= scale {
			continue
		}
		if out == nil {
			out = append([]interface{}(nil), args...)
		}
		out[i] = Decimal(strconv.FormatFloat(f, 'f', 6, 64))
	}
	return out
}

// preciseTimeResult evaluates e again over its precise arguments and cuts
// the result to the fraction digits shown has.
func preciseTimeResult(ev Evaluator, e *FunctionCall, precise []interface{}, shown interface{}) interface{} {
	text, ok := shown.(string)
	if !ok {
		return shown
	}
	digits := 0
	if dot := strings.LastIndexByte(text, '.'); dot >= 0 && strings.Contains(text[:dot], ":") {
		digits = len(text) - dot - 1
	}
	v, err := ev.EvalFunctionCall(e.Name, precise, e.Distinct)
	full, isText := v.(string)
	if err != nil || !isText {
		return shown
	}
	dot := strings.LastIndexByte(full, '.')
	if dot < 0 || !strings.Contains(full[:dot], ":") {
		return shown
	}
	if digits == 0 {
		return full[:dot]
	}
	if have := len(full) - dot - 1; have > digits {
		return full[:dot+1+digits]
	}
	return full
}

// decimalAtScale is v (a uint64 or Decimal) as a Decimal with scale
// fractional digits, padded with zeros (a longer fraction is kept).
func decimalAtScale(v interface{}, scale int) Decimal {
	var text string
	switch x := v.(type) {
	case uint64:
		text = strconv.FormatUint(x, 10)
	case Decimal:
		text = string(x)
	default:
		return Decimal("")
	}
	if scale <= 0 {
		return Decimal(text)
	}
	whole, frac, _ := strings.Cut(text, ".")
	if len(frac) < scale {
		frac += strings.Repeat("0", scale-len(frac))
	}
	return Decimal(whole + "." + frac)
}
