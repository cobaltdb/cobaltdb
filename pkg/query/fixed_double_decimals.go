package query

import "strings"

// FixedDoubleDecimals is the fixed decimals MySQL gives a DOUBLE built from PI()
// with exact operands: PI() has 6, + - * keep the larger of their
// operands' (an integer literal has 0, 1.25 two), / adds 4, unary minus
// and ABS keep them (PI() * 2 is 6.283185, PI() / 2 is 1.5707963268). ok
// is false without PI() or with an approximate operand (2e0, a column,
// another DOUBLE function), whose decimals are not fixed.
func FixedDoubleDecimals(expr Expression) (int, bool) {
	d, hasPI, ok := piDecimalsOf(expr)
	return d, ok && hasPI
}

func piDecimalsOf(expr Expression) (int, bool, bool) {
	switch e := expr.(type) {
	case *FunctionCall:
		switch {
		case strings.EqualFold(e.Name, "PI") && len(e.Args) == 0:
			return 6, true, true
		case strings.EqualFold(e.Name, "ABS") && len(e.Args) == 1:
			return piDecimalsOf(e.Args[0])
		}
	case *NumberLiteral:
		if e.Raw == "" || strings.ContainsAny(e.Raw, "eExX") {
			return 0, false, false
		}
		if dot := strings.IndexByte(e.Raw, '.'); dot >= 0 {
			return len(e.Raw) - dot - 1, false, true
		}
		return 0, false, true
	case *UnaryExpr:
		if e.Operator == TokenMinus {
			return piDecimalsOf(e.Expr)
		}
	case *BinaryExpr:
		l, lpi, lok := piDecimalsOf(e.Left)
		r, rpi, rok := piDecimalsOf(e.Right)
		if !lok || !rok {
			return 0, false, false
		}
		d := l
		if r > d {
			d = r
		}
		switch e.Operator {
		case TokenPlus, TokenMinus, TokenStar:
		case TokenSlash:
			d = l + 4
		default:
			return 0, false, false
		}
		if d > 30 {
			d = 30
		}
		return d, lpi || rpi, true
	}
	return 0, false, false
}
