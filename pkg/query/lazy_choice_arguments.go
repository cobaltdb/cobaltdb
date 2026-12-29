package query

import "strings"

// ELT and MAKE_SET read only the strings their first argument picks, as
// MySQL's Item_func_elt and Item_func_make_set do: ELT(1, 'a', x) and
// MAKE_SET(1, 'a', x) never evaluate x, so its error or warning is not
// raised (CAST('x' AS JSON) there failed the statement).

// choiceArgumentSkipped reports whether argument i (> 0) of fn is one
// its first argument, already evaluated as first, leaves unread. It
// answers false whenever the choice is not a plain integer.
func choiceArgumentSkipped(fn string, exprs []Expression, first interface{}, i int, ev Evaluator) bool {
	var elt bool
	switch strings.ToUpper(fn) {
	case "ELT":
		elt = true
	case "MAKE_SET":
	case "LOG":
		// LOG(b, x) of a base b <= 0 reads no x (Item_func_log): the
		// handler warns 3020 for the base, and x's error is not raised.
		return i == 1 && len(exprs) == 2 && logBaseInvalid(first)
	default:
		return false
	}
	if i == 0 || first == nil || len(exprs) == 0 {
		return false
	}
	sel := []interface{}{first}
	integerArguments(fn, exprs[:1], sel, ev, false)
	var bits uint64
	switch x := sel[0].(type) {
	case int64:
		bits = uint64(x)
	case uint64:
		bits = x
	default:
		return false
	}
	if elt {
		return int64(bits) != int64(i)
	}
	return i > 64 || bits&(1<<uint(i-1)) == 0
}

// logBaseInvalid reports a LOG base MySQL refuses before reading the
// argument: a number (or text read as one) <= 0.
func logBaseInvalid(v interface{}) bool {
	switch x := v.(type) {
	case int64:
		return x <= 0
	case float64:
		return x <= 0
	case Decimal:
		if r := x.Rat(); r != nil {
			return r.Sign() <= 0
		}
	case string:
		f, _ := leadingNumber(x)
		return f <= 0
	}
	return false
}
