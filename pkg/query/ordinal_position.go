package query

import (
	"math"
	"strconv"
)

// OrdinalPosition reports whether e, a GROUP BY or ORDER BY item, is a
// column position, and which: only an unsigned integer literal as written
// is one (MySQL 8.4 SELECT: "Column positions are integers and begin with
// 1"; `+1`, `(1)` and `01` too, as the parser keeps the digits). A decimal
// or exponent literal (1.0, 1., 1e0) or a negative number (-1) is a
// constant expression, even with an integral value, and so is a number
// without written text (a value substituted for an outer reference, a
// variable or a parameter). A position past int's range is returned as
// math.MaxInt, outside every select list.
func OrdinalPosition(e Expression) (int, bool) {
	n, ok := e.(*NumberLiteral)
	if !ok || n.Raw == "" {
		return 0, false
	}
	for i := 0; i < len(n.Raw); i++ {
		if n.Raw[i] < '0' || n.Raw[i] > '9' {
			return 0, false
		}
	}
	k, err := strconv.Atoi(n.Raw)
	if err != nil {
		return math.MaxInt, true
	}
	return k, true
}

// ConstantNumberItem reports a GROUP BY or ORDER BY item that is a number
// literal but no column position (OrdinalPosition): a constant.
func ConstantNumberItem(e Expression) bool {
	if _, ok := e.(*NumberLiteral); !ok {
		return false
	}
	_, ordinal := OrdinalPosition(e)
	return !ordinal
}
