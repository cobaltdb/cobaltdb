package query

import (
	"math"
	"strconv"
)

// OrdinalPosition reports whether e, a GROUP BY or ORDER BY item, is a
// column position, and which. MySQL reads an item as a position only when
// it is an integer literal (sql/sql_resolver.cc find_order_in_list, 8.4:
// `order_item->type() == Item::INT_ITEM`, then `uint count =
// (uint)order_item->val_int()`):
//   - an unsigned integer literal as written (`+1`, `(1)` and `01` too, as
//     the parser keeps the digits) up to 18446744073709551615, whatever its
//     leading zeros; a larger one is a DECIMAL literal, a constant;
//   - the position is the value's low 32 bits, as MySQL's uint cast takes
//     them (4294967297 is column 1, 18446744069414584322 column 2); a low
//     half past 2147483647 names no column (MySQL allows 4096 columns) and
//     is returned as 0, like a zero low half. The arithmetic is on uint64
//     and uint32, so it does not depend on the host's int size.
//
// A decimal or exponent literal (1.0, 1., 1e0) or a negative number (-1)
// is a constant expression, even with an integral value, and so is a
// number without written text (a value substituted for an outer
// reference, a variable or a parameter). Name an invalid position with
// OrdinalName.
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
	v, err := strconv.ParseUint(n.Raw, 10, 64)
	if err != nil {
		return 0, false
	}
	low := uint32(v)
	if low > math.MaxInt32 {
		return 0, true
	}
	return int(low), true
}

// OrdinalName is a GROUP BY or ORDER BY position as MySQL names it in
// error 1054: the literal as written ('03', '4294967296'); "" for an item
// OrdinalPosition does not report.
func OrdinalName(e Expression) string {
	if n, ok := e.(*NumberLiteral); ok {
		return n.Raw
	}
	return ""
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
