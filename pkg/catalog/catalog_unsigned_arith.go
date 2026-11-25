package catalog

import (
	"fmt"
	"math"
	"math/big"
)

// BIGINT UNSIGNED arithmetic. A value past BIGINT (CAST(-1 AS UNSIGNED),
// 18446744073709551615) is a uint64; integer arithmetic with one is done
// exactly, as MySQL does, and a result outside 0..2^64-1 is error 1690. It
// used to fall to float64 (CAST(-1 AS UNSIGNED) + 0 was 1.8446744073709552e19).

var maxUint64Big = new(big.Int).SetUint64(math.MaxUint64)

// unsignedArithmetic computes a op b when either operand is a uint64 above
// BIGINT and both are integers; ok is false otherwise.
func unsignedArithmetic(a, b interface{}, op byte) (result interface{}, ok bool, err error) {
	ua, aBig := a.(uint64)
	ub, bBig := b.(uint64)
	if (!aBig || ua <= math.MaxInt64) && (!bBig || ub <= math.MaxInt64) {
		return nil, false, nil
	}
	x, xok := bigIntegerOperand(a)
	y, yok := bigIntegerOperand(b)
	if !xok || !yok {
		return nil, false, nil
	}
	r := new(big.Int)
	switch op {
	case '+':
		r.Add(x, y)
	case '-':
		r.Sub(x, y)
	case '*':
		r.Mul(x, y)
	default:
		return nil, false, nil
	}
	if r.Sign() < 0 || r.Cmp(maxUint64Big) > 0 {
		return nil, true, fmt.Errorf("BIGINT UNSIGNED value is out of range in '(%s %c %s)'", ValueToStringKey(a), op, ValueToStringKey(b))
	}
	if r.IsInt64() {
		return r.Int64(), true, nil
	}
	return r.Uint64(), true, nil
}

// bigIntegerOperand returns an integer operand as a big.Int. A float64 is
// a DOUBLE even when whole (1e3): arithmetic with one is approximate, so
// 1e3 - 18446744073709551615 is -1.8446744073709552e19, not 1690.
func bigIntegerOperand(v interface{}) (*big.Int, bool) {
	if u, ok := v.(uint64); ok {
		return new(big.Int).SetUint64(u), true
	}
	if _, isFloat := v.(float64); isFloat {
		return nil, false
	}
	if i, ok := wholeInt64(v); ok {
		return big.NewInt(i), true
	}
	return nil, false
}

// compareUnsigned compares two integers exactly when one is a uint64 above
// BIGINT (float64 made CAST(-2 AS UNSIGNED) equal CAST(-1 AS UNSIGNED)).
func compareUnsigned(a, b interface{}) (int, bool) {
	ua, aBig := a.(uint64)
	ub, bBig := b.(uint64)
	if (!aBig || ua <= math.MaxInt64) && (!bBig || ub <= math.MaxInt64) {
		return 0, false
	}
	x, xok := bigIntegerOperand(a)
	y, yok := bigIntegerOperand(b)
	if !xok || !yok {
		return 0, false
	}
	return x.Cmp(y), true
}
