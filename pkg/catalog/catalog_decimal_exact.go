package catalog

import (
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Exact DECIMAL values. A DECIMAL value float64 cannot hold (more than 15
// significant digits) is a query.Decimal: DECIMAL(30,10) columns kept
// 12345678901234567890.0123456789 as 12345678901234567168, silently. Writes
// to DECIMAL columns round exactly (exactDecimalColumnValue), comparisons
// and + - * / with a Decimal operand are exact (decimalArithmetic,
// compareExact), SUM accumulates exactly once a Decimal is added, and
// values float64 holds stay float64, so tables without such values behave
// as before.

// exactRat is v as an exact rational: integers, Decimals, numeric text and
// floats (by their shortest decimal form). ok is false for other values.
func exactRat(v interface{}) (*big.Rat, bool) {
	switch x := v.(type) {
	case query.Decimal:
		return x.Rat(), true
	case int64:
		return new(big.Rat).SetInt64(x), true
	case uint64:
		return new(big.Rat).SetInt(new(big.Int).SetUint64(x)), true
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return nil, false
		}
		r, ok := new(big.Rat).SetString(strconv.FormatFloat(x, 'f', -1, 64))
		return r, ok
	case bool:
		return new(big.Rat).SetInt64(boolInt(x)), true
	case string:
		r, ok := new(big.Rat).SetString(strings.TrimSpace(x))
		return r, ok
	case StringBox:
		return exactRat(x.String())
	case []byte:
		return exactRat(string(x))
	}
	if i, ok := wholeInt64(v); ok {
		return new(big.Rat).SetInt64(i), true
	}
	return nil, false
}

// decimalRounded reports whether stored, the value a DECIMAL column keeps
// of written, lost digits of it (both numbers that differ exactly).
func decimalRounded(written, stored interface{}) bool {
	a, ok := exactRat(written)
	if !ok {
		return false
	}
	b, ok := exactRat(stored)
	return ok && a.Cmp(b) != 0
}

// exactDecimalColumnValue is v written to a DECIMAL(p,s) column: rounded
// half away from zero to s decimals, at most p-s integer digits. The
// result is a float64 when it holds the value exactly, else a Decimal.
func exactDecimalColumnValue(v interface{}, l *declaredLimits) (interface{}, error) {
	if f, isFloat := v.(float64); isFloat && (math.IsNaN(f) || math.IsInf(f, 0)) {
		return nil, fmt.Errorf("non-finite value %v cannot be stored", f)
	}
	r, ok := exactRat(v)
	if !ok {
		// Not a number: the REAL coercion's error ("invalid real value").
		return coerceRealColumnValue(v)
	}
	r = query.RoundRat(r, l.scale)
	limit := new(big.Rat).SetInt(new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(l.intDigits)), nil))
	if new(big.Rat).Abs(r).Cmp(limit) >= 0 {
		return nil, fmt.Errorf("value %v is out of range for DECIMAL", ValueToStringKey(v))
	}
	return query.ExactFraction(r), nil
}

// hasDecimal reports whether a or b is a Decimal.
func hasDecimal(a, b interface{}) bool {
	_, x := a.(query.Decimal)
	_, y := b.(query.Decimal)
	return x || y
}

// compareExact compares a and b exactly when either is a Decimal; ok is
// false otherwise (or when the other is not a number).
func compareExact(a, b interface{}) (int, bool) {
	if !hasDecimal(a, b) {
		return 0, false
	}
	x, xok := exactRat(a)
	y, yok := exactRat(b)
	if !xok || !yok {
		return 0, false
	}
	return x.Cmp(y), true
}

// decimalArithmetic computes a op b exactly when either operand is a
// Decimal and both are numbers. Division keeps MySQL's scale (the
// dividend's decimals + 4, div_precision_increment), rounded half away
// from zero; a zero divisor gives ok false (the caller's division by zero).
func decimalArithmetic(a, b interface{}, op byte) (interface{}, bool) {
	if !hasDecimal(a, b) {
		return nil, false
	}
	x, xok := exactRat(arithmeticOperand(a))
	y, yok := exactRat(arithmeticOperand(b))
	if !xok || !yok {
		return nil, false
	}
	r := new(big.Rat)
	switch op {
	case '+':
		r.Add(x, y)
	case '-':
		r.Sub(x, y)
	case '*':
		r.Mul(x, y)
	case '/':
		if y.Sign() == 0 {
			return nil, false
		}
		r.Quo(x, y)
		r = query.RoundRat(r, ratDecimals(x)+4)
	case '%':
		// MySQL's MOD: the sign of the dividend, x - y * TRUNCATE(x / y).
		if y.Sign() == 0 {
			return nil, false
		}
		q := new(big.Rat).Quo(x, y)
		whole := new(big.Int).Quo(q.Num(), q.Denom())
		r.Sub(x, new(big.Rat).Mul(y, new(big.Rat).SetInt(whole)))
	default:
		return nil, false
	}
	return query.ExactFraction(r), true
}

// ratDecimals is the number of decimals of a terminating decimal r.
// exactScale is ratDecimals(r) for r = exactRat(v), read from a Decimal's
// canonical text without converting r back to text (sums of DECIMAL
// window frames spent most of their time there).
func exactScale(v interface{}, r *big.Rat) int {
	if d, ok := v.(query.Decimal); ok {
		if n, ok := decimalTextScale(d); ok {
			return n
		}
	}
	return ratDecimals(r)
}

// decimalTextScale is the number of fraction digits of a Decimal in
// canonical form ([-]digits[.digits], no leading zeros, no trailing
// fraction zeros); ok is false for other text.
func decimalTextScale(d query.Decimal) (int, bool) {
	s := strings.TrimPrefix(string(d), "-")
	intPart, frac, hasDot := strings.Cut(s, ".")
	if intPart == "" || (len(intPart) > 1 && intPart[0] == '0') || (hasDot && (frac == "" || frac[len(frac)-1] == '0')) {
		return 0, false
	}
	for _, part := range []string{intPart, frac} {
		for i := 0; i < len(part); i++ {
			if part[i] < '0' || part[i] > '9' {
				return 0, false
			}
		}
	}
	return len(frac), true
}

func ratDecimals(r *big.Rat) int {
	d := string(query.DecimalFromRat(r))
	if i := strings.IndexByte(d, '.'); i >= 0 {
		return len(d) - i - 1
	}
	return 0
}

// needsExactSum reports a value float64 accumulation would change: a
// Decimal, or a uint64 past BIGINT.
func needsExactSum(v interface{}) bool {
	switch x := v.(type) {
	case query.Decimal:
		return true
	case uint64:
		return x > math.MaxInt64
	}
	return false
}

// exactSoFar is the accumulated sum as an exact rational, when a value
// needing exact accumulation arrives.
func (a *sumAccumulator) exactSoFar() *big.Rat {
	if !a.has {
		return new(big.Rat)
	}
	if r, ok := exactRat(a.result()); ok {
		return r
	}
	return new(big.Rat)
}

// unsignedBigintType reports a declared BIGINT UNSIGNED.
func unsignedBigintType(sqlType string) bool {
	upper := strings.ToUpper(sqlType)
	return strings.HasPrefix(strings.TrimSpace(upper), "BIGINT") && strings.Contains(upper, "UNSIGNED")
}

// unsignedBigintValue is v as a BIGINT UNSIGNED above BIGINT's range
// (2^63 .. 2^64-1, rounded half away from zero); ok is false otherwise.
func unsignedBigintValue(v interface{}) (uint64, bool) {
	r, ok := exactRat(v)
	if !ok {
		return 0, false
	}
	n := query.RoundRat(r, 0).Num()
	if n.Sign() < 0 || !n.IsUint64() {
		return 0, false
	}
	return n.Uint64(), true
}

// decimalRound is ROUND(d[, n]) or TRUNCATE(d, n) of a Decimal, exactly.
func decimalRound(d query.Decimal, args []interface{}, truncate bool) interface{} {
	digits := 0
	if len(args) >= 2 {
		if p, ok := toFloat64(args[1]); ok {
			digits = int(p)
		}
	}
	r := d.Rat()
	// Shift so the digit kept last is the units digit.
	shift := new(big.Rat).SetInt(new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(absInt(digits))), nil))
	if digits >= 0 {
		r.Mul(r, shift)
	} else {
		r.Quo(r, shift)
	}
	var whole *big.Int
	if truncate {
		whole = new(big.Int).Quo(r.Num(), r.Denom())
	} else {
		whole = query.RoundRat(r, 0).Num()
	}
	out := new(big.Rat).SetInt(whole)
	if digits >= 0 {
		out.Quo(out, shift)
	} else {
		out.Mul(out, shift)
	}
	if digits <= 0 {
		return query.ExactNumber(out)
	}
	return query.ExactFraction(out)
}

// decimalFloorCeil is FLOOR or CEIL of a Decimal.
func decimalFloorCeil(d query.Decimal, ceil bool) interface{} {
	r := d.Rat()
	q, m := new(big.Int).DivMod(r.Num(), r.Denom(), new(big.Int)) // Euclidean: floor for a positive divisor
	if ceil && m.Sign() != 0 {
		q.Add(q, big.NewInt(1))
	}
	return query.ExactNumber(new(big.Rat).SetInt(q))
}

func absInt(n int) int {
	if n < 0 {
		return -n
	}
	return n
}
