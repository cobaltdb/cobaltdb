package catalog

import (
	"math"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// bitOutOfRange is a DECIMAL value a statement writes to a BIT column
// that MySQL's Field_bit::store_decimal clips: a negative value (-0.4
// too; -0.0 is 0) is 0, one past 2^64-1 all ones. A strict write refuses it
// (1264), a non-strict one stores the clipped value with that warning.
type bitOutOfRange struct {
	text   string      // the value as written, for the error
	stored interface{} // the clipped value
}

func (b bitOutOfRange) String() string { return b.text }

// negativeDecimalUnsigned is a negative DECIMAL-typed value that rounds
// to 0 (-0.3, -2.25/7) written to an UNSIGNED integer column: MySQL's
// Field_long::store_decimal refuses any negative decimal there (1264;
// 0 with that warning outside strict mode), while a DOUBLE or a string
// rounds first and stores 0. Values from -0.5 down round to a negative
// integer, which the implied check refuses already.
func negativeDecimalUnsigned(expr query.Expression, col *ColumnDef, val interface{}, ctx *EvalContext) (interface{}, bool) {
	if expr == nil || ctx == nil || col == nil || col.Type != "INTEGER" || !numericTargetColumn(col) ||
		!strings.Contains(strings.ToUpper(col.SQLType), "UNSIGNED") {
		return val, false
	}
	var f float64
	text := ""
	switch x := val.(type) {
	case float64:
		f, text = x, ValueToStringKey(x)
	case query.Decimal:
		var err error
		if f, err = strconv.ParseFloat(string(x), 64); err != nil {
			return val, false
		}
		text = string(x)
	default:
		return val, false
	}
	if !(f < 0 && f > -0.5) {
		return val, false
	}
	if _, ok := query.DecimalScale(expr, ctx); !ok || query.ApproximateExpr(expr, ctx) {
		return val, false
	}
	if d, ok := query.DecimalText(expr, f, ctx).(string); ok && d != "" {
		text = d
	}
	return bitOutOfRange{text: text, stored: int64(0)}, true
}

// decimalBitValue converts a DECIMAL-typed value (a decimal literal, a
// DECIMAL column, arithmetic on them) written to a BIT column as MySQL
// does: rounded half away from zero to an unsigned 64-bit integer
// (2.5 is 3, where the DOUBLE 2.5e0 is truncated to 2). ok is false for
// other expressions and values, which keep the integer conversion (a
// negative integer is its two's complement).
func decimalBitValue(expr query.Expression, val interface{}, ctx *EvalContext) (interface{}, bool) {
	if expr == nil || ctx == nil {
		return val, false
	}
	var f float64
	switch x := val.(type) {
	case float64:
		f = x
	case int64:
		f = float64(x)
	case query.Decimal:
		var err error
		if f, err = strconv.ParseFloat(string(x), 64); err != nil {
			return val, false
		}
	default:
		return val, false
	}
	if _, ok := query.DecimalScale(expr, ctx); !ok || query.ApproximateExpr(expr, ctx) {
		return val, false
	}
	text := ValueToStringKey(val)
	if d, ok := val.(query.Decimal); ok {
		text = string(d)
	}
	r := math.Round(f)
	switch {
	case f < 0:
		return bitOutOfRange{text: text, stored: int64(0)}, true
	case r >= 18446744073709551616.0:
		return bitOutOfRange{text: text, stored: uint64(math.MaxUint64)}, true
	case r > math.MaxInt64:
		return uint64(r), true
	}
	return int64(r), true
}

// bitAllOnes is the BIT column's value with every bit set.
func (l *declaredLimits) bitAllOnes() interface{} {
	if l.bitWidth >= 64 {
		return uint64(math.MaxUint64)
	}
	return l.maxInt
}

// bitColumnValue is v as a BIT(64) column holds it: unsigned, so a value
// with the top bit set is a uint64 (b'1111...' + 0 is
// 18446744073709551615; it was -1 and 1690 in arithmetic).
func bitColumnValue(l *declaredLimits, v interface{}) interface{} {
	if n, ok := v.(int64); ok && n < 0 && l.isBit && l.bitWidth >= 64 {
		return uint64(n)
	}
	return v
}
