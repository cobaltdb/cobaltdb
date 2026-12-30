// Package catalog provides table management and query execution for CobaltDB.
package catalog

import (
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
	"github.com/cobaltdb/cobaltdb/pkg/util"
)

// toString extracts a string value from an interface{}, handling plain string,
// *string, and StringBox (used by the zero-allocation fast decoder path).
func toString(v interface{}) (string, bool) {
	if s, ok := v.(string); ok {
		return s, true
	}
	if ps, ok := v.(*string); ok {
		return *ps, true
	}
	if sb, ok := v.(StringBox); ok {
		return sb.String(), true
	}
	return "", false
}

// StringBox is a single-word wrapper around a *string that implements
// fmt.Stringer. Storing it in an interface{} avoids the heap allocation
// required when boxing a multi-word string value.
type StringBox struct {
	ptr *string
}

func (sb StringBox) String() string {
	if sb.ptr == nil {
		return "<nil>"
	}
	return *sb.ptr
}

// MarshalJSON writes the string. Without it json.Marshal wrote {} for a
// scanned text value, so JSON_OBJECT('k', col), JSON_ARRAY(col) and
// JSON_ARRAYAGG(col) lost the column's text.
func (sb StringBox) MarshalJSON() ([]byte, error) {
	if sb.ptr == nil {
		return []byte("null"), nil
	}
	return json.Marshal(*sb.ptr)
}

// isAggregateFuncName reports whether name (already upper-cased) is one of the
// SQL aggregate functions handled by the engine.
func isAggregateFuncName(name string) bool {
	switch name {
	case "COUNT", "SUM", "AVG", "MIN", "MAX", "GROUP_CONCAT",
		"JSON_ARRAYAGG", "JSON_OBJECTAGG", "ST_COLLECT",
		"STDDEV", "STDDEV_POP", "STDDEV_SAMP", "STD",
		"VARIANCE", "VAR_POP", "VAR_SAMP",
		"BIT_AND", "BIT_OR", "BIT_XOR":
		return true
	}
	return false
}

func isAggregateCall(fc *query.FunctionCall) bool {
	if fc == nil {
		return false
	}
	name := toUpperFast(fc.Name)
	if (name == "MIN" || name == "MAX") && len(fc.Args) > 1 {
		return false
	}
	return isAggregateFuncName(name)
}

func toInt(v interface{}) (int, bool) {
	switch val := v.(type) {
	case int:
		return val, true
	case int64:
		if val > int64(math.MaxInt) || val < int64(math.MinInt) {
			return 0, false // Overflow
		}
		return int(val), true
	case float64:
		// MaxInt rounds up to 2^63 on 64-bit platforms.
		if math.IsNaN(val) || val >= -float64(math.MinInt) || val < float64(math.MinInt) {
			return 0, false // Overflow
		}
		return int(val), true
	default:
		return 0, false
	}
}

func toNumber(v interface{}) float64 {
	if v == nil {
		return 0
	}
	switch val := v.(type) {
	case int:
		return float64(val)
	case int64:
		return float64(val)
	case float64:
		return val
	case string:
		n, _ := strconv.ParseFloat(val, 64)
		return n
	case query.Decimal:
		return val.Float64()
	case uint64:
		return float64(val)
	default:
		return 0
	}
}

func toBool(v interface{}) bool {
	if v == nil {
		return false
	}
	switch val := v.(type) {
	case bool:
		return val
	case int:
		return val != 0
	case int64:
		return val != 0
	case float64:
		return val != 0
	case uint64:
		// BIGINT UNSIGNED values past BIGINT: 18446744073709551615 AND 1
		// was 0 and NOT 18446744073709551615 was 1.
		return val != 0
	case query.Decimal:
		return val.Float64() != 0
	case string:
		return stringTruthy(val)
	case *string:
		return val != nil && stringTruthy(*val)
	case StringBox:
		return stringTruthy(val.String())
	case []byte:
		return stringTruthy(string(val))
	default:
		return false
	}
}

// stringTruthy is a string's truth value in MySQL: the number at its start
// is not zero. 'abc', ” and '0' are false, '1abc' and '2024-01-31' (2024)
// are true. Any non-empty string used to be true, so `WHERE flag` on a
// VARCHAR holding '0' kept the row, and NOT 'x' was false.
func stringTruthy(s string) bool {
	prefix := numericPrefixRe.FindString(strings.TrimLeft(s, " \t\n\r"))
	if prefix == "" {
		return false
	}
	f, err := strconv.ParseFloat(prefix, 64)
	return err == nil && f != 0
}

func toBoolNullable(v interface{}) (bool, bool) {
	if v == nil {
		return false, true
	}
	return toBool(v), false
}

func isStarArg(e query.Expression) bool {
	_, ok := e.(*query.StarExpr)
	return ok
}

func valueToLiteral(v interface{}) query.Expression {
	if v == nil {
		return &query.NullLiteral{}
	}
	switch val := v.(type) {
	case string:
		return &query.StringLiteral{Value: val}
	case StringBox:
		return &query.StringLiteral{Value: val.String()}
	case bool:
		return &query.BooleanLiteral{Value: val}
	case int64:
		// Raw keeps the integer an integer when evaluated (an aggregate
		// substituted into COALESCE(MAX(id), 0) came back as a float, which
		// drivers refuse to scan into int64, and lost digits past 2^53).
		return &query.NumberLiteral{Value: float64(val), Raw: strconv.FormatInt(val, 10)}
	case int:
		return &query.NumberLiteral{Value: float64(val), Raw: strconv.Itoa(val)}
	case uint64:
		// MAX(u) of a BIGINT UNSIGNED column past BIGINT stays exact.
		return &query.NumberLiteral{Value: float64(val), Raw: strconv.FormatUint(val, 10)}
	case query.Decimal:
		// Raw keeps the digits: exact past float64, and the scale for
		// DecimalText (a DECIMAL '2.500' substituted into HAVING was 0).
		return &query.NumberLiteral{Value: val.Float64(), Raw: string(val)}
	default:
		_ = val
		return &query.NumberLiteral{Value: toNumber(v)}
	}
}

func valueToExpr(val interface{}) query.Expression {
	if val == nil {
		return &query.NullLiteral{}
	}
	switch v := val.(type) {
	case string:
		return &query.StringLiteral{Value: v}
	case float64:
		return &query.NumberLiteral{Value: v}
	case int:
		return &query.NumberLiteral{Value: float64(v), Raw: strconv.Itoa(v)}
	case int64:
		return &query.NumberLiteral{Value: float64(v), Raw: strconv.FormatInt(v, 10)}
	case uint64:
		return &query.NumberLiteral{Value: float64(v), Raw: strconv.FormatUint(v, 10)}
	case query.Decimal:
		return &query.NumberLiteral{Value: v.Float64(), Raw: string(v)}
	case bool:
		if v {
			return &query.NumberLiteral{Value: 1, Raw: "1"}
		}
		return &query.NumberLiteral{Value: 0, Raw: "0"}
	default:
		return &query.StringLiteral{Value: ValueToStringKey(v)}
	}
}

// toUpperFast is deprecated: use util.ToUpperFast.
func toUpperFast(s string) string { return util.ToUpperFast(s) }

// toLowerFast is deprecated: use util.ToLowerFast.
func toLowerFast(s string) string { return util.ToLowerFast(s) }

// ValueToStringKey converts a value to a string for use in map keys (GROUP BY,
// DISTINCT, etc.). It returns "<nil>" for nil so that nil and empty string do
// not collide. Uses strconv for common numeric types to avoid fmt.Sprintf
// reflection overhead.
func ValueToStringKey(v interface{}) string {
	if v == nil {
		return "<nil>"
	}
	switch val := v.(type) {
	case string:
		return val
	case *string:
		if val == nil {
			return "<nil>"
		}
		return *val
	case StringBox:
		return val.String()
	case []byte:
		return string(val)
	case int64:
		return strconv.FormatInt(val, 10)
	case int:
		return strconv.Itoa(val)
	case float64:
		return query.MySQLDoubleText(val) // 1e20, as MySQL converts it
	case query.Decimal:
		return string(val)
	case bool:
		// MySQL's TRUE is 1: CONCAT(1=1) is '1'.
		if val {
			return "1"
		}
		return "0"
	case int32:
		return strconv.FormatInt(int64(val), 10)
	case int16:
		return strconv.FormatInt(int64(val), 10)
	case int8:
		return strconv.FormatInt(int64(val), 10)
	case uint:
		return strconv.FormatUint(uint64(val), 10)
	case uint64:
		return strconv.FormatUint(val, 10)
	case uint32:
		return strconv.FormatUint(uint64(val), 10)
	default:
		return fmt.Sprintf("%v", val)
	}
}

// columnValueLiteral is valueToLiteral for a value of col: a DECIMAL(p,s)
// value is written with its scale, so NEW.price in a trigger body keeps
// it (CONCAT('net=', NEW.net) is 'net=100.00', as in MySQL).
func columnValueLiteral(col *ColumnDef, v interface{}) query.Expression {
	if col != nil && col.SQLType != "" {
		if d := declaredLimitsFor(col.SQLType); d != nil && d.isDecimal {
			if f, ok := v.(float64); ok {
				if text, ok := query.FormatDecimalText(strconv.FormatFloat(f, 'f', -1, 64), d.scale); ok {
					return &query.NumberLiteral{Value: f, Raw: text}
				}
			}
			if n, ok := v.(int64); ok {
				if text, ok := query.FormatDecimalText(strconv.FormatInt(n, 10), d.scale); ok {
					return &query.NumberLiteral{Value: float64(n), Raw: text}
				}
			}
		}
	}
	return valueToLiteral(v)
}
