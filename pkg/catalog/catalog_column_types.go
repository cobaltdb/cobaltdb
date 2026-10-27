package catalog

import (
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
)

// Declared-type enforcement for numeric columns.
//
// Values used to be stored exactly as produced: an INTEGER column accepted
// 'notanumber', kept 3.9 as 3.9, and stored the float 9.223372036854776e18
// after an UPDATE overflowed BIGINT. Writes now coerce INTEGER and REAL
// columns the way MySQL's strict mode does: numeric values (and numeric
// strings) are converted, a fractional value bound for an INTEGER column is
// rounded half away from zero, and anything non-numeric, NaN/Inf or outside
// the int64 range is an error. Other column types are stored unchanged.

// enforceColumnTypes coerces row values in place to their columns' declared
// numeric types, returning an error for values that cannot be represented.
func enforceColumnTypes(table *TableDef, row []interface{}) error {
	for i, col := range table.Columns {
		if i >= len(row) || row[i] == nil {
			continue
		}
		var (
			v   interface{}
			err error
		)
		switch col.Type {
		case "INTEGER":
			v, err = coerceIntegerColumnValue(row[i])
		case "REAL":
			v, err = coerceRealColumnValue(row[i])
		default:
			continue
		}
		if err != nil {
			return fmt.Errorf("column '%s': %w", col.Name, err)
		}
		row[i] = v
	}
	return nil
}

// int64 bounds as float64: 2^63 is exactly representable, so a float f is in
// range iff -2^63 <= f < 2^63.
const (
	minInt64Float = -9223372036854775808.0
	maxInt64Bound = 9223372036854775808.0
)

func coerceIntegerColumnValue(v interface{}) (interface{}, error) {
	switch x := v.(type) {
	case int64:
		return x, nil
	case int:
		return int64(x), nil
	case int32:
		return int64(x), nil
	case int16:
		return int64(x), nil
	case int8:
		return int64(x), nil
	case uint8:
		return int64(x), nil
	case uint16:
		return int64(x), nil
	case uint32:
		return int64(x), nil
	case uint64:
		if x > math.MaxInt64 {
			return nil, fmt.Errorf("value %d is out of range for INTEGER", x)
		}
		return int64(x), nil
	case uint:
		if uint64(x) > math.MaxInt64 {
			return nil, fmt.Errorf("value %d is out of range for INTEGER", x)
		}
		return int64(x), nil
	case bool:
		if x {
			return int64(1), nil
		}
		return int64(0), nil
	case float64:
		return roundToInt64(x)
	case float32:
		return roundToInt64(float64(x))
	case json.Number:
		return coerceIntegerColumnValue(string(x))
	case []byte:
		return coerceIntegerColumnValue(string(x))
	case string:
		s := strings.TrimSpace(x)
		if i, err := strconv.ParseInt(s, 10, 64); err == nil {
			return i, nil
		}
		if f, err := strconv.ParseFloat(s, 64); err == nil {
			return roundToInt64(f)
		}
		return nil, fmt.Errorf("invalid integer value %q", x)
	}
	return nil, fmt.Errorf("invalid integer value of type %T", v)
}

func roundToInt64(f float64) (interface{}, error) {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return nil, fmt.Errorf("non-finite value %v cannot be stored", f)
	}
	r := math.Round(f)
	if r < minInt64Float || r >= maxInt64Bound {
		return nil, fmt.Errorf("value %v is out of range for INTEGER", f)
	}
	return int64(r), nil
}

func coerceRealColumnValue(v interface{}) (interface{}, error) {
	switch x := v.(type) {
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return nil, fmt.Errorf("non-finite value %v cannot be stored", x)
		}
		return x, nil
	case float32:
		return coerceRealColumnValue(float64(x))
	case bool:
		if x {
			return 1.0, nil
		}
		return 0.0, nil
	case json.Number:
		return coerceRealColumnValue(string(x))
	case []byte:
		return coerceRealColumnValue(string(x))
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(x), 64)
		if err != nil {
			return nil, fmt.Errorf("invalid real value %q", x)
		}
		return coerceRealColumnValue(f)
	}
	if i, ok := wholeInt64(v); ok {
		return float64(i), nil
	}
	return nil, fmt.Errorf("invalid real value of type %T", v)
}
