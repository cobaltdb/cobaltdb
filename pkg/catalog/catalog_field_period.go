package catalog

import (
	"errors"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// FIELD compares its arguments under one type, as MySQL's
// Item_func_field does: as strings only when every argument is a string,
// as integers when every one is an integer, else as doubles, so
// FIELD(2, '2x') is 1 and FIELD('a', 0) is 1 (a string reads as its
// leading number). The handler compared every argument as text.

const (
	fieldString = iota
	fieldInteger
	fieldDecimal
	fieldReal
)

func fieldArgKind(v interface{}) int {
	switch v.(type) {
	case nil, string, []byte, StringBox, query.JSONText:
		return fieldString // NULL is a string in MySQL's typing
	case int64, int, int32, uint64, bool:
		return fieldInteger
	case query.Decimal:
		return fieldDecimal
	}
	if _, ok := toFloat64(v); ok {
		return fieldReal
	}
	return fieldString
}

// fieldCompareKind is MySQL's item_cmp_type over the arguments.
func fieldCompareKind(args []interface{}) int {
	kind := fieldArgKind(args[0])
	for _, a := range args[1:] {
		k := fieldArgKind(a)
		switch {
		case k == kind:
		case kind == fieldString || k == fieldString:
			kind = fieldReal
		case kind == fieldReal || k == fieldReal:
			kind = fieldReal
		default:
			kind = fieldDecimal // an integer next to a DECIMAL
		}
	}
	return kind
}

func mysqlField(args []interface{}) int64 {
	if len(args) < 2 || args[0] == nil {
		return 0
	}
	switch fieldCompareKind(args) {
	case fieldString:
		needle := ValueToStringKey(args[0])
		for i := 1; i < len(args); i++ {
			if args[i] != nil && ValueToStringKey(args[i]) == needle {
				return int64(i)
			}
		}
	default:
		needle := arithmeticOperand(args[0])
		for i := 1; i < len(args); i++ {
			if args[i] == nil {
				continue
			}
			if compareValues(needle, arithmeticOperand(args[i])) == 0 {
				return int64(i)
			}
		}
	}
	return 0
}

// PERIOD_ADD and PERIOD_DIFF refuse a period MySQL's valid_period refuses
// (not positive, or a month part of 0 or past 12) with 1210, and compute
// months as MySQL's unsigned longs do; they returned a date for any
// number.

func validPeriod(p int64) bool {
	return p > 0 && p%100 != 0 && p%100 <= 12
}

func errPeriodArguments(fn string) error {
	return errors.New("Incorrect arguments to " + strings.ToLower(fn)) //nolint:staticcheck // MySQL's message (1210)
}

// periodToMonth is convert_period_to_month.
func periodToMonth(p uint64) uint64 {
	if p == 0 {
		return 0
	}
	year := p / 100
	if year < 100 {
		if year < 70 {
			year += 2000
		} else {
			year += 1900
		}
	}
	return year*12 + p%100 - 1
}

// monthToPeriod is convert_month_to_period.
func monthToPeriod(month uint64) uint64 {
	if month == 0 {
		return 0
	}
	year := month / 12
	if year < 100 {
		if year < 70 {
			year += 2000
		} else {
			year += 1900
		}
	}
	return year*100 + month%12 + 1
}

func periodAdd(args []interface{}) (interface{}, error) {
	p, ok1 := argInt(args, 0)
	n, ok2 := argInt(args, 1)
	if !ok1 || !ok2 {
		return nil, nil
	}
	if !validPeriod(p) {
		return nil, errPeriodArguments("PERIOD_ADD")
	}
	return int64(monthToPeriod(periodToMonth(uint64(p)) + uint64(n))), nil
}

func periodDiff(args []interface{}) (interface{}, error) {
	a, ok1 := argInt(args, 0)
	b, ok2 := argInt(args, 1)
	if !ok1 || !ok2 {
		return nil, nil
	}
	if !validPeriod(a) || !validPeriod(b) {
		return nil, errPeriodArguments("PERIOD_DIFF")
	}
	return int64(periodToMonth(uint64(a))) - int64(periodToMonth(uint64(b))), nil
}
