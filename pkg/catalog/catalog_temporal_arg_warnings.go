package catalog

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// MySQL warns when a date or time function cannot read its argument
// (1292 "Incorrect datetime value: 'x'" for YEAR('x'), "Truncated
// incorrect time value: 'x'" for HOUR('x'), 1411 for STR_TO_DATE), and
// its strict mode makes that warning the error of a data change: INSERT
// INTO t (d) VALUES (DATE('2024-13-01')) fails instead of storing NULL.
// The handlers returned NULL silently.

type temporalArgKind int

const (
	datetimeArg temporalArgKind = iota + 1
	timeArg
)

// temporalArgFunctions lists, per function, the kind of each argument it
// reads as a date-time or time (0: another argument).
var temporalArgFunctions = map[string][]temporalArgKind{
	"DATE": {datetimeArg}, "YEAR": {datetimeArg}, "MONTH": {datetimeArg}, "DAY": {datetimeArg},
	"DAYOFMONTH": {datetimeArg}, "DAYOFWEEK": {datetimeArg}, "DAYOFYEAR": {datetimeArg},
	"WEEKDAY": {datetimeArg}, "WEEK": {datetimeArg}, "WEEKOFYEAR": {datetimeArg},
	"YEARWEEK": {datetimeArg}, "QUARTER": {datetimeArg}, "MONTHNAME": {datetimeArg},
	"DAYNAME": {datetimeArg}, "LAST_DAY": {datetimeArg}, "TO_DAYS": {datetimeArg},
	"TO_SECONDS": {datetimeArg}, "DATE_FORMAT": {datetimeArg}, "TIMESTAMP": {datetimeArg, timeArg},
	"DATE_ADD": {datetimeArg}, "DATE_SUB": {datetimeArg}, "ADDDATE": {datetimeArg},
	"SUBDATE": {datetimeArg}, "CONVERT_TZ": {datetimeArg}, "DATEDIFF": {datetimeArg, datetimeArg},
	"TIMESTAMPDIFF": {0, datetimeArg, datetimeArg}, "TIME": {timeArg}, "HOUR": {timeArg}, "EXTRACT_TIME": {0, timeArg},
	"MINUTE": {timeArg}, "SECOND": {timeArg},
	"MICROSECOND": {timeArg}, "TIME_TO_SEC": {timeArg}, "TIMEDIFF": {timeArg, timeArg},
	"ADDTIME": {timeArg, timeArg}, "SUBTIME": {timeArg, timeArg}, "TIME_FORMAT": {timeArg},
	"UNIX_TIMESTAMP": {datetimeArg},
}

// noteTemporalArgument records MySQL's condition for a date or time
// function that returned NULL because it could not read an argument
// (noteConversion: the error of a strict data change, else a warning).
// result is what the function returned; nothing is recorded for other
// results or functions, or when an argument was NULL.
func noteTemporalArgument(funcName string, args []interface{}, result interface{}) {
	if result != nil {
		noteTruncatedTimeArguments(funcName, args)
		return
	}
	if funcName == "STR_TO_DATE" {
		if len(args) == 2 && args[0] != nil && args[1] != nil {
			noteConversion(fmt.Errorf("Incorrect datetime value: '%s' for function str_to_date", ValueToStringKey(args[0]))) //nolint:staticcheck // MySQL's message (1411)
		}
		return
	}
	kinds, ok := temporalArgFunctions[funcName]
	if !ok {
		return
	}
	for _, a := range args {
		if a == nil {
			return // NULL in, NULL out
		}
	}
	for i, kind := range kinds {
		if kind == 0 || i >= len(args) {
			continue
		}
		if n, number := timeArgNumber(args[i]); number && kind == timeArg && n > -1e10 && n < 1e10 {
			noteTimeNumber(args[i]) // HOUR(20240105): no TIME, though a date
			return
		}
		if d, isDecimal := args[i].(query.Decimal); isDecimal {
			// An exact DECIMAL is a date number: YEAR(1.0000 + 0) warns
			// with its digits.
			if _, ok := parseFlexibleTimeValue(d); !ok && kind == datetimeArg {
				noteConversion(fmt.Errorf("Incorrect datetime value: '%s'", string(d))) //nolint:staticcheck // MySQL's message (1292)
				return
			}
			continue
		}
		text, readable := temporalArgText(args[i])
		if !readable {
			continue // not a string or number (a temporal value, a bool, ...)
		}
		switch kind {
		case datetimeArg:
			if _, ok := parseFlexibleTime(text); !ok {
				noteConversion(fmt.Errorf("Incorrect datetime value: '%s'", text)) //nolint:staticcheck // MySQL's message (1292)
				return
			}
		case timeArg:
			if _, ok := parseTimeArg(args[i]); ok {
				continue
			}
			if _, ok := parseFlexibleTime(text); !ok {
				noteConversion(fmt.Errorf("Truncated incorrect time value: '%s'", text)) //nolint:staticcheck // MySQL's message (1292)
				return
			}
		}
	}
}

// temporalArgText is the text of a string or number argument a date or
// time function reads.
func temporalArgText(v interface{}) (string, bool) {
	switch x := v.(type) {
	case string:
		return x, true
	case StringBox:
		return x.String(), true
	case []byte:
		return string(x), true
	case int64, float64:
		return strings.TrimSpace(ValueToStringKey(x)), true
	}
	return "", false
}

// noteTruncatedTimeArguments records MySQL's 1292 for each string date
// or time argument read up to junk ('10:30x' is 10:30:00): HOUR('10:30x')
// warns "Truncated incorrect time value: '10:30x'", YEAR('2024-01-01x')
// "Truncated incorrect date value: '2024-01-01x'" (datetime when the part
// read has a time), the error of a strict data change.
func noteTruncatedTimeArguments(funcName string, args []interface{}) {
	kinds, ok := temporalArgFunctions[funcName]
	if !ok {
		return
	}
	for i, kind := range kinds {
		if funcName == "UNIX_TIMESTAMP" && i < len(args) {
			noteUnixTimestampNumber(args[i])
		}
		if kind == timeArg && i < len(args) {
			noteTimeNumber(args[i])
		}
		if kind == 0 || i >= len(args) || !arithmeticText(args[i]) {
			continue
		}
		full, _ := temporalArgText(args[i])
		junk, hasTime := datetimeJunk(full)
		switch {
		case kind == timeArg && junk:
			noteConversion(fmt.Errorf("Truncated incorrect time value: '%s'", full)) //nolint:staticcheck // MySQL's message (1292)
		case kind == timeArg:
			if timeTextTruncated(args[i], full) {
				noteConversion(fmt.Errorf("Truncated incorrect time value: '%s'", full)) //nolint:staticcheck // MySQL's message (1292)
			}
		case junk && hasTime:
			noteConversion(fmt.Errorf("Truncated incorrect datetime value: '%s'", full)) //nolint:staticcheck // MySQL's message (1292)
		case junk:
			noteConversion(fmt.Errorf("Truncated incorrect date value: '%s'", full)) //nolint:staticcheck // MySQL's message (1292)
		case funcName == "UNIX_TIMESTAMP":
			// UNIX_TIMESTAMP('x') is 0, not NULL, with MySQL's warning.
			if _, ok := parseFlexibleTime(full); !ok {
				noteConversion(fmt.Errorf("Incorrect datetime value: '%s'", full)) //nolint:staticcheck // MySQL's message (1292)
			}
		}
	}
}

// noteUnixTimestampNumber records MySQL's 1292 for UNIX_TIMESTAMP of a
// number that names no date (UNIX_TIMESTAMP(1), (20241301), (1.5) are 0
// with "Incorrect datetime value: '1'"; 0, the zero date, is quiet), the
// error of a strict data change.
func noteUnixTimestampNumber(v interface{}) {
	var text string
	switch x := v.(type) {
	case int64:
		if x == 0 {
			return
		}
		text = strconv.FormatInt(x, 10)
	case uint64:
		text = strconv.FormatUint(x, 10)
	case float64:
		if x == 0 {
			return
		}
		text = query.MySQLDoubleText(x)
	case query.Decimal:
		text = string(x)
	default:
		return
	}
	whole, frac := text, ""
	if i := strings.IndexByte(text, '.'); i > 0 && !strings.ContainsAny(text, "eE") {
		whole, frac = text[:i], strings.TrimRight(text[i+1:], "0")
	} else if f, isFloat := v.(float64); isFloat && f == math.Trunc(f) && math.Abs(f) < 1e18 {
		whole = strconv.FormatInt(int64(f), 10) // 1e3 is the date number 1000
	}
	_, ok := mysqlDateNumber(whole) // as unixTimestamp reads it
	if !ok {
		if n, err := strconv.ParseInt(whole, 10, 64); err == nil {
			_, ok = zeroDateNumber(n) // 1000 is 2000-10-00: 0, quietly
		}
	}
	if ok && frac != "" {
		if n, err := strconv.ParseInt(strings.TrimPrefix(whole, "-"), 10, 64); err == nil && n > 0 && n <= 99991231 {
			// A date number has no time (the zero date 0.5 is quiet): 20240101.5 is the date, cut.
			noteConversion(fmt.Errorf("Truncated incorrect date value: '%s'", text)) //nolint:staticcheck // MySQL's message (1292)
		}
		return
	}
	if !ok {
		noteConversion(fmt.Errorf("Incorrect datetime value: '%s'", text)) //nolint:staticcheck // MySQL's message (1292)
	}
}

// timeTextTruncated reports a TIME argument text MySQL reads only in
// part: junk after the time ('10:30x'), or hours past TIME's range,
// clipped to 838:59:59 ('839:00:00', '20240105').
func timeTextTruncated(v interface{}, full string) bool {
	if _, zero := parseZeroDate(v); zero && strings.ContainsAny(full, "-/") && strings.Contains(full, ":") {
		return false // a zero date's clock ('0000-00-00 10:00:00'), not '839:00:00'
	}
	d, read, ok := parseTimeArgTextUnclipped(v)
	if !ok {
		return false
	}
	if read != strings.TrimSpace(full) || d > maxTimeValue || d < -maxTimeValue {
		return true
	}
	_, clipped := pastRangeTimeDigits(strings.TrimSpace(full))
	return clipped
}

// noteTimeNumber records MySQL's 1292 for a TIME argument number below
// 1e10 that is no TIME (HOUR(20240105) and TIME(20240105.5) are NULL
// with "Truncated incorrect time value: '20240105.5'").
func noteTimeNumber(v interface{}) {
	n, number := timeArgNumber(v)
	if !number || n <= -1e10 || n >= 1e10 || timeValueReads(v) {
		return
	}
	var text string
	switch x := v.(type) {
	case int64:
		text = strconv.FormatInt(x, 10)
	case float64:
		text = query.MySQLDoubleText(x)
	default:
		text = ValueToStringKey(v)
	}
	noteConversion(fmt.Errorf("Truncated incorrect time value: '%s'", text)) //nolint:staticcheck // MySQL's message (1292)
}
