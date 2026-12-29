package catalog

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/cobaltdb/cobaltdb/pkg/query"
	"math"
	"math/big"
	"math/bits"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// maxStringResultLen caps string function results at MySQL's default
// max_allowed_packet (64 MiB, @@max_allowed_packet): past it a function
// returns NULL with warning 1301 (packetOverflow), as in MySQL.
const maxStringResultLen = 64 << 20

// packetOverflow records MySQL's warning 1301 for fn's result past
// max_allowed_packet; the result is NULL.
func packetOverflow(fn string) {
	noteWarning(fmt.Errorf("Result of %s() was larger than max_allowed_packet (%d) - truncated", strings.ToLower(fn), maxStringResultLen)) //nolint:staticcheck // MySQL's message (1301)
}

// functionHandler is a helper type for function dispatch
type functionHandler func(args []interface{}) (interface{}, error)

// functionDispatchMap maps function names to their handlers.
// This replaces the former large evaluation switch statement.
// Handlers return (value, error). The map covers scalar functions;
// aggregate, special-syntax, and fallthrough functions remain in the switch.
var scalarFunctionHandlers = map[string]functionHandler{
	"NULLIF": func(args []interface{}) (interface{}, error) {
		if len(args) != 2 {
			return nil, fmt.Errorf("NULLIF requires 2 arguments")
		}
		if args[0] == nil || args[1] == nil {
			return args[0], nil
		}
		if compareValues(args[0], args[1]) == 0 {
			return nil, nil
		}
		return args[0], nil
	},
	"ZEROBLOB": func(args []interface{}) (interface{}, error) {
		if len(args) < 1 {
			return nil, fmt.Errorf("ZEROBLOB requires 1 argument")
		}
		size, err := boundedStringSizeArg(args[0], "ZEROBLOB", maxStringResultLen)
		if err != nil {
			return nil, err
		}
		if size <= 0 {
			return "", nil
		}
		return strings.Repeat("\x00", size), nil
	},
	"RANDOM": func(args []interface{}) (interface{}, error) {
		// Use crypto/rand for cryptographic randomness
		n, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 63))
		if err != nil {
			return float64(0), nil
		}
		return float64(n.Int64()), nil
	},
	"IIF": func(args []interface{}) (interface{}, error) {
		if len(args) < 3 {
			return nil, fmt.Errorf("IIF requires 3 arguments")
		}
		cond := args[0]
		truthy := false
		if b, ok := cond.(bool); ok {
			truthy = b
		} else if f, ok := toFloat64(cond); ok {
			truthy = f != 0
		} else if cond != nil {
			truthy = true
		}
		if truthy {
			return args[1], nil
		}
		return args[2], nil
	},
	"TYPEOF": func(args []interface{}) (interface{}, error) {
		if len(args) < 1 {
			return nil, fmt.Errorf("TYPEOF requires 1 argument")
		}
		if args[0] == nil {
			return "null", nil
		}
		switch args[0].(type) {
		case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
			return "integer", nil
		case float64:
			f := args[0].(float64)
			if f == float64(int64(f)) {
				return "integer", nil
			}
			return "real", nil
		case float32:
			f := float64(args[0].(float32))
			if f == float64(int64(f)) {
				return "integer", nil
			}
			return "real", nil
		case string:
			return "text", nil
		case bool:
			return "integer", nil
		default:
			return "text", nil
		}
	},
	"TIME":     timeFunc,
	"DATETIME": dateTimeFunc("2006-01-02 15:04:05"),
	"NOW": func(args []interface{}) (interface{}, error) {
		return clockNow().Format("2006-01-02 15:04:05"), nil
	},
	"CURRENT_TIMESTAMP": func(args []interface{}) (interface{}, error) {
		return clockNow().Format("2006-01-02 15:04:05"), nil
	},
	"CURRENT_TIME": func(args []interface{}) (interface{}, error) {
		return clockNow().Format("15:04:05"), nil
	},
	"CURRENT_DATE": func(args []interface{}) (interface{}, error) {
		return clockNow().Format("2006-01-02"), nil
	},
	"STRFTIME": func(args []interface{}) (interface{}, error) {
		if len(args) < 2 || args[0] == nil || args[1] == nil {
			return nil, nil
		}
		t, ok := parseFlexibleTimeValue(args[1])
		if !ok {
			return nil, nil
		}
		return applyStrftime(ValueToStringKey(args[0]), t), nil
	},
	"GROUP_CONCAT": func(args []interface{}) (interface{}, error) {
		if len(args) >= 1 && args[0] != nil {
			return ValueToStringKey(args[0]), nil
		}
		return nil, nil
	},
	"MIN": func(args []interface{}) (interface{}, error) {
		return scalarMinMax(args, false), nil
	},
	"MAX": func(args []interface{}) (interface{}, error) {
		return scalarMinMax(args, true), nil
	},
	"DATE": dateTimeFunc("2006-01-02"),
	"JULIANDAY": func(args []interface{}) (interface{}, error) {
		if len(args) < 1 || args[0] == nil {
			return nil, nil
		}
		t, ok := parseModifiedTimeValue(args[0], args[1:])
		if !ok {
			return nil, nil
		}
		for _, m := range args[1:] {
			if m == nil {
				return nil, nil
			}
			var err error
			if t, err = applyDateModifier(t, ValueToStringKey(m)); err != nil {
				return nil, err
			}
		}
		// Julian day 2440587.5 is the unix epoch.
		return float64(t.UnixNano())/float64(24*time.Hour) + 2440587.5, nil
	},
	"YEAR":       dateFieldFunc(func(t time.Time) int64 { return int64(t.Year()) }, "YEAR"),
	"MONTH":      dateFieldFunc(func(t time.Time) int64 { return int64(t.Month()) }, "MONTH"),
	"DAY":        dateFieldFunc(func(t time.Time) int64 { return int64(t.Day()) }, "DAY"),
	"DAYOFMONTH": dateFieldFunc(func(t time.Time) int64 { return int64(t.Day()) }, "DAY"),
	"HOUR":       timeFieldFunc(time.Hour, 0, func(t time.Time) int64 { return int64(t.Hour()) }, "HOUR"),
	"MINUTE":     timeFieldFunc(time.Minute, 60, func(t time.Time) int64 { return int64(t.Minute()) }, "MINUTE"),
	"SECOND":     timeFieldFunc(time.Second, 60, func(t time.Time) int64 { return int64(t.Second()) }, "SECOND"),
	"DAYOFYEAR":  dateFieldFunc(func(t time.Time) int64 { return int64(mysqlYearDay(t)) }),
	// MySQL DAYOFWEEK: 1=Sunday..7=Saturday; WEEKDAY: 0=Monday..6=Sunday.
	"DAYOFWEEK": dateFieldFunc(func(t time.Time) int64 { return int64(mysqlWeekdayOf(t)) + 1 }),
	"WEEKDAY":   dateFieldFunc(func(t time.Time) int64 { return int64((int(mysqlWeekdayOf(t)) + 6) % 7) }),
	"DATE_ADD":  dateAddDays(1),
	"DATE_SUB":  dateAddDays(-1),
	// MySQL session/metadata functions (commonly used by ORMs and clients).
	"VERSION": func(args []interface{}) (interface{}, error) {
		return MySQLServerVersion, nil
	},
	// The engine has one database; a session that selected a name (USE,
	// the MySQL handshake) substitutes it at parse time, and calls kept
	// in a view's definition read the bound session's values.
	"DATABASE":      sessionFunction("database", DefaultSchemaName),
	"SCHEMA":        sessionFunction("database", DefaultSchemaName),
	"CONNECTION_ID": sessionFunction("connection_id", int64(1)),
	"USER":          sessionFunction("session_user", "root@localhost"),
	"CURRENT_USER":  sessionFunction("current_user", "root@localhost"),
	"SESSION_USER":  sessionFunction("session_user", "root@localhost"),
	"SYSTEM_USER":   sessionFunction("session_user", "root@localhost"),
	"DATEDIFF": func(args []interface{}) (interface{}, error) {
		// DATEDIFF(end, start) -> whole days between (MySQL: arg1 - arg2).
		if len(args) < 2 || args[0] == nil || args[1] == nil {
			return nil, nil
		}
		a, aok := parseFlexibleTimeValue(args[0])
		b, bok := parseFlexibleTimeValue(args[1])
		if !aok || !bok {
			return nil, nil
		}
		// Day numbers, not a time.Duration: a Duration spans only 292
		// years (DATEDIFF('9999-12-31', '1970-01-01') came out 106751).
		return toDays(a) - toDays(b), nil
	},
}

// dateAddDays builds a handler for DATE_ADD/DATE_SUB in the simple
// `(date, days)` form. sign is +1 for ADD and -1 for SUB. The result keeps the
// date-only format for a date input and includes time for a datetime input.
func dateAddDays(sign int) functionHandler {
	return func(args []interface{}) (interface{}, error) {
		if len(args) < 2 || args[0] == nil || args[1] == nil {
			return nil, nil
		}
		s := ValueToStringKey(args[0])
		if iv, isInterval := args[1].(query.IntervalValue); isInterval {
			op := query.TokenPlus
			if sign < 0 {
				op = query.TokenMinus
			}
			if v, ok := applyIntervalToTime(s, iv, op); ok {
				return v, nil // DATE_ADD of a TIME
			}
		}
		t, ok := parseFlexibleTimeValue(args[0])
		if !ok {
			return nil, nil
		}
		var res time.Time
		timeUnit := false
		// MySQL form: DATE_ADD(date, INTERVAL n unit). The bare (date, days) form
		// is kept for backward compatibility.
		if iv, isInterval := args[1].(query.IntervalValue); isInterval {
			res = applyInterval(t, iv, sign)
			timeUnit = intervalUnitHasTime(iv.Unit)
		} else {
			days, ok := toFloat64(args[1])
			if !ok {
				return nil, nil
			}
			res = t.AddDate(0, 0, sign*int(days))
		}
		if dateOutOfRange(res) {
			noteWarning(errDatetimeFieldOverflow)
			return nil, nil
		}
		iv, isInterval := args[1].(query.IntervalValue)
		// Preserve a date-only result when the input had no time component and
		// the interval unit did not introduce one.
		if junk, hasTime := datetimeJunk(s); (len(s) <= 10 || junk && !hasTime) && !timeUnit {
			return yearZeroDayResult(res.Format("2006-01-02"), iv, isInterval), nil
		}
		// Fractional seconds survive, as in MySQL: a DATETIME(6) value
		// plus one second keeps its microseconds (they were dropped).
		return yearZeroDayResult(formatIntervalResult(res, s, iv), iv, isInterval), nil
	}
}

// allDigitsString reports whether s is a non-empty run of digits.
func allDigitsString(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// applyInterval offsets t by an INTERVAL value; sign is +1 for ADD, -1 for SUB.
// An amount no date can take gives a time past year 9999 (dateOutOfRange):
// INTERVAL 9000000000 MINUTE overflowed a time.Duration and gave a date in
// 2183.
func applyInterval(t time.Time, iv query.IntervalValue, sign int) time.Time {
	if iv.N == math.MinInt64 {
		return intervalOverflow
	}
	n := int64(sign) * iv.N
	switch iv.Unit {
	case "MICROSECOND":
		return addTimeUnits(t, n, 86400e6, time.Microsecond)
	case "SECOND":
		return addTimeUnits(t, n, 86400, time.Second)
	case "MINUTE":
		return addTimeUnits(t, n, 1440, time.Minute)
	case "HOUR":
		return addTimeUnits(t, n, 24, time.Hour)
	case "DAY":
		return addIntervalDays(t, n)
	case "WEEK":
		if n > maxIntervalDays/7 || n < -maxIntervalDays/7 {
			return intervalOverflow
		}
		return addIntervalDays(t, 7*n)
	case "MONTH":
		return addIntervalMonths(t, n)
	case "QUARTER":
		if n > maxIntervalMonths/3 || n < -maxIntervalMonths/3 {
			return intervalOverflow
		}
		return addIntervalMonths(t, 3*n)
	case "YEAR":
		if n > maxIntervalMonths/12 || n < -maxIntervalMonths/12 {
			return intervalOverflow
		}
		return addIntervalMonths(t, 12*n)
	}
	if query.IsCompoundIntervalUnit(iv.Unit) {
		if iv.Months != 0 {
			t = addIntervalMonths(t, int64(sign)*iv.Months)
		}
		return addTimeUnits(t, int64(sign)*iv.Micros, 86400e6, time.Microsecond)
	}
	return t
}

// Interval amounts past these leave every date's range (10,000 years).
const (
	maxIntervalDays   = 3700000
	maxIntervalMonths = 130000
)

// intervalOverflow is a time dateOutOfRange refuses.
var intervalOverflow = time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)

// addIntervalDays adds n days to t, out of range past maxIntervalDays.
// It counts MySQL's day numbers (calc_daynr), whose year 0 has 365 days,
// not Go's calendar, whose year 0 is a leap year: '0000-01-01' + INTERVAL
// 365 DAY is '0001-01-01'. A day number of year 0 (up to 365) is a date
// in year 0, which yearZeroDayResult writes as 0000-00-00, and day 0 is
// one too ('0000-01-01' - INTERVAL 1 DAY is '0000-00-00'); below it the
// result is out of range.
func addIntervalDays(t time.Time, n int64) time.Time {
	if n > maxIntervalDays || n < -maxIntervalDays || dateOutOfRange(t) {
		return intervalOverflow
	}
	if t.Year() > 0 && t.Year()+int(n/366) > 1 && t.Year()+int(n/365) > 1 {
		return t.AddDate(0, 0, int(n)) // the calendars agree from year 1
	}
	dn := int64(mysqlDayNumber(t.Year(), int(t.Month()), t.Day())) + n
	h, m, sec := t.Clock()
	switch {
	case dn < 0:
		return intervalOverflow
	case dn <= 365:
		return time.Date(0, 1, 1, h, m, sec, t.Nanosecond(), t.Location())
	}
	return time.Date(1, 1, 1, h, m, sec, t.Nanosecond(), t.Location()).AddDate(0, 0, int(dn-366))
}

// addIntervalMonths adds n months to t, out of range past
// maxIntervalMonths.
func addIntervalMonths(t time.Time, n int64) time.Time {
	if n > maxIntervalMonths || n < -maxIntervalMonths || dateOutOfRange(t) {
		return intervalOverflow
	}
	return addMonthsClamped(t, int(n))
}

// addTimeUnits adds n units of length unit (perDay of them in a day) as
// whole days plus the rest, so no time.Duration overflows.
func addTimeUnits(t time.Time, n, perDay int64, unit time.Duration) time.Time {
	// The rest of a day moves the time of day, carrying into the days, so
	// the day arithmetic stays on MySQL's day numbers: '0000-01-01
	// 10:00:00' - INTERVAL 11 HOUR is '0000-00-00 23:00:00'.
	days := n / perDay
	h, m, sec := t.Clock()
	tod := time.Duration(h)*time.Hour + time.Duration(m)*time.Minute + time.Duration(sec)*time.Second + time.Duration(t.Nanosecond())
	tod += time.Duration(n%perDay) * unit
	for tod < 0 {
		tod += 24 * time.Hour
		days--
	}
	for tod >= 24*time.Hour {
		tod -= 24 * time.Hour
		days++
	}
	base := addIntervalDays(time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, t.Location()), days)
	if dateOutOfRange(base) {
		return base
	}
	return base.Add(tod)
}

// dateOutOfRange reports a result MySQL cannot hold (year past 9999 or
// before 0): DATE_ADD returns NULL for it.
func dateOutOfRange(t time.Time) bool {
	return t.Year() > 9999 || t.Year() < 0
}

// addMonthsClamped adds months to t with MySQL end-of-month semantics: if the
// original day exceeds the target month's length it clamps to the last day
// (e.g. 2020-01-31 + 1 MONTH = 2020-02-29), instead of Go's AddDate rollover
// (which would yield 2020-03-02).
func addMonthsClamped(t time.Time, months int) time.Time {
	y, m, d := t.Date()
	total := int(m) - 1 + months
	ty := y + total/12
	tm := total % 12
	if tm < 0 {
		tm += 12
		ty--
	}
	targetMonth := time.Month(tm + 1)
	// Last day of the target month: day 0 of the following month.
	lastDay := time.Date(ty, targetMonth+1, 0, 0, 0, 0, 0, t.Location()).Day()
	if d > lastDay {
		d = lastDay
	}
	return time.Date(ty, targetMonth, d, t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), t.Location())
}

// intervalUnitHasTime reports whether a unit introduces a sub-day (time) component.
func intervalUnitHasTime(unit string) bool {
	switch unit {
	case "MICROSECOND", "SECOND", "MINUTE", "HOUR":
		return true
	}
	return query.CompoundIntervalHasTime(unit)
}

// applyIntervalToValue applies an INTERVAL to a date/datetime value for the +/-
// operators. Returns NULL for an unparseable date (MySQL yields NULL).
func applyIntervalToValue(dateVal interface{}, iv query.IntervalValue, op query.TokenType) (interface{}, error) {
	s := ValueToStringKey(dateVal)
	if v, ok := applyIntervalToTime(s, iv, op); ok {
		return v, nil
	}
	t, ok := parseFlexibleTime(s)
	if !ok {
		if isTextValue(dateVal) {
			noteConversion(fmt.Errorf("Incorrect datetime value: '%s'", s)) //nolint:staticcheck // MySQL's message (1292)
		}
		return nil, nil
	}
	sign := 1
	if op == query.TokenMinus {
		sign = -1
	}
	res := applyInterval(t, iv, sign)
	if dateOutOfRange(res) {
		noteWarning(errDatetimeFieldOverflow)
		return nil, nil
	}
	if len(s) <= 10 && !intervalUnitHasTime(iv.Unit) {
		return yearZeroDayResult(res.Format("2006-01-02"), iv, true), nil
	}
	return yearZeroDayResult(formatIntervalResult(res, s, iv), iv, true), nil
}

// yearZeroDayResult is MySQL's date part of a day-count result in year 0:
// interval arithmetic of days and shorter units goes through day numbers,
// and get_date_from_daynr answers day numbers of year 0 with 0000-00-00
// (DATE_SUB('0001-01-01', INTERVAL 1 DAY) is '0000-00-00', + INTERVAL 1
// HOUR of '0000-06-01' '0000-00-00 01:00:00'). Month units keep the date.
func yearZeroDayResult(out string, iv query.IntervalValue, isInterval bool) string {
	if !strings.HasPrefix(out, "0000-") || len(out) < 10 {
		return out
	}
	if isInterval {
		switch iv.Unit {
		case "MONTH", "QUARTER", "YEAR", "YEAR_MONTH":
			return out
		}
	}
	return "0000-00-00" + out[10:]
}

// applyIntervalToTime is TIME + INTERVAL of a time unit (a TIME column:
// '-12:30:00.50' + INTERVAL 1 HOUR is '-11:30:00.50', as in MySQL; it was
// NULL). A result outside TIME's range is NULL with MySQL's warning 1441.
// Day and longer units, and text that is no time, are left to the
// date-time arithmetic (ok false).
func applyIntervalToTime(s string, iv query.IntervalValue, op query.TokenType) (interface{}, bool) {
	if !temporalTimeShape.MatchString(s) || iv.TypeKnown && !iv.Typed {
		return nil, false // a string is read as a date-time
	}
	var step time.Duration
	switch iv.Unit {
	case "MICROSECOND":
		step = time.Duration(iv.N) * time.Microsecond
	case "SECOND":
		step = time.Duration(iv.N) * time.Second
	case "MINUTE":
		step = time.Duration(iv.N) * time.Minute
	case "HOUR":
		step = time.Duration(iv.N) * time.Hour
	default:
		if !query.IsCompoundIntervalUnit(iv.Unit) || iv.Months != 0 || strings.HasPrefix(iv.Unit, "DAY") {
			return nil, false
		}
		step = time.Duration(iv.Micros) * time.Microsecond
	}
	d, ok := parseTimeValue(s)
	if !ok {
		return nil, false
	}
	if op == query.TokenMinus {
		step = -step
	}
	frac := 0
	if dot := strings.LastIndexByte(s, '.'); dot >= 0 {
		frac = len(s) - dot - 1
	}
	switch {
	case iv.ScaleKnown && iv.Typed:
		// MySQL's result keeps the larger of the TIME's and the
		// interval's decimals: TIME(3) + INTERVAL 1.5 SECOND is TIME(3).
		frac = max(frac, iv.Scale)
	case strings.Contains(iv.Unit, "MICROSECOND"):
		frac = 6
	}
	const maxTime = 838*time.Hour + 59*time.Minute + 59*time.Second
	if r := d + step; r > maxTime || r < -maxTime {
		// '838:59:59' + INTERVAL 1 SECOND is NULL, not '838:59:59'.
		noteWarning(errTimeFieldOverflow)
		return nil, true
	}
	return formatTimeFrac(d+step, frac), true
}

// errDatetimeFieldOverflow is MySQL's warning 1441 for a date-time result
// past year 9999 or before year 0.
var errDatetimeFieldOverflow = errors.New("Datetime function: datetime field overflow") //nolint:staticcheck // MySQL's message (1441)

// errTimeFieldOverflow is MySQL's warning 1441.
var errTimeFieldOverflow = errors.New("Datetime function: time field overflow") //nolint:staticcheck // MySQL's message (1441)

// formatTimeFrac is formatTimeValue with exactly frac fractional digits
// (a TIME(2) value keeps two, as in MySQL).
func formatTimeFrac(d time.Duration, frac int) string {
	out := formatTimeValue(d.Truncate(time.Second))
	if d < 0 && d > -time.Second && d.Truncate(time.Second) == 0 {
		out = "-" + out // -00:00:00.5
	}
	if frac <= 0 {
		return out
	}
	if frac > 6 {
		frac = 6
	}
	rem := d % time.Second
	if rem < 0 {
		rem = -rem
	}
	digits := fmt.Sprintf("%09d", int64(rem))[:frac]
	return out + "." + digits
}

// formatIntervalResult writes a date-time an INTERVAL produced from the
// text s with s's fractional digits (a DATETIME(3) value keeps three, as
// in MySQL), six for a MICROSECOND interval, else none.
func formatIntervalResult(res time.Time, s string, iv query.IntervalValue) string {
	frac := 0
	if dot := strings.LastIndexByte(s, '.'); dot > 10 && allDigitsString(s[dot+1:]) {
		frac = len(s) - dot - 1
	}
	switch {
	case iv.ScaleKnown && iv.Typed:
		// A DATE/DATETIME operand: MySQL's result keeps the larger of its
		// and the interval's decimals (DATETIME + INTERVAL '1' SECOND
		// shows six digits, + INTERVAL 1.5 SECOND one).
		frac = max(frac, iv.Scale)
	case iv.ScaleKnown:
		// A string operand gives a string, with six digits when it has
		// microseconds and none otherwise.
		frac = 0
		if res.Nanosecond() != 0 {
			frac = 6
		}
	}
	if frac > 0 && strings.Contains(iv.Unit, "MICROSECOND") && !iv.FracSecond && !iv.ScaleKnown {
		frac = 6 // DATETIME(3) + INTERVAL 1 MICROSECOND is DATETIME(6)
	}
	if frac == 0 && res.Nanosecond() != 0 && !iv.ScaleKnown {
		// A result with microseconds shows six digits, one without
		// none (MySQL: '2024-01-01' + INTERVAL 1000000 MICROSECOND is
		// '2024-01-01 00:00:01', + INTERVAL 1.5 SECOND '... 00:00:01.500000').
		frac = 6
	}
	if frac > 6 {
		frac = 6
	}
	if frac > 0 {
		return res.Format("2006-01-02 15:04:05." + strings.Repeat("0", frac))
	}
	return res.Format("2006-01-02 15:04:05")
}

// dateFieldFunc builds a scalar handler that parses arg0 as a date/time and
// extracts an integer field. Returns NULL on a missing or unparseable argument.
// timeFieldFunc is HOUR, MINUTE or SECOND: the field of a TIME value, which
// may be negative or past 24 hours (HOUR('-01:00:00') is 1, HOUR('100:00:00')
// is 100), or of a date/datetime. unit is the field's duration and modulo
// the value it wraps at (0: never).
func timeFieldFunc(unit time.Duration, modulo int64, fromDate func(t time.Time) int64, name string) functionHandler {
	byDate := dateFieldFunc(fromDate, name) // a zero date's clock: HOUR('0000-00-00 10:00:00') is 10
	byNumber := dateFieldFunc(fromDate)     // HOUR(20240500101112) is NULL
	return func(args []interface{}) (interface{}, error) {
		if len(args) < 1 || args[0] == nil {
			return nil, nil
		}
		var d time.Duration
		ok := false
		if arithmeticText(args[0]) && dateOnlyTimeRe.MatchString(strings.TrimSpace(ValueToStringKey(args[0]))) {
			// Date text is a time to MySQL's get_time, read by its
			// leading number: MINUTE('2024-02-29') is 20 (00:20:24); a
			// DATE value arrives as midnight (query.dateAsMidnight).
			d, ok = parseTimeArg(args[0])
		} else {
			d, ok = parseTimeValue(args[0])
		}
		if !ok && arithmeticText(args[0]) {
			d, ok = pastRangeTimeDigits(strings.TrimSpace(ValueToStringKey(args[0]))) // HOUR('20240101') is 838
		}
		if ok {
			if d < 0 {
				d = -d
			}
			if d > maxTimeValue {
				d = maxTimeValue // HOUR('839:00:00') is 838, as MySQL clips the TIME
			}
			n := int64(d / unit)
			if modulo > 0 {
				n %= modulo
			}
			return n, nil
		}
		if _, isDate := parseFlexibleTimeValue(args[0]); !isDate {
			if _, zero := parseZeroDate(args[0]); !zero {
				// A time before junk: HOUR('1:2:3abc') is 1 (parseTimeArg).
				if d, ok := parseTimeArg(args[0]); ok {
					if d < 0 {
						d = -d
					}
					n := int64(d / unit)
					if modulo > 0 {
						n %= modulo
					}
					return n, nil
				}
			}
		}
		if n, number := timeArgNumber(args[0]); number {
			if n > -1e10 && n < 1e10 {
				// A number below 1e10 that is no TIME is none, as MySQL's
				// number_to_time reads it: SECOND(323032342) and
				// HOUR(20240105.5) are NULL.
				return nil, nil
			}
			return byNumber(args)
		}
		return byDate(args)
	}
}

// timeArgNumber is a number argument's value for the TIME functions'
// range check (int64, DOUBLE or DECIMAL).
func timeArgNumber(v interface{}) (float64, bool) {
	switch n := v.(type) {
	case int64:
		return float64(n), true
	case float64:
		return n, true
	case query.Decimal:
		return n.Float64(), true
	}
	return 0, false
}

func dateFieldFunc(extract func(t time.Time) int64, zeroName ...string) functionHandler {
	return func(args []interface{}) (interface{}, error) {
		if len(args) < 1 || args[0] == nil {
			return nil, nil
		}
		t, ok := parseFlexibleTimeValue(args[0])
		if !ok {
			if len(zeroName) > 0 {
				if v, isZero := zeroDateField(zeroName[0], args[0]); isZero {
					return v, nil // YEAR('0000-00-00') is 0
				}
			}
			return nil, nil
		}
		return extract(t), nil
	}
}

// parseFlexibleTime parses common date/datetime string forms (and the SQLite
// "now" keyword / unix epoch seconds) into a time.Time. Returns false if the
// input is not a recognizable temporal value.
func parseFlexibleTime(s string) (time.Time, bool) {
	t, ok := parseFlexibleTimeAny(s)
	if ok && t.Year() == 0 && t.Month() == time.February && t.Day() == 29 {
		return time.Time{}, false // MySQL's year 0 is no leap year
	}
	return t, ok
}

func parseFlexibleTimeAny(s string) (time.Time, bool) {
	return parseFlexibleTimeDigits(s, false)
}

// parseFlexibleTimeDigits is parseFlexibleTimeAny, keeping a fraction's
// digits past microseconds when keepNanos is set (TIME() rounds the time
// of day alone: TIME('2024-01-01 23:59:59.9999995') is 24:00:00.000000).
func parseFlexibleTimeDigits(s string, keepNanos bool) (time.Time, bool) {
	s = strings.TrimSpace(s)
	if s == "" {
		return time.Time{}, false
	}
	if strings.EqualFold(s, "now") {
		return time.Now().UTC(), true
	}
	formats := []string{
		"2006-01-02 15:04:05.999999999",
		"2006-01-02T15:04:05.999999999",
		"2006-01-02 15:04:05",
		"2006-01-02T15:04:05",
		"2006-01-02 15:04",
		"2006-01-02",
		// Non-zero-padded month/day ('2024-1-2'), which CAST(... AS DATE)
		// used to leave unnormalized so dates compared as strings.
		"2006-1-2 15:04:05",
		"2006-1-2",
		"2006/01/02 15:04:05",
		"2006/01/02",
		// No "2006" or "2006-01": MySQL reads '2024' and '2024-01' as no
		// date, and the integer 1231 as the date number 2000-12-31. No
		// "15:04:05" either: a time alone is no date (DATE('10:30:00') is
		// NULL, it was 0000-01-01); TIME functions read it with
		// parseTimeValue.
		time.RFC3339,
	}
	for _, f := range formats {
		if t, err := time.Parse(f, s); err == nil {
			if t.Nanosecond()%1000 != 0 && !keepNanos {
				// Past six digits a fraction rounds to microseconds, as
				// MySQL's str_to_datetime does: DATE('2024-01-01
				// 23:59:59.9999995') is 2024-01-02.
				t = t.Round(time.Microsecond)
			}
			return t, true
		}
	}
	if t, ok := parseDelimitedDate(s); ok {
		return t, true
	}
	if t, ok := strToDatetimeFallback(s); ok {
		return t, true // '1.2.3' is 2001-02-03, '1-2-3' 0001-02-03
	}
	if t, ok := parseTruncatedDatetime(s); ok {
		return t, true // '2024-01-01x': the date-time before the junk
	}
	if _, err := strconv.ParseInt(s, 10, 64); err == nil {
		// MySQL reads an integer as a date number, [YY]YYMMDD[hhmmss]
		// (DATE_ADD(20240101, INTERVAL 1 DAY) is 2024-01-02, DATE(101) is
		// 2000-01-01) and anything else (DATE(1), DATE_ADD(0, ...)) as no
		// date. Integers used to be read as Unix seconds (1970-01-01);
		// SQLite's 'unixepoch' modifier keeps that reading
		// (parseModifiedTimeValue).
		return mysqlDateNumber(s)
	}
	if t, ok := fractionalDateNumber(s); ok {
		return t, true
	}
	return time.Time{}, false
}

// fractionalDateNumber reads a date number with a fraction, as MySQL's
// number_to_datetime does: the integer part is the date number
// (YEAR(20240101.5) is 2024, it was NULL) and the fraction is the
// microseconds of a YYYYMMDDhhmmss one, rounded to six digits
// (TIMESTAMP(20240101123045.1234567) is 12:30:45.123457); a date-only
// number drops it.
func fractionalDateNumber(s string) (time.Time, bool) {
	dot := strings.IndexByte(s, '.')
	if dot <= 0 || dot == len(s)-1 {
		return time.Time{}, false
	}
	whole, frac := s[:dot], s[dot+1:]
	if strings.Trim(whole, "0123456789") != "" || strings.Trim(frac, "0123456789") != "" {
		return time.Time{}, false
	}
	t, ok := mysqlDateNumber(whole)
	if !ok {
		return time.Time{}, false
	}
	if n, err := strconv.ParseInt(whole, 10, 64); err != nil || n <= 99991231 {
		return t, true
	}
	digits := (frac + "0000000")[:7]
	micro, _ := strconv.Atoi(digits[:6])
	if digits[6] >= '5' {
		micro++
	}
	return t.Add(time.Duration(micro) * time.Microsecond), true
}

// delimitedDateRe is MySQL's relaxed date-time: any punctuation between
// the date parts ('2006.1.1', '2024/1/2'), two- or four-digit years.
var delimitedDateRe = regexp.MustCompile(`^(\d{2}|\d{4})[^\d\s](\d{1,2})[^\d\s](\d{1,2})(?:[ T](\d{1,2})[^\d\s](\d{1,2})(?:[^\d\s](\d{1,2})(\.\d{1,9})?)?)?$`)

// parseDelimitedDate reads the relaxed forms MySQL accepts for a date or
// date-time: CAST('2006.1.1' AS DATE) and YEAR('98-02-03') (a two-digit
// year 00-69 is 20xx, 70-99 19xx). Impossible dates are refused.
func parseDelimitedDate(s string) (time.Time, bool) {
	m := delimitedDateRe.FindStringSubmatch(s)
	if m == nil {
		return time.Time{}, false
	}
	num := func(x string) int { n, _ := strconv.Atoi(x); return n }
	y := num(m[1])
	if len(m[1]) == 2 {
		if y < 70 {
			y += 2000
		} else {
			y += 1900
		}
	}
	mo, d := num(m[2]), num(m[3])
	var h, mi, sec, ns int
	if m[4] != "" {
		h, mi, sec = num(m[4]), num(m[5]), num(m[6])
		if f := m[7]; f != "" {
			ns = num((f[1:] + "000000000")[:9])
		}
	}
	if mo < 1 || mo > 12 || d < 1 || h > 23 || mi > 59 || sec > 59 {
		return time.Time{}, false
	}
	t := time.Date(y, time.Month(mo), d, h, mi, sec, ns, time.UTC)
	if t.Day() != d {
		return time.Time{}, false // 2024-02-30
	}
	return t, true
}

// parseModifiedTimeValue parses the value of DATE/DATETIME/TIME/JULIANDAY
// (v, modifiers...): with SQLite's 'unixepoch' modifier a number is Unix
// seconds; otherwise as parseFlexibleTime.
func parseModifiedTimeValue(v interface{}, mods []interface{}) (time.Time, bool) {
	for _, m := range mods {
		if m != nil && strings.EqualFold(strings.TrimSpace(ValueToStringKey(m)), "unixepoch") {
			f, ok := toFloat64(v)
			if !ok {
				if s, isStr := toString(v); isStr {
					parsed, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
					if err != nil {
						return time.Time{}, false
					}
					f = parsed
				} else {
					return time.Time{}, false
				}
			}
			sec := math.Floor(f)
			return time.Unix(int64(sec), int64((f-sec)*1e9)).UTC(), true
		}
	}
	return parseFlexibleTimeValue(v)
}

// mysqlDateNumber parses an integer as MySQL's number_to_datetime does:
// YYMMDD (two-digit years 70-99 are 19xx, 00-69 20xx; shorter numbers
// are YYMMDD with leading zeros, so 101 is 2000-01-01), YYYYMMDD,
// YYMMDDhhmmss or YYYYMMDDhhmmss. ok is false for a number in none of
// those ranges (0, 1, 100, negatives) or an invalid date.
func mysqlDateNumber(digits string) (time.Time, bool) {
	if strings.HasPrefix(digits, "-") || strings.HasPrefix(digits, "+") {
		return time.Time{}, false
	}
	n, err := strconv.ParseInt(digits, 10, 64)
	if err != nil || n < 101 {
		return time.Time{}, false
	}
	switch {
	case n <= 691231:
		n = (n + 20000000) * 1000000
	case n < 700101:
		return time.Time{}, false
	case n <= 991231:
		n = (n + 19000000) * 1000000
	case n < 10000101:
		return time.Time{}, false
	case n <= 99991231:
		n *= 1000000
	case n < 101000000:
		return time.Time{}, false
	case n <= 691231235959:
		n += 20000000000000
	case n < 700101000000:
		return time.Time{}, false
	case n <= 991231235959:
		n += 19000000000000
	case n > 99991231235959:
		return time.Time{}, false
	}
	t, err := time.Parse("20060102150405", fmt.Sprintf("%014d", n))
	return t, err == nil
}

// dateTimeFunc builds DATE/DATETIME/TIME(value, modifier...): the value is
// parsed, SQLite-style modifiers are applied in order, and the result is
// formatted with layout. Modifiers used to be ignored, so
// DATE('2024-01-31', '+1 month') returned the input date unchanged.
func dateTimeFunc(layout string) func(args []interface{}) (interface{}, error) {
	return func(args []interface{}) (interface{}, error) {
		if len(args) < 1 || args[0] == nil {
			return nil, nil
		}
		// A value that is not a date is NULL, as in MySQL and SQLite; it
		// used to be returned unchanged, so DATE('2024-13-01') looked valid.
		t, ok := parseModifiedTimeValue(args[0], args[1:])
		if !ok {
			_, number := args[0].(int64) // DATE(0) and DATE(FALSE) are NULL in MySQL
			switch args[0].(type) {
			case bool, float64: // DATE(FALSE), DATE(1e3): no zero date
				number = true
			}
			if z, isZero := parseZeroDate(args[0]); isZero && len(args) == 1 && layout == "2006-01-02" {
				// DATE('0000-00-00 ...'), DATE(20240100): a session's
				// NO_ZERO_DATE / NO_ZERO_IN_DATE make it NULL, as in MySQL.
				if mode, bound := zeroDateModeBound(); bound {
					if mode.refuses(z) {
						return nil, nil
					}
					return fmt.Sprintf("%04d-%02d-%02d", z.year, z.month, z.day), nil
				}
				if !number {
					return fmt.Sprintf("%04d-%02d-%02d", z.year, z.month, z.day), nil
				}
			}
			return nil, nil
		}
		for _, m := range args[1:] {
			if m == nil {
				return nil, nil
			}
			var err error
			if t, err = applyDateModifier(t, ValueToStringKey(m)); err != nil {
				return nil, err
			}
		}
		return t.Format(layout), nil
	}
}

// applyDateModifier applies one SQLite date modifier: "+N unit" / "-N unit"
// (unit: second, minute, hour, day, month, year, singular or plural) or
// "start of day|month|year". Unknown modifiers are an error rather than being
// ignored.
func applyDateModifier(t time.Time, mod string) (time.Time, error) {
	m := strings.ToLower(strings.Join(strings.Fields(mod), " "))
	switch m {
	case "start of day":
		return time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, t.Location()), nil
	case "start of month":
		return time.Date(t.Year(), t.Month(), 1, 0, 0, 0, 0, t.Location()), nil
	case "start of year":
		return time.Date(t.Year(), time.January, 1, 0, 0, 0, 0, t.Location()), nil
	case "unixepoch", "utc":
		// Numbers already parse as unix seconds and times are UTC.
		return t, nil
	case "localtime":
		local := t.In(time.Local)
		return time.Date(local.Year(), local.Month(), local.Day(), local.Hour(),
			local.Minute(), local.Second(), local.Nanosecond(), time.UTC), nil
	}
	parts := strings.Fields(m)
	if len(parts) == 2 && parts[0] == "weekday" {
		// weekday N: the next day (or this one) that is weekday N, 0 = Sunday.
		if n, err := strconv.Atoi(parts[1]); err == nil && n >= 0 && n <= 6 {
			return t.AddDate(0, 0, (n-int(t.Weekday())+7)%7), nil
		}
	}
	if len(parts) == 2 {
		n, err := strconv.ParseFloat(parts[0], 64)
		if err == nil && !math.IsNaN(n) && !math.IsInf(n, 0) {
			unit := strings.TrimSuffix(parts[1], "s")
			whole := int(n)
			switch unit {
			case "year":
				if float64(whole) == n {
					return t.AddDate(whole, 0, 0), nil
				}
			case "month":
				if float64(whole) == n {
					return t.AddDate(0, whole, 0), nil
				}
			case "day":
				return t.Add(time.Duration(n * float64(24*time.Hour))), nil
			case "hour":
				return t.Add(time.Duration(n * float64(time.Hour))), nil
			case "minute":
				return t.Add(time.Duration(n * float64(time.Minute))), nil
			case "second":
				return t.Add(time.Duration(n * float64(time.Second))), nil
			}
		}
	}
	return t, fmt.Errorf("unsupported date modifier %q", mod)
}

// applyStrftime renders t using SQLite-style strftime format specifiers.
func applyStrftime(format string, t time.Time) string {
	var b strings.Builder
	for i := 0; i < len(format); i++ {
		if format[i] != '%' || i+1 >= len(format) {
			b.WriteByte(format[i])
			continue
		}
		i++
		switch format[i] {
		case 'Y':
			fmt.Fprintf(&b, "%04d", t.Year())
		case 'm':
			fmt.Fprintf(&b, "%02d", int(t.Month()))
		case 'd':
			fmt.Fprintf(&b, "%02d", t.Day())
		case 'H':
			fmt.Fprintf(&b, "%02d", t.Hour())
		case 'M':
			fmt.Fprintf(&b, "%02d", t.Minute())
		case 'S':
			fmt.Fprintf(&b, "%02d", t.Second())
		case 'j':
			fmt.Fprintf(&b, "%03d", t.YearDay())
		case 'w':
			fmt.Fprintf(&b, "%d", int(t.Weekday()))
		case 'W':
			_, wk := t.ISOWeek()
			fmt.Fprintf(&b, "%02d", wk)
		case 's':
			fmt.Fprintf(&b, "%d", t.Unix())
		case '%':
			b.WriteByte('%')
		default:
			b.WriteByte('%')
			b.WriteByte(format[i])
		}
	}
	return b.String()
}

// EvalContext bundles common parameters for expression evaluation
// This reduces parameter count and makes the API cleaner
type EvalContext struct {
	Catalog   *Catalog
	Row       []interface{}
	Columns   []ColumnDef
	Args      []interface{}
	Table     *TableDef
	TableName string
	// windowValues supplies precomputed per-row results for window functions
	// nested inside a projected expression (e.g. SUM(x) OVER () + 1).
	windowValues map[*query.WindowExpr]interface{}
	// routineDepth counts the stored function calls this evaluation is
	// nested in (callStoredFunction).
	routineDepth int
	// routineStack names the stored functions this evaluation runs in:
	// MySQL refuses a recursive call (1424).
	routineStack []string
}

func scalarMinMax(args []interface{}, max bool) interface{} {
	if len(args) == 0 {
		return nil
	}
	best := args[0]
	for _, arg := range args[1:] {
		if arg == nil {
			continue
		}
		if best == nil {
			best = arg
			continue
		}
		cmp := compareValues(arg, best)
		if (!max && cmp < 0) || (max && cmp > 0) {
			best = arg
		}
	}
	return best
}

// NewEvalContext creates a new evaluation context
func NewEvalContext(c *Catalog, row []interface{}, columns []ColumnDef, args []interface{}) *EvalContext {
	return &EvalContext{
		Catalog: c,
		Row:     row,
		Columns: columns,
		Args:    args,
	}
}

// WithTable sets the table context
func (ctx *EvalContext) WithTable(table *TableDef, name string) *EvalContext {
	ctx.Table = table
	ctx.TableName = name
	return ctx
}

// evaluateExpression evaluates an expression with the given context
func evaluateExpression(c *Catalog, row []interface{}, columns []ColumnDef, expr query.Expression, args []interface{}) (interface{}, error) {
	ctx := NewEvalContext(c, row, columns, args)
	return ctx.evaluate(expr)
}

// evaluate evaluates an expression using the context.
// Implements the query.Evaluator interface by dispatching to ctx.EvalXxx methods.
func (ctx *EvalContext) evaluate(expr query.Expression) (interface{}, error) {
	if expr == nil {
		return nil, nil
	}
	return expr.Evaluate(ctx)
}

// doubleRangeError is MySQL's 1690 for a function whose DOUBLE result
// overflows (EXP(710), POW(10, 309)); it returned NULL.
func doubleRangeError(fn string, args ...float64) error {
	parts := make([]string, len(args))
	for i, a := range args {
		parts[i] = mysqlNegatedText(query.MySQLDoubleText(a))
	}
	return fmt.Errorf("DOUBLE value is out of range in '%s(%s)'", fn, strings.Join(parts, ","))
}

// --- Evaluator interface implementation ---

func (ctx *EvalContext) EvalBinaryExpr(left, right interface{}, op query.TokenType) (interface{}, error) {
	v, err := applyBinaryOp(left, right, op)
	if f, ok := v.(float64); ok && err == nil && (math.IsInf(f, 0) || math.IsNaN(f)) {
		switch op {
		case query.TokenPlus, query.TokenMinus, query.TokenStar, query.TokenSlash:
			// MySQL error 1690 rather than an infinity no column can store.
			return nil, doubleArithmeticRangeError(left, right, op)
		}
	}
	return v, err
}

func (ctx *EvalContext) EvalUnaryExpr(val interface{}, op query.TokenType) (interface{}, error) {
	switch op {
	case query.TokenMinus:
		// Negate integers directly to preserve int64 precision; routing through
		// float64 would corrupt values above 2^53.
		if val == nil {
			return nil, nil // -NULL is NULL
		}
		if x, ok := val.(int64); ok && x == math.MinInt64 {
			// MySQL's 1690: -(-2^63) is no BIGINT (it became a double).
			return nil, fmt.Errorf("BIGINT value is out of range in '-(%d)'", x)
		}
		if n, ok := negateNumber(val); ok {
			return n, nil
		}
		// A string negates as its leading number, as in arithmetic:
		// -'3abc' is -3, -'x' is -0 (MySQL; it was an error). The result
		// is a DOUBLE, as MySQL reads a string in a number context, so
		// -'x' is the negative zero MySQL prints as -0.
		operand := arithmeticOperand(val)
		if isStringValue(val) {
			if f, ok := toFloat64(operand); ok {
				return -f, nil
			}
		}
		if n, ok := negateNumber(operand); ok {
			return n, nil
		}
		return nil, fmt.Errorf("cannot negate non-numeric value")
	case query.TokenNot:
		if val == nil {
			return nil, nil
		}
		return !toBool(val), nil
	case query.TokenBitNot:
		if val == nil {
			return nil, nil
		}
		u, ok := bitOperand(val)
		if !ok {
			return nil, fmt.Errorf("bitwise NOT requires integer operand")
		}
		return bitResult(^u), nil // unsigned, as in MySQL: ~0 is 18446744073709551615
	}
	return val, nil
}

func (ctx *EvalContext) EvalIdentifier(name string) (interface{}, error) {
	// System (@@name) and user (@name) variables resolve outside the row.
	if strings.HasPrefix(name, "@") {
		if strings.HasPrefix(name, "@@") && !IsSystemVariable(name) {
			return nil, UnknownSystemVariableError(name)
		}
		if err := VariableReadScopeError(name); err != nil {
			return nil, err
		}
		return ctx.Catalog.systemVariable(name), nil
	}
	for i, col := range ctx.Columns {
		if strings.EqualFold(col.Name, name) && i < len(ctx.Row) {
			if col.roundScale > 0 {
				return derivedRoundValue(ctx.Row[i], col.roundScale-1), nil
			}
			return ctx.Row[i], nil
		}
	}
	return nil, fmt.Errorf("column not found: %s", name)
}

// derivedRoundValue is a derived DECIMAL column's value at its scale: a
// float64 with more digits (AVG's 1.3333333333333333) is rounded half away
// from zero on its shortest decimal text, as MySQL stores it (1.3333).
func derivedRoundValue(v interface{}, scale int) interface{} {
	f, ok := v.(float64)
	if !ok || math.IsNaN(f) || math.IsInf(f, 0) || math.Abs(f) >= 1e15 {
		return v
	}
	text := strconv.FormatFloat(f, 'f', -1, 64)
	dot := strings.IndexByte(text, '.')
	if dot < 0 || len(text)-dot-1 <= scale {
		return v
	}
	r, ok := new(big.Rat).SetString(text)
	if !ok {
		return v
	}
	rounded, err := strconv.ParseFloat(query.RoundRat(r, scale).FloatString(scale), 64)
	if err != nil {
		return v
	}
	return rounded
}

// DefaultSchemaName is the name DATABASE(), SHOW DATABASES and
// information_schema use for the engine's single database when the session
// did not choose one.
const DefaultSchemaName = "cobaltdb"

// systemVariableValue returns a value for a MySQL @@/@ variable reference.
// DefaultSQLMode is MySQL 8.4's default sql_mode, the server's unless it
// sets another (ServerSQLMode). ONLY_FULL_GROUP_BY is enforced for
// sessions whose sql_mode has it (catalog_group_check.go: 1055/1140).
const DefaultSQLMode = "ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION"

// Known server variables get sensible defaults; unknown ones return NULL.
func systemVariableValue(name string) interface{} {
	n := strings.ToLower(strings.TrimLeft(name, "@"))
	for _, scope := range []string{"session.", "global.", "local."} {
		n = strings.TrimPrefix(n, scope)
	}
	switch n {
	case "version":
		return MySQLServerVersion
	case "version_comment":
		return "CobaltDB"
	case "autocommit":
		return int64(1)
	case "timestamp":
		// The statement's time as Unix seconds with microseconds (SET
		// timestamp fixes it for a session).
		t := clockNow()
		return float64(t.UnixMicro()) / 1e6
	case "warning_count", "error_count":
		// Diagnostics are not kept; a statement that got here succeeded.
		return int64(0)
	case "sql_mode":
		// The server's sql_mode (MySQL 8.4's default unless the server
		// sets another, ServerSQLMode). Tools test for
		// STRICT_TRANS_TABLES (Django warns without it); it was "".
		return ServerSQLMode()
	case "max_allowed_packet":
		return int64(67108864)
	case "character_set_client", "character_set_connection", "character_set_results", "character_set_server", "character_set_database":
		return "utf8mb4"
	case "collation_connection", "collation_server", "collation_database":
		return DefaultCollation
	case "time_zone":
		return "SYSTEM"
	case "tx_isolation", "transaction_isolation":
		return ServerTransactionIsolation()
	case "lower_case_table_names":
		return int64(0)
	case "wait_timeout":
		return int64(28800)
	case "interactive_timeout":
		return int64(28800)
	case "auto_increment_increment", "auto_increment_offset":
		return int64(1)
	case "foreign_key_checks", "unique_checks":
		return int64(1)
	case "system_time_zone":
		return "UTC"
	case "net_write_timeout":
		return int64(60)
	case "net_read_timeout":
		return int64(30)
	case "net_buffer_length":
		return int64(16384)
	case "query_cache_size", "performance_schema":
		return int64(0)
	case "query_cache_type":
		return "OFF"
	case "have_query_cache":
		return "NO"
	case "init_connect":
		return ""
	case "license":
		return "MIT"
	case "transaction_read_only", "tx_read_only":
		if ServerTransactionReadOnly() {
			return int64(1)
		}
		return int64(0)
	case "read_only", "super_read_only":
		return int64(0)
	case "character_set_system":
		return "utf8mb3" // MySQL 8.4 names it so
	case "character_set_filesystem":
		return "binary"
	case "max_connections":
		return int64(151)
	case "sql_select_limit":
		return int64(math.MaxInt64)
	}
	if v, ok := serverInfoVariable(n); ok {
		return v
	}
	if v, ok := mysqlVariableDefaults[n]; ok {
		return v
	}
	return nil
}

func (ctx *EvalContext) EvalQualifiedIdentifier(table, column string) (interface{}, error) {
	for i, col := range ctx.Columns {
		if strings.EqualFold(col.Name, column) && strings.EqualFold(col.sourceTbl, table) && i < len(ctx.Row) {
			if col.roundScale > 0 {
				return derivedRoundValue(ctx.Row[i], col.roundScale-1), nil
			}
			return ctx.Row[i], nil
		}
	}
	for i, col := range ctx.Columns {
		if strings.EqualFold(col.Name, column) && i < len(ctx.Row) {
			if col.roundScale > 0 {
				return derivedRoundValue(ctx.Row[i], col.roundScale-1), nil
			}
			return ctx.Row[i], nil
		}
	}
	return nil, fmt.Errorf("column not found: %s.%s", table, column)
}

// IsJSONColumn reports whether the column reference names a JSON column
// (query.JSONColumnEvaluator).
// JSONColumnsInUse implements query.JSONColumnsInUseEvaluator.
func (ctx *EvalContext) JSONColumnsInUse() bool {
	return ctx.Catalog == nil || ctx.Catalog.jsonColumns.Load()
}

// JSONColumnKind implements query.JSONColumnKindEvaluator: 1 for a JSON
// column, 2 for a derived column of JSON extractions, else 0.
func (ctx *EvalContext) JSONColumnKind(table, column string) int {
	for _, col := range ctx.Columns {
		if strings.EqualFold(col.Name, column) && (table == "" || col.sourceTbl == "" || strings.EqualFold(col.sourceTbl, table)) {
			switch {
			case !strings.EqualFold(col.Type, "JSON"):
				return 0
			case col.jsonExtracted:
				return 2
			}
			return 1
		}
	}
	return 0
}

func (ctx *EvalContext) IsJSONColumn(table, column string) bool {
	for _, col := range ctx.Columns {
		if strings.EqualFold(col.Name, column) && (table == "" || col.sourceTbl == "" || strings.EqualFold(col.sourceTbl, table)) {
			return strings.EqualFold(col.Type, "JSON")
		}
	}
	return false
}

// ColumnDecimalScale returns the scale of a DECIMAL column reference
// (query.DecimalColumnEvaluator).
func (ctx *EvalContext) ColumnDecimalScale(table, column string) (int, bool) {
	for _, col := range ctx.Columns {
		if strings.EqualFold(col.Name, column) && (table == "" || col.sourceTbl == "" || strings.EqualFold(col.sourceTbl, table)) {
			if col.SQLType == "" {
				return 0, false
			}
			l := declaredLimitsFor(col.SQLType)
			return l.scale, l.isDecimal
		}
	}
	return 0, false
}

// ColumnFloatText describes a FLOAT/DOUBLE column's text form
// (query.FloatColumnEvaluator).
func (ctx *EvalContext) ColumnFloatText(table, column string) (bool, int) {
	for _, col := range ctx.Columns {
		if strings.EqualFold(col.Name, column) && (table == "" || col.sourceTbl == "" || strings.EqualFold(col.sourceTbl, table)) {
			if col.SQLType == "" || col.Type != "REAL" {
				return false, -1
			}
			l := declaredLimitsFor(col.SQLType)
			if l.floatFixed {
				return false, l.floatScale
			}
			return l.floatSingle, -1
		}
	}
	return false, -1
}

// ColumnIsYear reports a YEAR column (query.YearColumnEvaluator).
func (ctx *EvalContext) ColumnIsYear(table, column string) bool {
	for _, col := range ctx.Columns {
		if strings.EqualFold(col.Name, column) && (table == "" || col.sourceTbl == "" || strings.EqualFold(col.sourceTbl, table)) {
			return col.SQLType != "" && declaredLimitsFor(col.SQLType).isYear
		}
	}
	return false
}

// ColumnTemporalType is a DATE, DATETIME, TIMESTAMP or TIME column's
// declared type (query.TemporalColumnEvaluator), "" for other columns.
func (ctx *EvalContext) ColumnTemporalType(table, column string) string {
	for _, col := range ctx.Columns {
		if strings.EqualFold(col.Name, column) && (table == "" || col.sourceTbl == "" || strings.EqualFold(col.sourceTbl, table)) {
			if col.SQLType == "" {
				return ""
			}
			if l := declaredLimitsFor(col.SQLType); l.temporal != temporalNone || l.isTime {
				return col.SQLType
			}
			return ""
		}
	}
	return ""
}

// ColumnBitWidth reports a BIT(n) column's n (query.BitColumnEvaluator).
func (ctx *EvalContext) ColumnBitWidth(table, column string) (int, bool) {
	for _, col := range ctx.Columns {
		if strings.EqualFold(col.Name, column) && (table == "" || col.sourceTbl == "" || strings.EqualFold(col.sourceTbl, table)) {
			if !strings.HasPrefix(strings.ToUpper(col.SQLType), "BIT") {
				return 0, false
			}
			l := declaredLimitsFor(col.SQLType)
			if !l.isBit {
				return 0, false
			}
			return l.bitWidth, true
		}
	}
	return 0, false
}

// ColumnIsUnsigned reports an UNSIGNED integer column
// (query.UnsignedColumnEvaluator).
// NoUnsignedSubtraction reports sql_mode NO_UNSIGNED_SUBTRACTION
// (query.UnsignedSubtractionEvaluator).
func (ctx *EvalContext) NoUnsignedSubtraction() bool {
	return boundSQLModeFlags().NoUnsignedSubtraction
}

func (ctx *EvalContext) ColumnIsUnsigned(table, column string) bool {
	for _, col := range ctx.Columns {
		if strings.EqualFold(col.Name, column) && (table == "" || col.sourceTbl == "" || strings.EqualFold(col.sourceTbl, table)) {
			t := strings.ToUpper(strings.TrimSpace(col.SQLType))
			// YEAR and BIT are unsigned too: y - 3000 is 1690, as in MySQL.
			return (strings.Contains(t, "UNSIGNED") && strings.Contains(t, "INT")) ||
				t == "YEAR" || strings.HasPrefix(t, "YEAR(") || t == "BIT" || strings.HasPrefix(t, "BIT(")
		}
	}
	return false
}

// ColumnIsInteger reports an integer column (query.IntegerColumnEvaluator).
func (ctx *EvalContext) ColumnIsInteger(table, column string) bool {
	for _, col := range ctx.Columns {
		if strings.EqualFold(col.Name, column) && (table == "" || col.sourceTbl == "" || strings.EqualFold(col.sourceTbl, table)) {
			if col.SQLType == "" {
				return strings.EqualFold(col.Type, "INTEGER")
			}
			t := strings.ToUpper(strings.TrimSpace(col.SQLType))
			if i := strings.IndexAny(t, "( "); i >= 0 {
				t = t[:i]
			}
			switch t {
			case "TINYINT", "SMALLINT", "MEDIUMINT", "INT", "INTEGER", "BIGINT", "BOOL", "BOOLEAN":
				return true
			}
			return false
		}
	}
	return false
}

// ColumnIsApproximate reports a column declared FLOAT, DOUBLE or REAL
// (query.ApproximateColumnEvaluator), whose ROUND rounds half to even.
func (ctx *EvalContext) ColumnIsApproximate(table, column string) bool {
	for _, col := range ctx.Columns {
		if strings.EqualFold(col.Name, column) && (table == "" || col.sourceTbl == "" || strings.EqualFold(col.sourceTbl, table)) {
			t := strings.ToUpper(strings.TrimSpace(col.SQLType))
			if i := strings.IndexAny(t, "( "); i >= 0 {
				t = t[:i]
			}
			return t == "FLOAT" || t == "DOUBLE" || t == "REAL"
		}
	}
	return false
}

func (ctx *EvalContext) EvalPlaceholder(index int) (interface{}, error) {
	if index < len(ctx.Args) {
		return ctx.Args[index], nil
	}
	return nil, fmt.Errorf("placeholder index out of range")
}

// errLikeEscape is MySQL's 1210 for an ESCAPE of more than one character.
var errLikeEscape = errors.New("Incorrect arguments to ESCAPE") //nolint:staticcheck // MySQL's message (1210)

func (ctx *EvalContext) EvalLike(val, pattern, escape interface{}, not bool) (interface{}, error) {
	if val == nil || pattern == nil {
		return nil, nil
	}
	leftStr := ValueToStringKey(val)
	patternStr := ValueToStringKey(pattern)
	// MySQL's default escape character is the backslash (LIKE 'a\_b',
	// and the \% that ORMs write to match a literal %); ESCAPE '' turns
	// escaping off.
	esc := '\\'
	if escape != nil {
		esc = 0
		r := []rune(ValueToStringKey(escape))
		if len(r) > 1 {
			return nil, errLikeEscape
		}
		if len(r) == 1 {
			esc = r[0] // a multi-byte character too (ESCAPE 'й')
		}
	}
	matched := matchLikeRunes(leftStr, patternStr, esc)
	if not {
		return !matched, nil
	}
	return matched, nil
}

func evalRegexpLikeValue(args []interface{}) (interface{}, error) {
	if len(args) < 2 {
		return nil, fmt.Errorf("REGEXP_LIKE requires 2 arguments")
	}
	for _, a := range args {
		if a == nil {
			return nil, nil
		}
	}
	if len(args) > 2 {
		// REGEXP_LIKE(expr, pat, match_type): c, i, m, n as in
		// REGEXP_SUBSTR (the third argument was ignored).
		_, _, ok, err := regexpMatchAt("REGEXP_LIKE", ValueToStringKey(args[0]), ValueToStringKey(args[1]), 1, 1, ValueToStringKey(args[2]))
		if err != nil {
			return nil, err
		}
		return ok, nil
	}
	return RegexMatch(ValueToStringKey(args[0]), ValueToStringKey(args[1]))
}

func evalBooleanTestFunction(funcName string, args []interface{}) (interface{}, bool) {
	switch funcName {
	case "IS_TRUE", "IS_FALSE", "IS_UNKNOWN":
	default:
		return nil, false
	}

	var val interface{}
	if len(args) > 0 {
		val = args[0]
	}

	switch funcName {
	case "IS_TRUE":
		return val != nil && toBool(val), true
	case "IS_FALSE":
		return val != nil && !toBool(val), true
	case "IS_UNKNOWN":
		return val == nil, true
	default:
		return nil, false
	}
}

func (ctx *EvalContext) EvalIn(val interface{}, list []interface{}, not bool) (interface{}, error) {
	// x IN () is FALSE (NOT IN () is TRUE) for every x, NULL included.
	if len(list) == 0 {
		return not, nil
	}
	if val == nil {
		return nil, nil
	}
	hasNull := false
	for _, item := range list {
		if item == nil {
			hasNull = true
			continue
		}
		if predicateCompare(val, item) == 0 {
			return !not, nil
		}
	}
	if hasNull {
		return nil, nil
	}
	return not, nil
}

func (ctx *EvalContext) EvalInSubquery(val interface{}, q *query.SelectStmt, not bool) (interface{}, error) {
	return ctx.evalInSubquery(val, q, not, foldNone)
}

// InSubqueryFold implements query.FoldingInSubqueryEvaluator: `x IN
// (SELECT y ...)` compares folded when x states a case-insensitive
// collation; otherwise y's collation decides when it has one, and x's
// when not. It used to compare byte-wise.
func (ctx *EvalContext) InSubqueryFold(left query.Expression, q *query.SelectStmt) query.Folder {
	if k := ctx.inSubqueryFoldKind(left, q); k.on() {
		return k
	}
	return nil
}

func (ctx *EvalContext) inSubqueryFoldKind(left query.Expression, q *query.SelectStmt) foldKind {
	if ctx.Catalog == nil || !ctx.Catalog.foldingCollations.Load() {
		return foldNone
	}
	explicit, folds := ctx.operandCollation(left)
	if explicit {
		return folds
	}
	colls := ctx.Catalog.resultCollations(q)
	if len(colls) == 0 || colls[0] == "" {
		return folds
	}
	// Two implicit collations: a declared binary one wins, as in MySQL
	// (a _ci column IN (SELECT a utf8mb4_bin column) compares byte-wise).
	return collationFoldKind(colls[0])
}

// EvalInSubqueryFolded implements query.FoldingInSubqueryEvaluator.
func (ctx *EvalContext) EvalInSubqueryFolded(val interface{}, q *query.SelectStmt, not bool, f query.Folder) (interface{}, error) {
	k, _ := f.(foldKind)
	return ctx.evalInSubquery(val, q, not, k)
}

func (ctx *EvalContext) evalInSubquery(val interface{}, q *query.SelectStmt, not bool, fold foldKind) (interface{}, error) {
	subq := ctx.Catalog.resolveOuterRefsForSubquery(q, ctx.Row, ctx.Columns)
	res, cached, err := ctx.Catalog.runInSubquery(q, subq, ctx.Args)
	if err != nil {
		return false, err
	}
	// Only the first column would be compared; silently ignoring the rest
	// returns rows the query does not ask for.
	if res.cols > 1 {
		return false, fmt.Errorf("Operand should contain 1 column(s)") //nolint:staticcheck // MySQL's message (1241)
	}
	// The subquery runs before the NULL check: x IN (empty set) is FALSE and
	// x NOT IN (empty set) is TRUE even when x is NULL.
	if res.vals.n == 0 {
		return not, nil
	}
	if val == nil {
		return nil, nil
	}
	if fold.on() && (query.NumberCompared(val) || res.vals.intsOnly) {
		fold = foldNone // numbers compare unfolded, as numbers
	}
	if fold.on() && res.vals.numbers {
		// A text compared with each number reads as a number, with each
		// text folded ('-2' folds its '-').
		folded, found := fold.fold(val), false
		res.vals.each(func(item interface{}) bool {
			if query.NumberCompared(item) {
				found = predicateCompare(val, item) == 0
			} else {
				found = predicateCompare(folded, fold.fold(item)) == 0
			}
			return !found
		})
		switch {
		case found:
			return !not, nil
		case res.vals.hasNull:
			return nil, nil
		}
		return not, nil
	}
	val = fold.fold(val)
	if cached && res.vals.n >= minInValueSetRows {
		set := res.valueSet(fold)
		switch {
		case set.contains(val):
			return !not, nil
		case set.hasNull:
			return nil, nil
		}
		return not, nil
	}
	found := false
	res.vals.each(func(item interface{}) bool {
		found = predicateCompare(val, fold.fold(item)) == 0
		return !found
	})
	switch {
	case found:
		return !not, nil
	case res.vals.hasNull:
		return nil, nil
	}
	return not, nil
}

// EvalRowInSubquery evaluates (a, b) [NOT] IN (SELECT x, y ...)
// (query.RowInSubqueryEvaluator) under three-valued logic: TRUE when a
// subquery row equals the row, otherwise NULL when a row could equal it
// but for NULLs, otherwise FALSE (over an empty result: FALSE).
// EvalRowSubqueryComparison evaluates (a, b) op (SELECT x, y) as MySQL
// does: the subquery's single row is compared like a row constructor
// (query.RowComparison over the values), NULL without a row, 1242 with
// more than one.
func (ctx *EvalContext) EvalRowSubqueryComparison(row []interface{}, q *query.SelectStmt, op query.TokenType) (interface{}, error) {
	subq := ctx.Catalog.resolveOuterRefsForSubquery(q, ctx.Row, ctx.Columns)
	res, _, err := ctx.Catalog.runSubqueryResult(q, subq, ctx.Args)
	if err != nil {
		return nil, err
	}
	if len(res.cols) != len(row) {
		return nil, fmt.Errorf("Operand should contain %d column(s)", len(row)) //nolint:staticcheck // MySQL's message (1241)
	}
	switch len(res.rows) {
	case 0:
		return nil, nil
	case 1:
	default:
		return nil, fmt.Errorf("scalar subquery returned %d rows instead of 1", len(res.rows))
	}
	l := make([]query.Expression, len(row))
	r := make([]query.Expression, len(row))
	for i, v := range row {
		l[i] = valueToExpr(v)
		var w interface{}
		if i < len(res.rows[0]) {
			w = res.rows[0][i]
		}
		r[i] = valueToExpr(w)
	}
	cmp, err := query.RowComparison(l, op, r)
	if err != nil {
		return nil, err
	}
	return cmp.Evaluate(ctx)
}

func (ctx *EvalContext) EvalRowInSubquery(row []interface{}, q *query.SelectStmt, not bool) (interface{}, error) {
	subq := ctx.Catalog.resolveOuterRefsForSubquery(q, ctx.Row, ctx.Columns)
	res, cached, err := ctx.Catalog.runSubqueryResult(q, subq, ctx.Args)
	if err != nil {
		return nil, err
	}
	if len(res.cols) != len(row) {
		return nil, fmt.Errorf("Operand should contain %d column(s)", len(row)) //nolint:staticcheck // MySQL's message (1241)
	}
	if len(res.rows) == 0 {
		return not, nil
	}
	rows := res.rows
	if cached && len(rows) >= minInValueSetRows && len(row) > 0 {
		if idx := res.rowIndex(); idx.col < len(row) && row[idx.col] != nil {
			rows = idx.candidates(row[idx.col])
		}
	}
	unknown := false
	for _, r := range rows {
		match, null := true, false
		for i, v := range row {
			if i >= len(r) || v == nil || r[i] == nil {
				null = true
				continue
			}
			if compareValues(v, r[i]) != 0 {
				match = false
				break
			}
		}
		switch {
		case !match:
		case null:
			unknown = true
		default:
			return !not, nil
		}
	}
	if unknown {
		return nil, nil
	}
	return not, nil
}

// EvalQuantifiedSubquery evaluates val op ANY (q) and val op ALL (q) under
// three-valued logic: ANY is TRUE when some comparison is TRUE, ALL is
// FALSE when some comparison is FALSE; otherwise a NULL comparison makes
// the result NULL. Over an empty set ANY is FALSE and ALL is TRUE.
func (ctx *EvalContext) EvalQuantifiedSubquery(val interface{}, q *query.SelectStmt, op query.TokenType, all bool) (interface{}, error) {
	subq := ctx.Catalog.resolveOuterRefsForSubquery(q, ctx.Row, ctx.Columns)
	cols, rows, err := ctx.Catalog.runSubquery(q, subq, ctx.Args)
	if err != nil {
		return nil, err
	}
	if len(cols) > 1 {
		return nil, fmt.Errorf("Operand should contain 1 column(s)") //nolint:staticcheck // MySQL's message (1241)
	}
	sawNull := false
	for _, row := range rows {
		if len(row) == 0 {
			continue
		}
		if val == nil || row[0] == nil {
			sawNull = true
			continue
		}
		res, err := applyBinaryOp(val, row[0], op)
		if err != nil {
			return nil, err
		}
		if res == nil {
			sawNull = true
			continue
		}
		if toBool(res) != all {
			return !all, nil
		}
	}
	if sawNull {
		return nil, nil
	}
	return all, nil
}

// EvalBetween evaluates val BETWEEN lower AND upper as
// (val >= lower AND val <= upper) under three-valued logic, so a NULL bound
// does not make the whole predicate NULL when the other side already decides
// it: 5 BETWEEN NULL AND 3 is FALSE, and NOT of it is TRUE.
func (ctx *EvalContext) EvalBetween(val, lower, upper interface{}, not bool) (interface{}, error) {
	val, lower, upper = numericBetweenOperands(val, lower, upper)
	geLower := betweenSide(val, lower, func(c int) bool { return c >= 0 })
	leUpper := betweenSide(val, upper, func(c int) bool { return c <= 0 })

	var inRange interface{}
	switch {
	case geLower == false || leUpper == false:
		inRange = false
	case geLower == nil || leUpper == nil:
		return nil, nil
	default:
		inRange = true
	}
	if not {
		return !inRange.(bool), nil
	}
	return inRange, nil
}

// numericBetweenOperands converts the string operands of a BETWEEN to
// their leading numbers when another operand is a number: MySQL compares
// the three under one type, so the empty string BETWEEN 'abc' AND 1e3 is true (0
// between 0 and 1000) where comparing each pair alone made it false.
// Date and time shaped strings are left as they are (arithmeticOperand).
func numericBetweenOperands(val, lower, upper interface{}) (interface{}, interface{}, interface{}) {
	if !isNumberValue(val) && !isNumberValue(lower) && !isNumberValue(upper) {
		return val, lower, upper
	}
	return betweenNumber(val), betweenNumber(lower), betweenNumber(upper)
}

// NumericOperand implements query.NumericOperandEvaluator.
func (ctx *EvalContext) NumericOperand(v interface{}) interface{} {
	if v == nil {
		return nil
	}
	return betweenNumber(v)
}

// betweenNumber is a BETWEEN operand compared as a number: a numeric
// string is its number too ('5' BETWEEN 1 AND '10' compared '5' with '10'
// as text and was false).
func betweenNumber(v interface{}) interface{} {
	v = arithmeticOperand(v)
	var s string
	switch x := v.(type) {
	case string:
		s = x
	case StringBox:
		s = x.String()
	case []byte:
		s = string(x)
	default:
		return v
	}
	s = strings.TrimSpace(s)
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		return n
	}
	if f, ok := toFloat64(s); ok {
		return f
	}
	return v
}

// betweenSide compares one bound of a BETWEEN, returning nil (unknown) when
// either operand is NULL.
func betweenSide(val, bound interface{}, ok func(int) bool) interface{} {
	if val == nil || bound == nil {
		return nil
	}
	return ok(predicateCompare(val, bound))
}

func (ctx *EvalContext) EvalIsNull(val interface{}, not bool) (bool, error) {
	isNull := val == nil
	if not {
		return !isNull, nil
	}
	return isNull, nil
}

func (ctx *EvalContext) EvalFunctionCall(name string, args []interface{}, distinct bool) (interface{}, error) {
	v, err := ctx.evalFunctionCall(name, args, distinct)
	if err == nil && v != nil {
		v = packetCappedResult(name, args, v)
	}
	return v, err
}

func (ctx *EvalContext) evalFunctionCall(name string, args []interface{}, distinct bool) (interface{}, error) {
	funcName := name

	if val, handled := evalBooleanTestFunction(funcName, args); handled {
		return val, nil
	}

	if funcName == "REGEXP_LIKE" {
		return evalRegexpLikeValue(args)
	}

	// Short-circuit evaluation for COALESCE/IFNULL
	if funcName == "COALESCE" || funcName == "IFNULL" {
		for _, val := range args {
			if val != nil {
				return val, nil
			}
		}
		return nil, nil
	}

	// Try string functions
	if result, handled := evaluateStringFunction(funcName, args); handled {
		return result.val, result.err
	}

	// Try math functions
	if val, handled, err := evaluateMathFunction(funcName, args); handled {
		return val, err
	}

	// Try vector functions
	if val, handled, err := evaluateVectorFunction(funcName, args); handled {
		return val, err
	}

	// Try CAST
	if val, handled, err := evaluateCastFunction(funcName, args); handled {
		return val, err
	}

	// GROUP_CONCAT is an aggregate that needs distinct handling — keep inline
	if funcName == "GROUP_CONCAT" {
		if len(args) >= 1 && args[0] != nil {
			return ValueToStringKey(args[0]), nil
		}
		return nil, nil
	}

	// Dispatch from the scalar function table (covers NULLIF, TYPEOF, DATE/TIME, etc.)
	if handler, ok := scalarFunctionHandlers[funcName]; ok {
		if err := jsonDepthArgumentError(funcName, args); err != nil {
			return nil, err
		}
		v, err := handler(args)
		if err != nil {
			err = jsonDocumentArgumentError(funcName, args, err)
		} else {
			noteTemporalArgument(funcName, args, v) // YEAR('x'): 1292
		}
		return v, err
	}

	// A stored function (CREATE FUNCTION) of the catalog.
	if ctx.Catalog != nil {
		if fn := ctx.Catalog.storedFunction(funcName); fn != nil {
			return ctx.callStoredFunction(fn, args)
		}
	}

	// Check for JSON functions
	if err := jsonDepthArgumentError(funcName, args); err != nil {
		return nil, err
	}
	v, err := evaluateJSONFunction(funcName, args)
	if err != nil {
		err = jsonDocumentArgumentError(funcName, args, err)
	}
	return v, err
}

// storageClassOf is the storage class of a declared type's text (INT ->
// INTEGER, DECIMAL(10,2) -> REAL, VARCHAR(20) -> TEXT, ...).
func storageClassOf(sqlType string) string {
	base := strings.ToUpper(strings.TrimSpace(sqlType))
	if i := strings.IndexAny(base, "( "); i >= 0 {
		base = base[:i]
	}
	switch base {
	case "INT", "INTEGER", "TINYINT", "SMALLINT", "MEDIUMINT", "BIGINT", "SERIAL":
		return "INTEGER"
	case "BOOL", "BOOLEAN":
		return "BOOLEAN"
	case "DECIMAL", "NUMERIC", "DEC", "FIXED", "FLOAT", "DOUBLE", "REAL":
		return "REAL"
	case "JSON":
		return "JSON"
	}
	return "TEXT"
}

// errRecursiveRoutine is MySQL's 1424: a stored function may not call
// itself, directly or through others.
var errRecursiveRoutine = errors.New("Recursive stored functions and triggers are not allowed.") //nolint:staticcheck // MySQL's message

// maxRoutineDepth bounds stored function calls nested in each other (a
// function calling itself).
const maxRoutineDepth = 64

// callStoredFunction evaluates a stored function's RETURN expression with
// its parameters bound as columns, and fits the result to the declared
// return type, as an INSERT into such a column would.
func (ctx *EvalContext) callStoredFunction(fn *query.CreateProcedureStmt, args []interface{}) (interface{}, error) {
	if len(args) != len(fn.Params) {
		return nil, fmt.Errorf("Incorrect number of arguments for FUNCTION %s; expected %d, got %d", fn.Name, len(fn.Params), len(args)) //nolint:staticcheck // MySQL's message (1318)
	}
	if ctx.routineDepth >= maxRoutineDepth {
		return nil, fmt.Errorf("recursive stored function call too deep: %s", fn.Name)
	}
	for _, name := range ctx.routineStack {
		if strings.EqualFold(name, fn.Name) {
			return nil, errRecursiveRoutine
		}
	}
	cols := make([]ColumnDef, len(fn.Params))
	row := append([]interface{}(nil), args...)
	for i, p := range fn.Params {
		cols[i] = ColumnDef{Name: p.Name}
		if p.TypeText != "" {
			// CONCAT(p) of a DECIMAL(5,2) parameter reads 3.00.
			cols[i].SQLType, cols[i].Type = p.TypeText, storageClassOf(p.TypeText)
		}
		// An argument takes its parameter's declared type, as MySQL
		// assigns it: g(2.6) of an INT parameter reads 3, a DATE one drops
		// the time, a VARCHAR(2) one refuses 'abc' (1406).
		if p.TypeText != "" && row[i] != nil {
			fitted, err := FitToDeclaredType(row[i], p.TypeText, p.Name)
			if err != nil {
				return nil, err
			}
			row[i] = fitted
		}
	}
	sub := &EvalContext{Catalog: ctx.Catalog, Row: row, Columns: cols, routineDepth: ctx.routineDepth + 1, Args: ctx.Args,
		routineStack: append(ctx.routineStack[:len(ctx.routineStack):len(ctx.routineStack)], fn.Name)}
	// The body groups under the function's creation sql_mode; its
	// arguments were evaluated under the caller's.
	defer bindRoutineGroupMode(fn.SQLMode)()
	var v interface{}
	var err error
	if fn.Return == nil && len(fn.Body) > 0 {
		v, err = sub.runFunctionBody(fn) // catalog_routine_function.go
	} else {
		v, err = sub.evaluate(fn.Return)
	}
	if err != nil || v == nil || fn.ReturnType == "" {
		return v, err
	}
	return FitToDeclaredType(v, fn.ReturnType, "return")
}

func (ctx *EvalContext) EvalAlias(inner interface{}) (interface{}, error) {
	return inner, nil
}

// EvalBool implements query.BoolEvaluator: SQL truthiness for lazily
// evaluated CASE/IIF conditions. Numbers (and numeric strings) are true when
// non-zero; other non-NULL, non-empty values are true.
func (ctx *EvalContext) EvalBool(val interface{}) bool {
	if val == nil {
		return false
	}
	if b, ok := val.(bool); ok {
		return b
	}
	if f, ok := toFloat64(val); ok {
		return f != 0
	}
	return toBool(val)
}

// EvalCase resolves a CASE from pre-evaluated values. The live path is the
// lazy query.CaseExpr.Evaluate; this remains for Evaluator interface
// completeness. A non-nil expr selects simple-CASE comparison semantics,
// otherwise each condition is tested for truthiness (not strict == true, so
// e.g. CASE WHEN 1 THEN ... matches).
func (ctx *EvalContext) EvalCase(expr interface{}, whens [][2]interface{}, elseVal interface{}) (interface{}, error) {
	for _, w := range whens {
		cond, result := w[0], w[1]
		if expr != nil {
			if cond != nil && compareValues(expr, cond) == 0 {
				return result, nil
			}
			continue
		}
		if b, isNull := toBoolNullable(cond); !isNull && b {
			return result, nil
		}
	}
	return elseVal, nil
}

// EvalCast delegates to applyCast so CAST-as-expression and CAST-as-function
// share a single implementation (they previously diverged, e.g. on
// CAST('3.7' AS INTEGER)). Unknown target types return the value unchanged.
func (ctx *EvalContext) EvalCast(val interface{}, dataType query.TokenType) (interface{}, error) {
	switch dataType {
	case query.TokenInteger, query.TokenReal, query.TokenText, query.TokenBoolean:
		return applyCast(val, castTypeToString(dataType))
	case query.TokenDate, query.TokenTimestamp:
		// CAST AS DATE/TIMESTAMP used to return the value unchanged, so
		// '2024-1-2' stayed a string and compared lexically against
		// '2024-01-15'. Normalize; an unparsable value is NULL (MySQL).
		if val == nil {
			return nil, nil
		}
		t, ok := parseFlexibleTimeValue(val)
		if !ok {
			return nil, nil
		}
		if dataType == query.TokenDate {
			return t.Format("2006-01-02"), nil
		}
		return t.Format("2006-01-02 15:04:05"), nil
	case query.TokenJSON:
		// Text must be a JSON document (MySQL's 3141); it was returned as
		// given, so CAST('x' AS JSON) stored invalid JSON.
		if s, ok := toString(val); ok && val != nil {
			if jsonTextTooDeep(s) {
				return nil, errJSONTooDeep
			}
			if !json.Valid([]byte(s)) {
				return nil, invalidJSONTextError("cast_as_json", 1, s, errors.New("invalid JSON text"))
			}
			// The document as MySQL holds it: CAST('[1.50, 2e1]' AS
			// JSON) is [1.5, 20.0].
			return canonicalJSONText(s), nil
		}
	}
	return val, nil
}

// EvalTemporalCast is CAST(x AS DATE | DATETIME(fsp) | TIMESTAMP |
// TIME(fsp)) as MySQL computes it: DATETIME and TIME were returned as
// given ('2024-01-01' stayed without its time, '12:30' without seconds),
// fractional seconds were neither rounded to the precision nor padded,
// and a number such as 20240101 was read as Unix seconds (1970-08-23)
// instead of YYYYMMDD. An unparsable value is NULL.
func (ctx *EvalContext) EvalTemporalCast(val interface{}, typeName string, fsp int) (interface{}, error) {
	if val == nil {
		return nil, nil
	}
	if typeName == "YEAR" {
		return castYear(val), nil
	}
	if fsp < 0 {
		fsp = 0
	}
	if fsp > 6 {
		fsp = 6
	}
	if typeName == "TIME" {
		// As TIME() reads its argument: junk after a time is dropped
		// (CAST('10:30:00x' AS TIME) is 10:30:00; it was NULL).
		d, ok := parseTimeArg(val)
		if !ok {
			return nil, nil
		}
		// A negative time keeps its sign when it has no whole second
		// (CAST('-00:00:00.6' AS TIME(1)) is -00:00:00.6, CAST('-00:00:00'
		// AS TIME) -00:00:00), as MySQL's TIME does.
		negative := d < 0 || d == 0 && negativeTimeText(val)
		unit := time.Duration(math.Pow10(9 - fsp))
		d = d.Round(unit)
		out := formatTimeValue(d.Truncate(time.Second))
		if negative && !strings.HasPrefix(out, "-") {
			out = "-" + out
		}
		if fsp > 0 {
			frac := (d - d.Truncate(time.Second)) / unit
			if frac < 0 {
				frac = -frac
			}
			out += fmt.Sprintf(".%0*d", fsp, int64(frac))
		}
		return out, nil
	}
	text := ValueToStringKey(val)
	switch v := val.(type) {
	case int64, int, float64:
		// MySQL reads a number as number_to_datetime does (mysqlDateNumber):
		// [YY]YYMMDD or [YY]YYMMDDhhmmss, shorter numbers being YYMMDD with
		// leading zeros (1111 is 2000-11-11; it was NULL).
		n, _ := toFloat64(v)
		if f, isFloat := v.(float64); isFloat && f != math.Trunc(f) {
			// A fraction is the microseconds of a date-time number
			// (CAST(20240101123045.5 AS DATETIME(1)) is ...45.5; it was .0).
			t, ok := fractionalDateNumber(strconv.FormatFloat(f, 'f', -1, 64))
			if !ok {
				return nil, nil
			}
			text = t.Format("2006-01-02 15:04:05.999999")
			break
		}
		t, ok := mysqlDateNumber(strconv.FormatInt(int64(n), 10))
		if !ok {
			return nil, nil
		}
		text = t.Format("2006-01-02 15:04:05")
	case query.Decimal:
		// An exact DECIMAL is a date number like a float one.
		t, ok := parseFlexibleTimeValue(v)
		if !ok {
			return nil, nil
		}
		text = t.Format("2006-01-02 15:04:05.999999")
	}
	t, ok, digits := digitTextTime(text) // CAST('12121' AS DATE) is 2012-12-01
	if isTextValue(val) {
		if it, iok, applies := internalFormatTime(text); applies {
			// CAST('0.112' AS DATE) is 2000-11-02, as MySQL's
			// str_to_datetime reads it.
			t, ok, digits = it, iok, true
		}
	}
	if !digits || !isTextValue(val) {
		t, ok = parseFlexibleTime(padLooseDatetime(text))
	}
	if !ok {
		return nil, nil
	}
	if typeName == "DATE" {
		return t.Format("2006-01-02"), nil
	}
	t = t.Round(time.Duration(math.Pow10(9 - fsp)))
	layout := "2006-01-02 15:04:05"
	if fsp > 0 {
		layout += "." + strings.Repeat("0", fsp)
	}
	return t.Format(layout), nil
}

// negativeTimeText reports a TIME argument written as text with a minus
// sign ('-00:00:00'), which a zero duration cannot hold; a number's zero
// has no sign (CAST(-0.0 AS TIME) is 00:00:00).
func negativeTimeText(v interface{}) bool {
	s, ok := v.(string)
	if b, isBox := v.(StringBox); isBox {
		s, ok = b.String(), true
	}
	return ok && strings.HasPrefix(strings.TrimSpace(s), "-")
}

var looseDatetime = regexp.MustCompile(`^(\d{4})-(\d{1,2})-(\d{1,2})(?:[ T](\d{1,2}):(\d{1,2})(?::(\d{1,2}))?(\.\d+)?)?$`)

// padLooseDatetime zero-pads the parts of '2024-1-2 5:6:7', which MySQL
// accepts as a DATETIME; other text is returned as is.
func padLooseDatetime(s string) string {
	m := looseDatetime.FindStringSubmatch(strings.TrimSpace(s))
	if m == nil {
		return s
	}
	pad := func(p string) string {
		if len(p) == 1 {
			return "0" + p
		}
		return p
	}
	out := m[1] + "-" + pad(m[2]) + "-" + pad(m[3])
	if m[4] != "" {
		sec := m[6]
		if sec == "" {
			sec = "0"
		}
		out += " " + pad(m[4]) + ":" + pad(m[5]) + ":" + pad(sec) + m[7]
	}
	return out
}

func (ctx *EvalContext) EvalSubquery(q *query.SelectStmt) (interface{}, error) {
	subq := ctx.Catalog.resolveOuterRefsForSubquery(q, ctx.Row, ctx.Columns)
	// A scalar subquery's rows come in a covering index's order, which
	// decides its LIMIT's row and GROUP_CONCAT's order.
	unmark := markWholeStatement(subq)
	cols, rows, err := ctx.Catalog.runSubquery(q, subq, ctx.Args)
	unmark()
	if err != nil {
		return nil, err
	}
	if len(cols) > 1 {
		// A scalar subquery has one column (MySQL 1241); the first one
		// was returned and the others ignored.
		return nil, fmt.Errorf("Operand should contain 1 column(s)") //nolint:staticcheck // MySQL's message (1241)
	}
	if len(rows) == 0 || len(rows[0]) == 0 {
		return nil, nil
	}
	if len(rows) > 1 {
		return nil, fmt.Errorf("scalar subquery returned %d rows instead of 1", len(rows))
	}
	return rows[0][0], nil
}

func (ctx *EvalContext) EvalExists(q *query.SelectStmt, not bool) (bool, error) {
	if exists, ok, err := ctx.existsSemiJoin(q); ok {
		if err != nil {
			return false, err
		}
		return exists != not, nil
	}
	subq := ctx.Catalog.resolveOuterRefsForSubquery(q, ctx.Row, ctx.Columns)
	_, rows, err := ctx.Catalog.runSubquery(q, subq, ctx.Args)
	if err != nil {
		return false, err
	}
	exists := len(rows) > 0
	if not {
		return !exists, nil
	}
	return exists, nil
}

// JSONNumberText implements query.JSONNumberTextEvaluator: the JSON text
// the document doc holds for the number at path.
func (ctx *EvalContext) JSONNumberText(doc interface{}, path string) (string, bool) {
	var jsonStr string
	switch d := doc.(type) {
	case string:
		jsonStr = d
	case []byte:
		jsonStr = string(d)
	case query.JSONText:
		jsonStr = string(d)
	default:
		if s, ok := toString(doc); ok {
			jsonStr = s
		} else {
			return "", false
		}
	}
	text, ok := jsonExtractNumberText(jsonStr, path)
	if !ok || strings.ContainsAny(text, "eE") {
		return "", false // an exponent number is a DOUBLE, written by the caller
	}
	return text, true
}

func (ctx *EvalContext) EvalJSONPath(jsonVal interface{}, path string, asText bool) (interface{}, error) {
	if t, isJSON := jsonVal.(query.JSONText); isJSON {
		jsonVal = string(t) // a JSON-typed result column (COLUMN_STATISTICS.HISTOGRAM)
	}
	jsonStr, ok := toString(jsonVal)
	if !ok {
		return nil, nil
	}
	result, err := JSONExtract(jsonStr, path)
	if err != nil {
		// s->'$' of text that is no JSON is MySQL's 3141 for json_extract.
		return nil, jsonDocumentArgumentError("JSON_EXTRACT", []interface{}{jsonStr, path}, err)
	}
	if result == nil {
		return nil, nil
	}
	if asText {
		// ->> is JSON_UNQUOTE(JSON_EXTRACT()): a string unquoted, any
		// other value as MySQL prints its JSON (true, {"x": "1"}).
		if s, ok := result.(string); ok {
			return s, nil
		}
		if t, ok := result.(query.JSONText); ok {
			return string(t), nil
		}
		switch result.(type) {
		case float64, int64, query.Decimal:
			// A number unquotes to its JSON text: 5000.00 stays 5000.00
			// (a DECIMAL embedded with its scale), as in MySQL.
			if text, ok := jsonExtractNumberText(jsonStr, path); ok {
				if strings.ContainsAny(text, "eE") {
					// An exponent number is a DOUBLE: 1e2 prints 100.0.
					if f, ok := result.(float64); ok {
						return query.MySQLJSONDoubleText(f), nil
					}
				}
				return text, nil
			}
		}
		if text, ok := query.MySQLJSONText(result); ok {
			return text, nil
		}
		return ValueToStringKey(result), nil
	}
	return result, nil
}

func (ctx *EvalContext) EvalJSONContains(jsonVal, val interface{}) (bool, error) {
	// Simple JSON contains: check if val string is a substring of jsonVal string
	// This is a simplified implementation; full JSONContains would parse JSON
	jsonStr, ok := toString(jsonVal)
	if !ok {
		return false, nil
	}
	valStr, ok := toString(val)
	if !ok {
		return false, nil
	}
	return strings.Contains(jsonStr, valStr), nil
}

func (ctx *EvalContext) EvalMatch(expr *query.MatchExpr, row []interface{}) (interface{}, error) {
	return evaluateMatchExprLocked(ctx.Catalog, ctx.Row, ctx.Columns, expr, ctx.Args)
}

func (ctx *EvalContext) EvalStar(table string) (interface{}, error) {
	return nil, fmt.Errorf("invalid use of star expression")
}

// EvalWindow resolves a window function to its precomputed value for the current
// row, populated when projecting expressions that nest window functions.
func (ctx *EvalContext) EvalWindow(w *query.WindowExpr) (interface{}, error) {
	if ctx.windowValues != nil {
		if v, ok := ctx.windowValues[w]; ok {
			return v, nil
		}
	}
	return nil, nil
}

func (ctx *EvalContext) EvalColumnRef(table, column string) (interface{}, error) {
	// ColumnRef in expression context: resolve to the column value
	if table != "" {
		return ctx.EvalQualifiedIdentifier(table, column)
	}
	return ctx.EvalIdentifier(column)
}

//lint:ignore U1000 retained for compatibility with generated coverage helpers.
func toStringS(v interface{}) string {
	if s, ok := toString(v); ok {
		return s
	}
	return ""
}

// applyBinaryOp applies a binary operator to pre-evaluated left/right values.
func applyBinaryOp(left, right interface{}, op query.TokenType) (interface{}, error) {
	// Handle logical operators first (they have special NULL semantics per SQL standard)
	switch op {
	case query.TokenAnd:
		leftBool, leftIsNil := toBoolNullable(left)
		rightBool, rightIsNil := toBoolNullable(right)
		if (!leftIsNil && !leftBool) || (!rightIsNil && !rightBool) {
			return false, nil
		}
		if leftIsNil || rightIsNil {
			return nil, nil
		}
		return leftBool && rightBool, nil
	case query.TokenOr:
		leftBool, leftIsNil := toBoolNullable(left)
		rightBool, rightIsNil := toBoolNullable(right)
		if (!leftIsNil && leftBool) || (!rightIsNil && rightBool) {
			return true, nil
		}
		if leftIsNil || rightIsNil {
			return nil, nil
		}
		return leftBool || rightBool, nil
	}

	// NULL-safe equality (<=>): NULL <=> NULL is true, NULL <=> x is false.
	if op == query.TokenNullSafeEq {
		if left == nil && right == nil {
			return true, nil
		}
		if left == nil || right == nil {
			return false, nil
		}
		return predicateCompare(left, right) == 0, nil
	}

	// Handle NULL comparisons (for non-logical operators)
	if left == nil || right == nil {
		switch op {
		case query.TokenIs:
			if rightVal, ok := right.(bool); ok {
				if rightVal {
					return left == nil, nil
				}
				return left != nil, nil
			}
		case query.TokenEq:
			return nil, nil
		case query.TokenNeq:
			return nil, nil
		}
		return nil, nil
	}

	// date ± INTERVAL n unit (MySQL): `col + INTERVAL 1 DAY`, `col - INTERVAL 2 MONTH`.
	// Addition is commutative (`INTERVAL 1 DAY + col`); subtraction is not.
	if op == query.TokenPlus || op == query.TokenMinus {
		if iv, ok := right.(query.IntervalValue); ok {
			return applyIntervalToValue(left, iv, op)
		}
		if iv, ok := left.(query.IntervalValue); ok && op == query.TokenPlus {
			return applyIntervalToValue(right, iv, op)
		}
	}

	// Arithmetic operators
	switch op {
	case query.TokenPlus:
		return addValues(left, right)
	case query.TokenMinus:
		return subtractValues(left, right)
	case query.TokenStar:
		return multiplyValues(left, right)
	case query.TokenSlash:
		return divideValues(left, right)
	case query.TokenPercent:
		return moduloValues(left, right)
	case query.TokenConcat:
		return concatValues(left, right), nil
	case query.TokenBitAnd, query.TokenBitOr, query.TokenBitXor,
		query.TokenShiftLeft, query.TokenShiftRight:
		return bitwiseOp(left, right, op)
	}

	// Comparison operators
	switch op {
	case query.TokenEq:
		return predicateCompare(left, right) == 0, nil
	case query.TokenNeq:
		return predicateCompare(left, right) != 0, nil
	case query.TokenLt:
		return predicateCompare(left, right) < 0, nil
	case query.TokenGt:
		return predicateCompare(left, right) > 0, nil
	case query.TokenLte:
		return predicateCompare(left, right) <= 0, nil
	case query.TokenGte:
		return predicateCompare(left, right) >= 0, nil
	default:
		return false, fmt.Errorf("unsupported operator: %v", op)
	}
}

// bitwiseOp applies an integer bitwise operator as MySQL does: on 64-bit
// unsigned integers, with an unsigned result (BIGINT UNSIGNED), so
// -1 | 0 is 18446744073709551615 and 1 << 63 is 9223372036854775808; a
// shift by 64 or more (or a negative amount, read as a huge unsigned
// one) is 0. Results that fit BIGINT are int64. Operands were int64 and
// results signed (-1 | 0 was -1, 1 << 63 negative, 1 << 63 >> 60 was -8).
func bitwiseOp(left, right interface{}, op query.TokenType) (interface{}, error) {
	a, lok := bitOperand(left)
	b, rok := bitOperand(right)
	if !lok || !rok {
		return nil, fmt.Errorf("bitwise operator requires integer operands")
	}
	var r uint64
	switch op {
	case query.TokenBitAnd:
		r = a & b
	case query.TokenBitOr:
		r = a | b
	case query.TokenBitXor:
		r = a ^ b
	case query.TokenShiftLeft:
		if b < 64 {
			r = a << b
		}
	case query.TokenShiftRight:
		if b < 64 {
			r = a >> b
		}
	default:
		return nil, fmt.Errorf("unsupported bitwise operator: %v", op)
	}
	return bitResult(r), nil
}

// bitOperand is v as MySQL's 64-bit bit operators read it: integers as
// their two's complement, other numbers rounded (half away from zero).
// textBitOperand is a text's leading integer as MySQL's val_uint reads
// it: past BIGINT up to 18446744073709551615, which larger numbers clamp
// to ('18446744073709551615' | 0 was 9223372036854775807).
func textBitOperand(s string) uint64 {
	t := strings.TrimLeft(s, " \t\n\r")
	neg := false
	if t != "" && (t[0] == '-' || t[0] == '+') {
		neg = t[0] == '-'
		t = t[1:]
	}
	end := 0
	for end < len(t) && t[end] >= '0' && t[end] <= '9' {
		end++
	}
	if neg || end == 0 {
		return uint64(query.LeadingInteger(s))
	}
	n, ok := new(big.Int).SetString(t[:end], 10)
	if !ok || n.Cmp(maxUint64Big) > 0 {
		return math.MaxUint64
	}
	return n.Uint64()
}

// noteBitTextTruncation records MySQL's 1292 for a text a bit operator
// reads only the start of ('3x' | 0, '2.5' | 0, the empty string); an integer
// within 64 bits, spaces around it, is read whole.
func noteBitTextTruncation(s string) {
	t := strings.TrimSpace(s)
	if _, err := strconv.ParseInt(t, 10, 64); err == nil {
		return
	}
	if _, err := strconv.ParseUint(strings.TrimPrefix(t, "+"), 10, 64); err == nil {
		return
	}
	noteConversion(fmt.Errorf("Truncated incorrect INTEGER value: '%s'", s)) //nolint:staticcheck // MySQL's message (1292)
}

func bitOperand(v interface{}) (uint64, bool) {
	switch x := v.(type) {
	case int64:
		return uint64(x), true
	case uint64:
		return x, true
	case int:
		return uint64(int64(x)), true
	case bool:
		if x {
			return 1, true
		}
		return 0, true
	}
	// Text is its leading integer ('3x' is 3, 'abc' 0, '2.5' 2 and '1e2'
	// 1), as MySQL's val_uint reads it; it was read as a double and
	// rounded ('2.5' | 0 was 3, '1e2' | 0 100).
	switch x := v.(type) {
	case string:
		noteBitTextTruncation(x)
		return textBitOperand(x), true
	case StringBox:
		noteBitTextTruncation(x.String())
		return textBitOperand(x.String()), true
	}
	f, ok := toFloat64(v)
	if !ok {
		return 0, false
	}
	f = math.Round(f)
	switch {
	case f >= 18446744073709551615:
		return math.MaxUint64, true
	case f >= 9223372036854775808:
		return uint64(f), true
	case f <= -9223372036854775808:
		return 1 << 63, true
	}
	return uint64(int64(f)), true
}

// bitResult is a bit operator's unsigned result: int64 when it fits.
func bitResult(r uint64) interface{} {
	if r <= math.MaxInt64 {
		return int64(r)
	}
	return r
}

// compareAsInt64 returns v as an int64 when it is an integer-typed value (not a
// float or string). uint64/uint above math.MaxInt64 are excluded so the caller
// falls back to float comparison.
func compareAsInt64(v interface{}) (int64, bool) {
	switch n := v.(type) {
	case int:
		return int64(n), true
	case int8:
		return int64(n), true
	case int16:
		return int64(n), true
	case int32:
		return int64(n), true
	case int64:
		return n, true
	case uint8:
		return int64(n), true
	case uint16:
		return int64(n), true
	case uint32:
		return int64(n), true
	case uint:
		if uint64(n) <= math.MaxInt64 {
			return int64(n), true
		}
	case uint64:
		if n <= math.MaxInt64 {
			return int64(n), true
		}
	}
	return 0, false
}

// wholeInt64 returns v as an int64 when it is an integer-typed value OR a
// whole-number float64/float32 within the exact-integer range (matching
// isIntegerType's notion of "integer"). Used by arithmetic so integer operands
// stay in the int64 domain instead of losing precision through float64, while
// preserving the prior int-vs-float result-type decision.
func wholeInt64(v interface{}) (int64, bool) {
	if i, ok := compareAsInt64(v); ok {
		return i, true
	}
	switch n := v.(type) {
	case float64:
		if n == float64(int64(n)) && n >= -1e15 && n <= 1e15 {
			return int64(n), true
		}
	case float32:
		f := float64(n)
		if f == float64(int64(f)) && f >= -1e15 && f <= 1e15 {
			return int64(f), true
		}
	}
	return 0, false
}

// padDateAgainstDatetime compares a date with a date-time as MySQL does,
// the date being midnight: '2024-01-31' = '2024-01-31 00:00:00'. When one
// string is a date (YYYY-MM-DD) and the other a date-time of that shape
// (YYYY-MM-DD hh:mm:ss[.f]), it returns them with the date padded to the
// other's length; ok is false otherwise.
func padDateAgainstDatetime(a, b string) (string, string, bool) {
	const pad = " 00:00:00.000000"
	switch {
	case len(a) == 10 && len(b) >= 19 && len(b) <= 10+len(pad) && isDateText(a) && isDatetimeText(b):
		return a + pad[:len(b)-10], b, true
	case len(b) == 10 && len(a) >= 19 && len(a) <= 10+len(pad) && isDateText(b) && isDatetimeText(a):
		return a, b + pad[:len(a)-10], true
	}
	return "", "", false
}

// padDatetimeFractions pads two date-times of different fractional
// digits to the same digits, so a DATETIME '... 12' equals a DATETIME(3)
// '... 12.000' and sorts before '... 12.500' (joins of columns of two
// precisions confirmed no pair).
func padDatetimeFractions(a, b string) (string, string, bool) {
	const zeros = ".000000"
	if len(a) < 19 || len(b) < 19 {
		return padTimeFractions(a, b)
	}
	if len(a) < 19 || len(b) < 19 || len(a) > 26 || len(b) > 26 || !isDatetimeText(a) || !isDatetimeText(b) {
		return "", "", false
	}
	if (len(a) > 19 && a[19] != '.') || (len(b) > 19 && b[19] != '.') {
		return "", "", false
	}
	if len(a) < len(b) {
		return a + zeros[len(a)-19:len(b)-19], b, true
	}
	return a, b + zeros[len(b)-19:len(a)-19], true
}

// padTimeFractions pads the shorter fraction of two TIME texts
// ('[-]h:mm:ss[.f]') with zeros: a TIME '10:00:00' equals a TIME(1)
// '10:00:00.0', as MySQL compares them.
func padTimeFractions(a, b string) (string, string, bool) {
	if len(a) > 16 || len(b) > 16 || !timeText(a) || !timeText(b) {
		return "", "", false
	}
	fa, fb := timeFractionDigits(a), timeFractionDigits(b)
	if fa == fb {
		return "", "", false
	}
	pad := func(s string, have, want int) string {
		if have == 0 {
			s += "."
		}
		return s + strings.Repeat("0", want-have)
	}
	if fa < fb {
		return pad(a, fa, fb), b, true
	}
	return a, pad(b, fb, fa), true
}

// timeFractionDigits is the number of fractional digits of a TIME text.
func timeFractionDigits(s string) int {
	if dot := strings.IndexByte(s, '.'); dot >= 0 {
		return len(s) - dot - 1
	}
	return 0
}

func isDateText(s string) bool {
	if len(s) < 10 || s[4] != '-' || s[7] != '-' {
		return false
	}
	for _, i := range [...]int{0, 1, 2, 3, 5, 6, 8, 9} {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func isDatetimeText(s string) bool {
	return len(s) >= 19 && isDateText(s) && s[10] == ' ' && s[13] == ':' && s[16] == ':'
}

func compareValues(a, b interface{}) int {
	// NULLs sort first (before all non-NULL values), as in MySQL and SQLite.
	if a == nil && b == nil {
		return 0
	}
	if a == nil {
		return -1
	}
	if b == nil {
		return 1
	}

	// Both operands are strings: compare as strings (SQL TEXT semantics).
	// Numeric coercion must not apply here — '0123' is not equal to '123'
	// and '1e3' is not equal to '1000'. Coercion is kept only for mixed
	// string/number operand pairs below.
	aStr, aIsStr := toString(a)
	bStr, bIsStr := toString(b)
	if aIsStr && bIsStr {
		if len(aStr) != len(bStr) {
			if pa, pb, ok := padDateAgainstDatetime(aStr, bStr); ok {
				return strings.Compare(pa, pb)
			}
			if pa, pb, ok := padDatetimeFractions(aStr, bStr); ok {
				return strings.Compare(pa, pb)
			}
		}
		if c, ok := compareLongTimes(aStr, bStr); ok {
			return c
		}
		return strings.Compare(aStr, bStr)
	}

	// Bools normalize to their storage representation (int64 0/1) so a
	// stored boolean and an integer literal compare equal regardless of
	// which form arrives (WHERE flag = 1 must match bool-true rows), and
	// bools inherit the numeric tiers' consistent ordering instead of a
	// dual string/numeric representation that breaks transitivity
	// (false≡0, 0<"NaN", false>"NaN").
	if ab, ok := a.(bool); ok {
		if ab {
			a = int64(1)
		} else {
			a = int64(0)
		}
	}
	if bb, ok := b.(bool); ok {
		if bb {
			b = int64(1)
		} else {
			b = int64(0)
		}
	}

	// Integer-typed operands are compared directly as int64 to avoid the
	// precision loss of routing values > 2^53 through float64, which made
	// ORDER BY, MIN/MAX and comparisons treat distinct big integers as equal.
	if ai, aok := compareAsInt64(a); aok {
		if bi, bok := compareAsInt64(b); bok {
			switch {
			case ai < bi:
				return -1
			case ai > bi:
				return 1
			default:
				return 0
			}
		}
	}

	if r, ok := compareUnsigned(a, b); ok {
		return r
	}
	if r, ok := compareExact(a, b); ok {
		return r
	}

	// Handle numeric types (includes string numbers like "123")
	aNum, aIsNum := toFloat64(a)
	bNum, bIsNum := toFloat64(b)
	if aIsNum && bIsNum {
		if aNum < bNum {
			return -1
		}
		if aNum > bNum {
			return 1
		}
		return 0
	}

	// Fallback to string comparison (use fast conversion for known types)
	return strings.Compare(valueToString(a), valueToString(b))
}

// stringNumberMathFunctions read string arguments as their leading number.
var stringNumberMathFunctions = map[string]bool{
	"SQRT": true, "SIGN": true, "TRUNCATE": true, "EXP": true, "SIN": true, "COS": true,
	"TAN": true, "ASIN": true, "ACOS": true, "ATAN": true, "ATAN2": true, "COT": true,
	"LN": true, "LOG": true, "LOG2": true, "LOG10": true, "POW": true, "POWER": true,
	"DEGREES": true, "RADIANS": true, "ABS": true, "FLOOR": true, "CEIL": true, "CEILING": true,
}

// evaluateMathFunction handles ABS, ROUND, FLOOR, CEIL math functions.
// evaluateMathFunction dispatches a math function and normalizes a non-finite
// float result (NaN/±Inf, e.g. from POWER(-2,0.5), POWER(0,-1) or EXP(1000)) to
// SQL NULL — matching MySQL/SQLite and preventing NaN/Inf (which JSON cannot
// encode and the wire protocol mishandles) from leaking to clients.
func evaluateMathFunction(funcName string, evalArgs []interface{}) (interface{}, bool, error) {
	if funcName == "ATAN" && len(evalArgs) == 2 {
		funcName = "ATAN2" // ATAN(y, x) is MySQL's two-argument arctangent
	}
	for i, a := range evalArgs {
		if b, isBool := a.(bool); isBool {
			// TRUE and a predicate's value are the integers 1/0, as in
			// MySQL: ABS(TRUE) and ROUND(1 = 1) are BIGINT 1, not DOUBLE.
			evalArgs = append([]interface{}(nil), evalArgs...)
			evalArgs[i] = boolInt(b)
		}
	}
	if stringNumberMathFunctions[funcName] {
		// A string argument is its leading number, as in MySQL
		// (ASIN('foo') is 0, SQRT('16x') is 4).
		copied := false
		for i, a := range evalArgs {
			switch a.(type) {
			case string, StringBox:
				if !copied {
					evalArgs = append([]interface{}(nil), evalArgs...)
					copied = true
				}
				evalArgs[i] = arithmeticOperand(a)
			}
		}
	}
	val, handled, err := evaluateMathFunctionRaw(funcName, evalArgs)
	if handled && err == nil {
		if f, ok := val.(float64); ok && (math.IsNaN(f) || math.IsInf(f, 0)) {
			return nil, true, nil
		}
	}
	return val, handled, err
}

func evaluateMathFunctionRaw(funcName string, evalArgs []interface{}) (interface{}, bool, error) {
	if v, ok, err := unsignedMath(funcName, evalArgs); ok {
		return v, true, err
	}
	switch funcName {
	case "ABS":
		if len(evalArgs) < 1 {
			return nil, true, fmt.Errorf("ABS requires at least 1 argument")
		}
		if evalArgs[0] == nil {
			return nil, true, nil
		}
		if n, ok := absNumber(evalArgs[0]); ok {
			return n, true, nil
		}
		return evalArgs[0], true, nil

	case "ROUND":
		if len(evalArgs) < 1 {
			return nil, true, fmt.Errorf("ROUND requires at least 1 argument")
		}
		if evalArgs[0] == nil {
			return nil, true, nil
		}
		if v, done := extremeRoundDigits(evalArgs); done {
			return v, true, nil
		}
		if d, isDec := evalArgs[0].(query.Decimal); isDec {
			return decimalRound(d, evalArgs, false), true, nil
		}
		f, ok := toFloat64(evalArgs[0])
		if !ok {
			return evalArgs[0], true, nil
		}
		precision := 0
		if len(evalArgs) >= 2 {
			if p, ok := toFloat64(evalArgs[1]); ok {
				precision = int(p)
			}
		}
		if n, isInt := evalArgs[0].(int64); isInt {
			r, ok := roundInteger(n, precision)
			if !ok {
				return nil, true, roundIntegerOverflow(n, precision)
			}
			return r, true, nil
		}
		// math.Pow handles negative precision (rounding to the left of the
		// decimal point); the old counting loop ran zero times for negative
		// precision, so ROUND(123.456, -1) wrongly returned 123 instead of 120.
		divisor := math.Pow(10, float64(precision))
		result := math.Round(f*divisor) / divisor
		if precision >= 0 && precision <= 30 && !math.IsInf(f, 0) && !math.IsNaN(f) {
			// Round the value's shortest decimal form, as MySQL rounds a
			// DECIMAL: ROUND(1.005, 2) is 1.01 (1.005 is 1.00499... as a
			// float, which f*100 rounds down).
			if r, err := roundDecimal(f, precision); err == nil {
				result = r
			}
		}
		if precision == 0 {
			return float64(int64(result)), true, nil
		}
		return result, true, nil

	case "FLOOR":
		if len(evalArgs) < 1 {
			return nil, true, fmt.Errorf("FLOOR requires at least 1 argument")
		}
		if evalArgs[0] == nil {
			return nil, true, nil
		}
		if n, isInt := evalArgs[0].(int64); isInt {
			return n, true, nil // exact: a float would lose BIGINT digits
		}
		if d, isDec := evalArgs[0].(query.Decimal); isDec {
			return decimalFloorCeil(d, false), true, nil
		}
		if f, ok := toFloat64(evalArgs[0]); ok {
			// A DOUBLE keeps -0 (FLOOR(-0e0), as MySQL prints it); an
			// exact argument's result becomes an integer
			// (query.exactFloorCeil), which has none.
			return math.Floor(f), true, nil
		}
		return evalArgs[0], true, nil

	case "CEIL", "CEILING":
		if len(evalArgs) < 1 {
			return nil, true, fmt.Errorf("CEIL requires at least 1 argument")
		}
		if evalArgs[0] == nil {
			return nil, true, nil
		}
		if n, isInt := evalArgs[0].(int64); isInt {
			return n, true, nil // exact: a float would lose BIGINT digits
		}
		if d, isDec := evalArgs[0].(query.Decimal); isDec {
			return decimalFloorCeil(d, true), true, nil
		}
		if f, ok := toFloat64(evalArgs[0]); ok {
			// CEIL(-0.5) is 0 (exactFloorCeil), CEIL(-0.5e0) and
			// CEIL('-0.2') the DOUBLE -0, as in MySQL.
			return math.Ceil(f), true, nil
		}
		return evalArgs[0], true, nil

	case "MOD":
		if len(evalArgs) < 2 {
			return nil, true, fmt.Errorf("MOD requires 2 arguments")
		}
		if evalArgs[0] == nil || evalArgs[1] == nil {
			return nil, true, nil
		}
		// Text is read by its leading number, as by the % operator:
		// MOD('2024-02-29', 7) is 2024 MOD 7, MOD('abc', 2) is 0.
		a, b := arithmeticOperand(evalArgs[0]), arithmeticOperand(evalArgs[1])
		_, aok := toFloat64(a)
		_, bok := toFloat64(b)
		if !aok || !bok {
			return nil, true, fmt.Errorf("MOD requires numeric arguments")
		}
		// The % operator's value: integers exact, decimals by
		// decimalModulo, a text operand DOUBLE, a zero divisor NULL in a
		// query and 1365 in a strict data change.
		v, err := moduloValues(evalArgs[0], evalArgs[1])
		return v, true, err

	case "POWER", "POW":
		if len(evalArgs) < 2 {
			return nil, true, fmt.Errorf("POWER requires 2 arguments")
		}
		if evalArgs[0] == nil || evalArgs[1] == nil {
			return nil, true, nil
		}
		base, bok := toFloat64(evalArgs[0])
		exp, eok := toFloat64(evalArgs[1])
		if !bok || !eok {
			return nil, true, fmt.Errorf("POWER requires numeric arguments")
		}
		v := precisePow(base, exp)
		// A NaN result (a negative base to a fractional power) is out
		// of range too in MySQL: POW(-0.5, 1.5) is 1690, it was NULL.
		if math.IsInf(v, 0) || math.IsNaN(v) {
			return nil, true, doubleRangeError("pow", base, exp)
		}
		return v, true, nil

	case "SQRT":
		if len(evalArgs) < 1 {
			return nil, true, fmt.Errorf("SQRT requires 1 argument")
		}
		if evalArgs[0] == nil {
			return nil, true, nil
		}
		f, ok := toFloat64(evalArgs[0])
		if !ok {
			return nil, true, fmt.Errorf("SQRT requires a numeric argument")
		}
		if f < 0 {
			// MySQL/SQLite return NULL for SQRT of a negative value (Postgres
			// errors, but this engine follows MySQL semantics — LOG(-1) already
			// returns NULL here). Erroring aborts the entire query.
			return nil, true, nil
		}
		return math.Sqrt(f), true, nil

	case "SIGN":
		if len(evalArgs) < 1 || evalArgs[0] == nil {
			return nil, true, nil
		}
		f, ok := toFloat64(evalArgs[0])
		if !ok {
			return nil, true, fmt.Errorf("SIGN requires a numeric argument")
		}
		switch {
		case f > 0:
			return int64(1), true, nil
		case f < 0:
			return int64(-1), true, nil
		default:
			return int64(0), true, nil
		}

	case "TRUNCATE", "TRUNC":
		if len(evalArgs) < 1 || evalArgs[0] == nil {
			return nil, true, nil
		}
		if v, done := extremeRoundDigits(evalArgs); done {
			return v, true, nil
		}
		if d, isDec := evalArgs[0].(query.Decimal); isDec {
			return decimalRound(d, evalArgs, true), true, nil
		}
		places := 0
		if len(evalArgs) >= 2 {
			if p, ok := toFloat64(evalArgs[1]); ok {
				places = int(p)
			}
		}
		if n, isInt := evalArgs[0].(int64); isInt {
			// An integer stays exact: TRUNCATE(9007199254740993, -2) is
			// 9007199254740900 (a float64 made it 9.0071992547409e15).
			if places >= 0 {
				return n, true, nil
			}
			if places < -18 {
				return int64(0), true, nil
			}
			p := int64(math.Pow10(-places))
			return n / p * p, true, nil
		}
		f, ok := toFloat64(evalArgs[0])
		if !ok {
			return nil, true, fmt.Errorf("TRUNCATE requires a numeric argument")
		}
		mult := math.Pow(10, float64(places))
		return math.Trunc(f*mult) / mult, true, nil

	case "EXP":
		if len(evalArgs) < 1 || evalArgs[0] == nil {
			return nil, true, nil
		}
		if f, ok := toFloat64(evalArgs[0]); ok {
			v := preciseExp(f)
			if math.IsInf(v, 0) {
				return nil, true, doubleRangeError("exp", f)
			}
			return v, true, nil
		}
		return nil, true, fmt.Errorf("EXP requires a numeric argument")

	case "LN":
		if len(evalArgs) < 1 || evalArgs[0] == nil {
			return nil, true, nil
		}
		f, ok := toFloat64(evalArgs[0])
		if !ok {
			return nil, true, nil
		}
		if f <= 0 {
			v, err := invalidLogarithm()
			return v, true, err
		}
		return preciseLog(f), true, nil

	case "LOG":
		// LOG(x) is natural log; LOG(b, x) is log base b (MySQL).
		if len(evalArgs) < 1 || evalArgs[0] == nil {
			return nil, true, nil
		}
		a, ok := toFloat64(evalArgs[0])
		if !ok {
			return nil, true, nil
		}
		if len(evalArgs) >= 2 {
			if evalArgs[1] == nil {
				return nil, true, nil // LOG(b, NULL) is NULL, not LOG(b)
			}
			x, ok2 := toFloat64(evalArgs[1])
			if !ok2 {
				return nil, true, nil
			}
			if a <= 0 || a == 1 || x <= 0 {
				v, err := invalidLogarithm()
				return v, true, err
			}
			return preciseLog(x) / preciseLog(a), true, nil
		}
		if a <= 0 {
			v, err := invalidLogarithm()
			return v, true, err
		}
		return preciseLog(a), true, nil

	case "LOG10":
		if len(evalArgs) < 1 || evalArgs[0] == nil {
			return nil, true, nil
		}
		f, ok := toFloat64(evalArgs[0])
		if !ok {
			return nil, true, nil
		}
		if f <= 0 {
			v, err := invalidLogarithm()
			return v, true, err
		}
		return preciseLog10(f), true, nil

	case "LOG2":
		if len(evalArgs) < 1 || evalArgs[0] == nil {
			return nil, true, nil
		}
		f, ok := toFloat64(evalArgs[0])
		if !ok {
			return nil, true, nil
		}
		if f <= 0 {
			v, err := invalidLogarithm()
			return v, true, err
		}
		return preciseLog2(f), true, nil

	case "PI":
		return math.Pi, true, nil

	case "RADIANS":
		if len(evalArgs) < 1 || evalArgs[0] == nil {
			return nil, true, nil
		}
		if f, ok := toFloat64(evalArgs[0]); ok {
			return f * radiansPerDegree, true, nil
		}
		return nil, true, nil

	case "DEGREES":
		if len(evalArgs) < 1 || evalArgs[0] == nil {
			return nil, true, nil
		}
		if f, ok := toFloat64(evalArgs[0]); ok {
			return f * degreesPerRadian, true, nil
		}
		return nil, true, nil

	case "GREATEST", "LEAST":
		if len(evalArgs) == 0 {
			return nil, true, nil
		}
		// A string among numbers makes MySQL compare every argument as a
		// string (GREATEST('11', 5, 2) is '5'); they compared as numbers.
		asText := false
		sawString, sawNumber := false, false
		for _, v := range evalArgs {
			if _, isText := toString(v); isText {
				sawString = true
			} else if isNumberValue(v) {
				sawNumber = true
			}
		}
		asText = sawString && sawNumber
		var best interface{}
		for _, v := range evalArgs {
			if v == nil {
				return nil, true, nil // any NULL yields NULL (MySQL semantics)
			}
			if best == nil {
				best = v
				continue
			}
			var cmp int
			if asText {
				cmp = strings.Compare(ValueToStringKey(v), ValueToStringKey(best))
			} else {
				cmp = compareValues(v, best)
			}
			if (funcName == "GREATEST" && cmp > 0) || (funcName == "LEAST" && cmp < 0) {
				best = v
			}
		}
		if asText {
			// The result is a string too: HEX(LEAST('12', 0)) is '30'.
			return ValueToStringKey(best), true, nil
		}
		return best, true, nil

	case "SIN", "COS", "TAN", "ASIN", "ACOS", "ATAN", "COT", "SINH", "COSH", "TANH":
		if len(evalArgs) < 1 || evalArgs[0] == nil {
			return nil, true, nil
		}
		f, ok := toFloat64(evalArgs[0])
		if !ok {
			return nil, true, fmt.Errorf("%s requires a numeric argument", funcName)
		}
		switch funcName {
		case "SIN":
			return preciseSin(f), true, nil
		case "COS":
			return preciseCos(f), true, nil
		case "TAN":
			return preciseTan(f), true, nil
		case "ASIN":
			return preciseAsin(f), true, nil
		case "ACOS":
			return preciseAcos(f), true, nil
		case "ATAN":
			return preciseAtan(f), true, nil
		case "COT":
			c := 1.0 / preciseTan(f)
			if math.IsInf(c, 0) || math.IsNaN(c) {
				// COT(0) is 1690, as MySQL's check_float_overflow; the
				// call names its argument as written.
				return nil, true, fmt.Errorf("DOUBLE value is out of range in 'cot(%s)'", query.MySQLDoubleText(f)) //nolint:staticcheck // MySQL's message (1690)
			}
			return c, true, nil
		case "SINH":
			return math.Sinh(f), true, nil
		case "COSH":
			return math.Cosh(f), true, nil
		case "TANH":
			return math.Tanh(f), true, nil
		}

	case "ATAN2":
		if len(evalArgs) < 2 || evalArgs[0] == nil || evalArgs[1] == nil {
			return nil, true, nil
		}
		y, yok := toFloat64(evalArgs[0])
		x, xok := toFloat64(evalArgs[1])
		if !yok || !xok {
			return nil, true, fmt.Errorf("ATAN2 requires numeric arguments")
		}
		return preciseAtan2(y, x), true, nil
	}
	return nil, false, nil
}

// evaluateCastFunction handles the CAST type conversion.
func evaluateCastFunction(funcName string, evalArgs []interface{}) (interface{}, bool, error) {
	if funcName != "CAST" {
		return nil, false, nil
	}
	if len(evalArgs) < 2 {
		return nil, true, fmt.Errorf("CAST requires 2 arguments")
	}
	targetType, ok := evalArgs[1].(string)
	if !ok {
		targetType = toUpperFast(ValueToStringKey(evalArgs[1]))
	}
	result, err := applyCast(evalArgs[0], targetType)
	return result, true, err
}

// applyCast converts val to the target type. Used by both evaluateCastFunction
// (CAST as function call) and EvalCast (CAST as expression node).
func applyCast(val interface{}, targetType string) (interface{}, error) {
	if val == nil {
		return nil, nil
	}
	switch targetType {
	case "INTEGER", "INT":
		switch x := val.(type) {
		case int64:
			return x, nil // exact: a float64 holds 53 bits
		case int:
			return int64(x), nil
		case uint64:
			return int64(x), nil // #nosec G115 -- MySQL's reinterpretation (SIGNED of a BIGINT UNSIGNED)
		}
		if _, isString := toString(val); !isString {
			if f, ok := toFloat64(val); ok {
				return int64(f), nil
			}
		}
		if s, ok := toString(val); ok {
			written := s
			s = strings.TrimSpace(s)
			if i, err := strconv.ParseInt(s, 10, 64); err == nil {
				return i, nil
			}
			// MySQL reads an integer: the sign and digits a string starts
			// with, warning about the rest. CAST('1e3' AS SIGNED) is 1 and
			// CAST('1.5' AS SIGNED) 1 (they were 1000 and, silently, 1).
			if i, ok := leadingInteger(s); ok {
				noteConversion(errTruncatedValue("INTEGER", written))
				return i, nil
			}
			if f, err := query.ParseDouble(s); err == nil {
				return int64(f), nil
			}
			// MySQL/SQLite parse the leading numeric run: CAST('12abc') = 12,
			// CAST('abc') = 0 (no leading digits). MySQL warns (1292).
			noteConversion(errTruncatedValue("INTEGER", s))
			if prefix := leadingNumericPrefix(s); prefix != "" {
				if f, err := query.ParseDouble(prefix); err == nil {
					return int64(f), nil
				}
			}
			return int64(0), nil
		}
		if b, ok := val.(bool); ok {
			if b {
				return int64(1), nil
			}
			return int64(0), nil
		}
	case "REAL", "FLOAT":
		if f, ok := toFloat64(val); ok {
			return f, nil
		}
		if written, ok := toString(val); ok {
			s := strings.TrimSpace(written)
			if f, err := query.ParseDouble(s); err == nil {
				return f, nil
			}
			// Leading numeric run (MySQL/SQLite): CAST('1.5xyz' AS REAL) =
			// 1.5. MySQL's warning holds the text as given (' x').
			noteConversion(errTruncatedValue("DOUBLE", written))
			if prefix := leadingNumericPrefix(s); prefix != "" {
				if f, err := query.ParseDouble(prefix); err == nil {
					return f, nil
				}
			}
			return 0.0, nil
		}
	case "TEXT", "STRING":
		return ValueToStringKey(val), nil
	case "BOOLEAN", "BOOL":
		if b, ok := val.(bool); ok {
			return b, nil
		}
		if f, ok := toFloat64(val); ok {
			return f != 0, nil
		}
		if s, ok := toString(val); ok {
			return strings.EqualFold(s, "true") || s == "1", nil
		}
	}
	return val, nil
}

// leadingInteger is the integer an optional sign and the digits s
// starts with form; ok is false when s starts with no digit or they
// overflow BIGINT.
func leadingInteger(s string) (int64, bool) {
	end := 0
	if end < len(s) && (s[end] == '-' || s[end] == '+') {
		end++
	}
	digits := end
	for end < len(s) && s[end] >= '0' && s[end] <= '9' {
		end++
	}
	if end == digits {
		return 0, false
	}
	i, err := strconv.ParseInt(s[:end], 10, 64)
	return i, err == nil
}

// leadingNumericPrefix returns the longest leading substring of s that forms a
// numeric literal (optional sign, digits, optional fraction, optional exponent),
// or "" if s does not start with a number. Mirrors MySQL/SQLite string→number
// coercion where a trailing non-numeric suffix is ignored (CAST('12abc') = 12).
func leadingNumericPrefix(s string) string {
	i, n := 0, len(s)
	if i < n && (s[i] == '+' || s[i] == '-') {
		i++
	}
	mantissaStart := i
	for i < n && s[i] >= '0' && s[i] <= '9' {
		i++
	}
	if i < n && s[i] == '.' {
		i++
		for i < n && s[i] >= '0' && s[i] <= '9' {
			i++
		}
	}
	// Require at least one digit in the mantissa (rejects "", "-", ".", "abc").
	hasDigit := false
	for j := mantissaStart; j < i; j++ {
		if s[j] >= '0' && s[j] <= '9' {
			hasDigit = true
			break
		}
	}
	if !hasDigit {
		return ""
	}
	// Optional exponent, only consumed if it has at least one digit.
	if i < n && (s[i] == 'e' || s[i] == 'E') {
		j := i + 1
		if j < n && (s[j] == '+' || s[j] == '-') {
			j++
		}
		expStart := j
		for j < n && s[j] >= '0' && s[j] <= '9' {
			j++
		}
		if j > expStart {
			i = j
		}
	}
	return s[:i]
}

// evaluateVectorFunction handles COSINE_SIMILARITY, L2_DISTANCE, INNER_PRODUCT.
func evaluateVectorFunction(funcName string, evalArgs []interface{}) (interface{}, bool, error) {
	switch funcName {
	case "COSINE_SIMILARITY", "COSINE_SIMILARIT":
		if len(evalArgs) != 2 {
			return nil, true, fmt.Errorf("COSINE_SIMILARITY requires exactly 2 arguments")
		}
		v1, err := toVector(evalArgs[0])
		if err != nil {
			return nil, true, fmt.Errorf("COSINE_SIMILARITY first argument: %w", err)
		}
		v2, err := toVector(evalArgs[1])
		if err != nil {
			return nil, true, fmt.Errorf("COSINE_SIMILARITY second argument: %w", err)
		}
		return cosineSimilarity(v1, v2), true, nil

	case "L2_DISTANCE", "L2_DIST":
		if len(evalArgs) != 2 {
			return nil, true, fmt.Errorf("L2_DISTANCE requires exactly 2 arguments")
		}
		v1, err := toVector(evalArgs[0])
		if err != nil {
			return nil, true, fmt.Errorf("L2_DISTANCE first argument: %w", err)
		}
		v2, err := toVector(evalArgs[1])
		if err != nil {
			return nil, true, fmt.Errorf("L2_DISTANCE second argument: %w", err)
		}
		return l2Distance(v1, v2), true, nil

	case "INNER_PRODUCT", "DOT_PRODUCT", "DOT":
		if len(evalArgs) != 2 {
			return nil, true, fmt.Errorf("INNER_PRODUCT requires exactly 2 arguments")
		}
		v1, err := toVector(evalArgs[0])
		if err != nil {
			return nil, true, fmt.Errorf("INNER_PRODUCT first argument: %w", err)
		}
		v2, err := toVector(evalArgs[1])
		if err != nil {
			return nil, true, fmt.Errorf("INNER_PRODUCT second argument: %w", err)
		}
		return innerProduct(v1, v2), true, nil
	}
	return nil, false, nil
}

// toVector converts an interface value to a []float64 vector
func toVector(v interface{}) ([]float64, error) {
	switch vec := v.(type) {
	case []float64:
		return vec, nil
	case []interface{}:
		result := make([]float64, len(vec))
		for i, val := range vec {
			switch fv := val.(type) {
			case float64:
				result[i] = fv
			case int:
				result[i] = float64(fv)
			case int64:
				result[i] = float64(fv)
			case float32:
				result[i] = float64(fv)
			default:
				return nil, fmt.Errorf("element %d is not a number: %T", i, val)
			}
		}
		return result, nil
	case string:
		return parseVectorString(vec)
	case StringBox:
		return parseVectorString(vec.String())
	case nil:
		return nil, fmt.Errorf("cannot convert NULL to vector")
	default:
		return nil, fmt.Errorf("cannot convert %T to vector", v)
	}
}

// parseVectorString parses a JSON array literal such as "[1, 2.5, 3]" into a
// float64 vector, so vector functions accept string/JSON literals and
// string-typed column values, not only already-parsed arrays.
func parseVectorString(s string) ([]float64, error) {
	var arr []float64
	if err := json.Unmarshal([]byte(s), &arr); err != nil {
		return nil, fmt.Errorf("cannot convert string %q to vector: %w", s, err)
	}
	return arr, nil
}

func toInt64(v interface{}) (int64, bool) {
	switch n := v.(type) {
	case int:
		return int64(n), true
	case int8:
		return int64(n), true
	case int16:
		return int64(n), true
	case int32:
		return int64(n), true
	case int64:
		return n, true
	case uint:
		if uint64(n) > math.MaxInt64 {
			return 0, false // overflows int64
		}
		return int64(n), true
	case uint8:
		return int64(n), true
	case uint16:
		return int64(n), true
	case uint32:
		return int64(n), true
	case uint64:
		if n > math.MaxInt64 {
			return 0, false // overflows int64
		}
		return int64(n), true
	case float32:
		if n == float32(int64(n)) {
			return int64(n), true
		}
	case float64:
		if n == float64(int64(n)) {
			return int64(n), true
		}
	}
	return 0, false
}

func toFloat64(v interface{}) (float64, bool) {
	switch n := v.(type) {
	case int:
		return float64(n), true
	case int8:
		return float64(n), true
	case int16:
		return float64(n), true
	case int32:
		return float64(n), true
	case int64:
		return float64(n), true
	case uint:
		return float64(n), true
	case uint8:
		return float64(n), true
	case uint16:
		return float64(n), true
	case uint32:
		return float64(n), true
	case uint64:
		// #nosec G115 -- conversion may round above 2^53, matching float64
		// semantics for large integers (int64 converts the same way).
		return float64(n), true
	case float32:
		return float64(n), true
	case float64:
		return n, true
	case query.Decimal:
		return n.Float64(), true
	case bool:
		if n {
			return 1, true
		}
		return 0, true
	case string:
		// Fast path: skip strings that clearly aren't numbers
		if !looksLikeNumber(n) {
			return 0, false
		}
		// Try to parse string as number (SQLite-compatible behavior)
		if f, err := query.ParseDouble(n); err == nil {
			return f, true
		}
		return 0, false
	case *string:
		if n == nil {
			return 0, false
		}
		if !looksLikeNumber(*n) {
			return 0, false
		}
		if f, err := query.ParseDouble(*n); err == nil {
			return f, true
		}
		return 0, false
	case StringBox:
		if n.ptr == nil {
			return 0, false
		}
		if !looksLikeNumber(*n.ptr) {
			return 0, false
		}
		if f, err := query.ParseDouble(*n.ptr); err == nil {
			return f, true
		}
		return 0, false
	default:
		return 0, false
	}
}

// looksLikeNumber quickly rejects strings that cannot be valid numbers,
// avoiding an expensive strconv.ParseFloat allocation on failure.
func looksLikeNumber(s string) bool {
	if len(s) == 0 {
		return false
	}
	c := s[0]
	// Allow leading sign or digit or decimal point
	if c != '+' && c != '-' && c != '.' && (c < '0' || c > '9') {
		return false
	}
	// Must contain at least one digit to be a number
	for i := 0; i < len(s); i++ {
		if s[i] >= '0' && s[i] <= '9' {
			return true
		}
	}
	return false
}

// evaluateMatchExprLocked evaluates MATCH ... AGAINST for full-text search.
// Caller must hold c.mu (read or write lock).
func evaluateMatchExprLocked(c *Catalog, row []interface{}, columns []ColumnDef, expr *query.MatchExpr, args []interface{}) (interface{}, error) {
	// Get the pattern value
	patternVal, err := evaluateExpression(c, row, columns, expr.Pattern, args)
	if err != nil {
		return nil, err
	}
	if patternVal == nil {
		return false, nil
	}
	pattern := ValueToStringKey(patternVal)

	// The row's live column text is searched (catalog_fulltext_match.go):
	// the inverted index of CREATE FULLTEXT INDEX is not maintained on
	// writes, so gating on it produced false negatives.
	var texts []string
	for _, colExpr := range expr.Columns {
		colVal, err := evaluateExpression(c, row, columns, colExpr, args)
		if err != nil {
			continue
		}
		if colVal != nil {
			texts = append(texts, ValueToStringKey(colVal))
		}
	}
	if len(texts) == 0 {
		return false, nil
	}
	if stats := c.fullTextStatsFor(expr, pattern); stats != nil {
		return fullTextRelevance(texts, pattern, expr.Mode, stats), nil
	}
	_, _, parser := c.fullTextIndexTable(expr)
	return fullTextMatches(texts, pattern, expr.Mode, parser), nil
}

// evalBinaryExprValue evaluates a binary expression with already-evaluated operands.
func evalBinaryExprValue(left, right interface{}, operator query.TokenType) (interface{}, error) {
	if left == nil || right == nil {
		switch operator {
		case query.TokenAnd:
			if left == nil && right == nil {
				return nil, nil
			}
			if left == nil {
				if toBool(right) {
					return nil, nil // NULL AND true = NULL
				}
				return false, nil // NULL AND false = false
			}
			if toBool(left) {
				return nil, nil // true AND NULL = NULL
			}
			return false, nil // false AND NULL = false
		case query.TokenOr:
			if left == nil && right == nil {
				return nil, nil
			}
			if left == nil {
				if toBool(right) {
					return true, nil // NULL OR true = true
				}
				return nil, nil // NULL OR false = NULL
			}
			if toBool(left) {
				return true, nil // true OR NULL = true
			}
			return nil, nil // false OR NULL = NULL
		case query.TokenConcat:
			// Concat with NULL returns NULL in standard SQL
			return nil, nil
		default:
			return nil, nil
		}
	}
	// Handle arithmetic in value expressions. Delegate to the shared helpers
	// so integer operands stay in the int64 domain (routing through float64
	// silently corrupts values above 2^53).
	{
		switch operator {
		case query.TokenPlus:
			return addValues(left, right)
		case query.TokenMinus:
			return subtractValues(left, right)
		case query.TokenStar:
			return multiplyValues(left, right)
		case query.TokenSlash:
			return divideValues(left, right)
		case query.TokenPercent:
			return moduloValues(left, right)
		}
	}
	// Comparison operators
	switch operator {
	case query.TokenEq:
		return compareValues(left, right) == 0, nil
	case query.TokenNeq:
		return compareValues(left, right) != 0, nil
	case query.TokenLt:
		return compareValues(left, right) < 0, nil
	case query.TokenGt:
		return compareValues(left, right) > 0, nil
	case query.TokenLte:
		return compareValues(left, right) <= 0, nil
	case query.TokenGte:
		return compareValues(left, right) >= 0, nil
	case query.TokenAnd:
		return toBool(left) && toBool(right), nil
	case query.TokenOr:
		return toBool(left) || toBool(right), nil
	case query.TokenConcat:
		return concatValues(left, right), nil
	}
	return nil, fmt.Errorf("unsupported binary operator in value expression")
}

// evalFunctionCallValue evaluates a scalar function call with already-evaluated arguments.
func evalFunctionCallValue(funcName string, evalArgs []interface{}) (interface{}, error) {
	if len(evalArgs) > 0 {
		_, isDec := evalArgs[0].(query.Decimal)
		u, isUnsigned := evalArgs[0].(uint64)
		if isDec || (isUnsigned && u > math.MaxInt64) {
			switch funcName {
			case "ROUND", "TRUNCATE", "TRUNC", "FLOOR", "CEIL", "CEILING", "ABS":
				// Exact for Decimals (catalog_decimal_exact.go) and BIGINT
				// UNSIGNED values (unsignedMath).
				v, _, err := evaluateMathFunctionRaw(funcName, evalArgs)
				return v, err
			}
		}
	}
	if val, handled := evalBooleanTestFunction(funcName, evalArgs); handled {
		return val, nil
	}

	switch funcName {
	case "REGEXP_LIKE":
		return evalRegexpLikeValue(evalArgs)
	case "COALESCE":
		for _, a := range evalArgs {
			if a != nil {
				return a, nil
			}
		}
		return nil, nil
	case "NULLIF":
		// Mirrors the scalarFunctionHandlers NULLIF entry so the value-expression
		// context and the SELECT-list context enforce identical arity and
		// NULL-semantics (a prior split let malformed 1-arg NULLIF succeed here
		// while erroring in the SELECT list).
		if len(evalArgs) != 2 {
			return nil, fmt.Errorf("NULLIF requires 2 arguments")
		}
		if evalArgs[0] == nil || evalArgs[1] == nil {
			return evalArgs[0], nil
		}
		if compareValues(evalArgs[0], evalArgs[1]) == 0 {
			return nil, nil
		}
		return evalArgs[0], nil
	case "IIF":
		if len(evalArgs) == 3 {
			if toBool(evalArgs[0]) {
				return evalArgs[1], nil
			}
			return evalArgs[2], nil
		}
		return nil, nil
	case "ABS":
		if len(evalArgs) == 1 {
			if n, ok := absNumber(evalArgs[0]); ok {
				return n, nil
			}
		}
		return nil, nil
	case "UPPER", "UCASE", "LOWER", "LCASE":
		if len(evalArgs) == 1 && evalArgs[0] != nil {
			if r, ok := binaryStringFunction(funcName, evalArgs); ok {
				return r.val, r.err // a binary string keeps its case (MySQL)
			}
			if funcName == "UPPER" || funcName == "UCASE" {
				return toUpperFast(ValueToStringKey(evalArgs[0])), nil
			}
			return toLowerFast(ValueToStringKey(evalArgs[0])), nil
		}
		return nil, nil
	case "LENGTH":
		if len(evalArgs) == 1 && evalArgs[0] != nil {
			return int64(len(ValueToStringKey(evalArgs[0]))), nil
		}
		return nil, nil
	case "CONCAT":
		var sb strings.Builder
		sb.Grow(len(evalArgs) * 16)
		for _, a := range evalArgs {
			// MySQL: CONCAT returns NULL if any argument is NULL (matches the
			// main eval path and the || operator).
			if a == nil {
				return nil, nil
			}
			sb.WriteString(ValueToStringKey(a))
			if sb.Len() > maxStringResultLen {
				packetOverflow("concat")
				return nil, nil
			}
		}
		return sb.String(), nil
	case "IFNULL":
		if len(evalArgs) >= 2 {
			if evalArgs[0] != nil {
				return evalArgs[0], nil
			}
			return evalArgs[1], nil
		}
		return nil, nil
	case "TRIM":
		if len(evalArgs) >= 1 && evalArgs[0] != nil {
			return strings.Trim(ValueToStringKey(evalArgs[0]), " "), nil
		}
		return nil, nil
	case "LTRIM":
		if len(evalArgs) >= 1 && evalArgs[0] != nil {
			return strings.TrimLeft(ValueToStringKey(evalArgs[0]), " "), nil
		}
		return nil, nil
	case "RTRIM":
		if len(evalArgs) >= 1 && evalArgs[0] != nil {
			return strings.TrimRight(ValueToStringKey(evalArgs[0]), " "), nil
		}
		return nil, nil
	case "SUBSTR", "SUBSTRING":
		if len(evalArgs) < 2 {
			return nil, nil
		}
		if evalArgs[0] == nil || evalArgs[1] == nil {
			return nil, nil
		}
		str := ValueToStringKey(evalArgs[0])
		start, _ := toFloat64(evalArgs[1])
		// Character (rune) based, matching the main eval path — byte slicing split
		// multibyte runes into invalid UTF-8.
		if len(evalArgs) >= 3 && evalArgs[2] != nil {
			length, _ := toFloat64(evalArgs[2])
			return runeSubstr(str, clampSigned(math.Round(start), len(str)), true, clampSigned(math.Round(length), len(str))), nil
		}
		return runeSubstr(str, clampSigned(math.Round(start), len(str)), false, 0), nil
	case "REPLACE":
		if len(evalArgs) < 3 || evalArgs[0] == nil || evalArgs[1] == nil || evalArgs[2] == nil {
			return nil, nil
		}
		str := ValueToStringKey(evalArgs[0])
		old := ValueToStringKey(evalArgs[1])
		if old == "" {
			return str, nil
		}
		newStr := ValueToStringKey(evalArgs[2])
		if replacedLen(str, old, newStr) > maxStringResultLen {
			packetOverflow("replace")
			return nil, nil
		}
		return strings.ReplaceAll(str, old, newStr), nil
	case "INSTR":
		if len(evalArgs) >= 2 && evalArgs[0] != nil && evalArgs[1] != nil {
			str := ValueToStringKey(evalArgs[0])
			substr := ValueToStringKey(evalArgs[1])
			idx := strings.Index(str, substr)
			if idx < 0 {
				return int64(0), nil
			}
			return int64(idx + 1), nil // 1-based
		}
		return nil, nil
	case "ROUND":
		if len(evalArgs) >= 1 && evalArgs[0] != nil {
			if v, done := extremeRoundDigits(evalArgs); done {
				return v, nil
			}
			f, ok := toFloat64(evalArgs[0])
			if !ok {
				return nil, nil
			}
			decimals := 0
			if len(evalArgs) >= 2 {
				d, _ := toFloat64(evalArgs[1])
				decimals = int(d)
			}
			if n, isInt := evalArgs[0].(int64); isInt {
				r, ok := roundInteger(n, decimals)
				if !ok {
					return nil, roundIntegerOverflow(n, decimals)
				}
				return r, nil
			}
			if decimals >= 0 && decimals <= 30 && !math.IsInf(f, 0) && !math.IsNaN(f) {
				if r, err := roundDecimal(f, decimals); err == nil {
					return r, nil
				}
			}
			pow := math.Pow(10, float64(decimals))
			return math.Round(f*pow) / pow, nil
		}
		return nil, nil
	case "FLOOR":
		if len(evalArgs) >= 1 && evalArgs[0] != nil {
			if n, isInt := evalArgs[0].(int64); isInt {
				return n, nil
			}
			if f, ok := toFloat64(evalArgs[0]); ok {
				return math.Floor(f) + 0, nil
			}
		}
		return nil, nil
	case "CEIL", "CEILING":
		if len(evalArgs) >= 1 && evalArgs[0] != nil {
			if n, isInt := evalArgs[0].(int64); isInt {
				return n, nil
			}
			if f, ok := toFloat64(evalArgs[0]); ok {
				return math.Ceil(f) + 0, nil // CEIL(-0.5) is 0, not -0
			}
		}
		return nil, nil
	case "TYPEOF":
		if len(evalArgs) < 1 || evalArgs[0] == nil {
			return "null", nil
		}
		switch evalArgs[0].(type) {
		case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
			return "integer", nil
		case float64:
			f := evalArgs[0].(float64)
			if f == float64(int64(f)) {
				return "integer", nil
			}
			return "real", nil
		case float32:
			f := float64(evalArgs[0].(float32))
			if f == float64(int64(f)) {
				return "integer", nil
			}
			return "real", nil
		case string:
			return "text", nil
		case bool:
			return "integer", nil
		default:
			return "text", nil
		}
	case "MIN":
		if len(evalArgs) >= 2 {
			min := evalArgs[0]
			for _, a := range evalArgs[1:] {
				if a != nil && (min == nil || compareValues(a, min) < 0) {
					min = a
				}
			}
			return min, nil
		}
		if len(evalArgs) == 1 {
			return evalArgs[0], nil
		}
		return nil, nil
	case "MAX":
		if len(evalArgs) >= 2 {
			max := evalArgs[0]
			for _, a := range evalArgs[1:] {
				if a != nil && (max == nil || compareValues(a, max) > 0) {
					max = a
				}
			}
			return max, nil
		}
		if len(evalArgs) == 1 {
			return evalArgs[0], nil
		}
		return nil, nil
	case "REVERSE":
		if len(evalArgs) >= 1 && evalArgs[0] != nil {
			str := ValueToStringKey(evalArgs[0])
			runes := []rune(str)
			for i, j := 0, len(runes)-1; i < j; i, j = i+1, j-1 {
				runes[i], runes[j] = runes[j], runes[i]
			}
			return string(runes), nil
		}
		return nil, nil
	case "REPEAT":
		if len(evalArgs) >= 2 && evalArgs[0] != nil && evalArgs[1] != nil {
			str := ValueToStringKey(evalArgs[0])
			maxCount := maxStringResultLen
			if len(str) > 0 {
				maxCount = maxStringResultLen / len(str)
			}
			n, err := boundedStringSizeArg(evalArgs[1], "REPEAT", maxCount)
			if err != nil {
				packetOverflow("repeat")
				return nil, nil // past max_allowed_packet: NULL, as in MySQL
			}
			if n <= 0 {
				return "", nil
			}
			return strings.Repeat(str, n), nil
		}
		return nil, nil
	default:
		// Fall through to the shared math dispatch so functions like
		// MOD, POWER, SQRT, FLOOR, CEIL work in value-expression context too.
		if val, handled, err := evaluateMathFunction(funcName, evalArgs); handled {
			return val, err
		}
		// Context-free scalar functions (CURRENT_TIMESTAMP, NOW, ...) work
		// in value expressions such as column defaults too.
		if h, ok := scalarFunctionHandlers[funcName]; ok {
			v, err := h(evalArgs)
			if err == nil {
				noteTemporalArgument(funcName, evalArgs, v)
			}
			return v, err
		}
		// Everything else a query evaluates without a row: string and
		// JSON functions, so DEFAULT (JSON_ARRAY()) and similar
		// expression defaults work (they failed with "unsupported
		// function in value expression").
		if val, err := (&EvalContext{}).EvalFunctionCall(funcName, evalArgs, false); err == nil {
			return val, nil
		}
		return nil, fmt.Errorf("unsupported function in value expression: %s", funcName)
	}
}

func evaluateWhere(c *Catalog, row []interface{}, columns []ColumnDef, where query.Expression, args []interface{}) (bool, error) {
	if where == nil {
		return true, nil
	}

	// Evaluate the expression
	ctx := NewEvalContext(c, row, columns, args)
	if x, changed, err := query.ChosenHexCondition(ctx, where); err != nil {
		return false, err
	} else if changed {
		where = x // WHERE IF(0, 'x', 0x41): the chosen literal's number
	}
	result, err := ctx.evaluate(where)
	if err != nil {
		return false, err
	}
	if t, ok := query.JSONConditionValue(where, result); ok {
		return t != 0, nil // WHERE j->'$.k': true unless the number 0
	}
	if h, ok := query.IsHexLiteral(where); ok {
		result = h.HexNumber() // WHERE 0x41: the literal's number
	}
	if col := whereColumnRef(where, columns); col != nil && strings.EqualFold(col.Type, "JSON") {
		if t, ok := query.JSONDocumentConditionValue(result); ok {
			return t != 0, nil // WHERE j: a JSON document is true unless the number 0
		}
	}
	if result != nil && query.JSONChoice(ctx, where) {
		if t, ok := query.JSONDocumentConditionValue(result); ok {
			return t != 0, nil // WHERE COALESCE(j, NULL): its JSON document
		}
	}

	// Convert result to boolean
	// Note: result can be nil for IS NULL expressions - this is handled below

	switch v := result.(type) {
	case bool:
		return v, nil
	case nil:
		// For IS NULL expressions, nil result means the value is null
		// but we need to check if this was from an IS NULL expression
		// If the where expression is IsNullExpr, nil result should be treated as false
		// because evaluateIsNull returns a bool, not nil
		return false, nil
	case int, int64, float64:
		// Non-zero numbers are truthy
		switch n := v.(type) {
		case int:
			return n != 0, nil
		case int64:
			return n != 0, nil
		case float64:
			return n != 0, nil
		}
	case string, *string, StringBox, []byte:
		if n, ok := ctx.TemporalNumber(where, v); ok {
			return toBool(n), nil // WHERE time_col: the time's number ('00:00:05' is 5)
		}
		if n, ok := ctx.EnumOrdinal(where, v); ok {
			return toBool(n), nil // WHERE enum_col: its position
		}
		return toBool(v), nil // by the leading number, as MySQL (stringTruthy)
	case uint64, query.Decimal, int32, float32:
		// An exact DECIMAL (20240131000000 / 1.50) or a BIGINT UNSIGNED
		// past BIGINT is true when non-zero; it read as false.
		return toBool(v), nil
	}

	return false, nil
}

func isIntegerType(v interface{}) bool {
	switch val := v.(type) {
	case int:
		return true
	case int64:
		return true
	case float64:
		// JSON numbers are decoded as float64, check if it's a whole number
		return val == float64(int64(val)) && val >= -1e15 && val <= 1e15
	}
	return false
}

func addValues(a, b interface{}) (interface{}, error) {
	// Text read as a number makes the arithmetic DOUBLE in MySQL: no
	// exact BIGINT (UNSIGNED) result, so no 1690 when it passes BIGINT.
	text := arithmeticText(a) || arithmeticText(b)
	a, b = arithmeticOperand(a), arithmeticOperand(b)
	if r, ok, err := unsignedArithmetic(a, b, '+'); ok && !text {
		return r, err
	}
	if r, ok := decimalArithmetic(a, b, '+'); ok && !text {
		return r, nil
	}
	// Integer operands are added in the int64 domain to avoid float64 precision
	// loss above 2^53 (mirrors the parallel evalBinaryExprValue path). On int64
	// overflow fall back to float64 rather than wrapping (same contract as
	// sumAccumulator): MaxInt64 + 1 must not silently become MinInt64.
	if ai, aok := wholeInt64(a); aok {
		if bi, bok := wholeInt64(b); bok {
			if s, ok := int64AddChecked(ai, bi); ok {
				return s, nil
			}
			if err := bigintOverflow(a, b, "+"); err != nil && !text {
				return nil, err
			}
			return float64(ai) + float64(bi), nil
		}
	}
	aNum, aOk := toFloat64(a)
	bNum, bOk := toFloat64(b)
	if !aOk || !bOk {
		return nil, fmt.Errorf("cannot add non-numeric values")
	}
	if text {
		return aNum + bNum, nil // DOUBLE: '0.1' + 0.2 is 0.30000000000000004, as in MySQL
	}
	return decimalResult(aNum+bNum, a, b, '+'), nil
}

// bigintOverflow is MySQL's error 1690 for integer arithmetic whose result
// does not fit BIGINT; it used to become an inexact float64. Whole float64
// operands (DOUBLE values) keep the float result.
// arithmeticText reports a text operand of arithmetic (a string column
// or literal, read by its leading number).
func arithmeticText(v interface{}) bool {
	switch v.(type) {
	case string, StringBox, []byte:
		return true
	}
	return false
}

func bigintOverflow(a, b interface{}, op string) error {
	if !isExactInteger(a) || !isExactInteger(b) {
		return nil
	}
	return fmt.Errorf("BIGINT value is out of range in '(%s %s %s)'", mysqlNegatedText(ValueToStringKey(a)), op, mysqlNegatedText(ValueToStringKey(b)))
}

// doubleArithmeticRangeError is MySQL's 1690 for + - * / whose DOUBLE
// result overflows, naming the operation as MySQL does:
// DOUBLE value is out of range in '(1e308 * 10)'.
func doubleArithmeticRangeError(a, b interface{}, op query.TokenType) error {
	text := func(v interface{}) string {
		if f, ok := v.(float64); ok {
			return mysqlNegatedText(query.MySQLDoubleText(f))
		}
		return mysqlNegatedText(ValueToStringKey(v))
	}
	sym := map[query.TokenType]string{query.TokenPlus: "+", query.TokenMinus: "-", query.TokenStar: "*", query.TokenSlash: "/"}[op]
	return fmt.Errorf("DOUBLE value is out of range in '(%s %s %s)'", text(a), sym, text(b))
}

// mysqlNegatedText writes a negative number as MySQL prints a negated
// literal in error messages: -1 is -(1).
func mysqlNegatedText(s string) string {
	if strings.HasPrefix(s, "-") {
		return "-(" + s[1:] + ")"
	}
	return s
}

func isExactInteger(v interface{}) bool {
	switch v.(type) {
	case int, int8, int16, int32, int64, uint8, uint16, uint32:
		return true
	}
	return false
}

// int64AddChecked returns ai+bi and true, or false when the true sum is not
// representable as int64. Signed overflow happens only when both operands share
// a sign and the wrapped result's sign disagrees: two non-negative operands
// summing to a negative, or two negative operands summing to a non-negative.
func int64AddChecked(ai, bi int64) (int64, bool) {
	sum := ai + bi
	if (ai >= 0 && bi >= 0 && sum < 0) || (ai < 0 && bi < 0 && sum >= 0) {
		return 0, false
	}
	return sum, true
}

func subtractValues(a, b interface{}) (interface{}, error) {
	// Text read as a number makes the arithmetic DOUBLE in MySQL: no
	// exact BIGINT (UNSIGNED) result, so no 1690 when it passes BIGINT.
	text := arithmeticText(a) || arithmeticText(b)
	a, b = arithmeticOperand(a), arithmeticOperand(b)
	if r, ok, err := unsignedArithmetic(a, b, '-'); ok && !text {
		return r, err
	}
	if r, ok := decimalArithmetic(a, b, '-'); ok && !text {
		return r, nil
	}
	if ai, aok := wholeInt64(a); aok {
		if bi, bok := wholeInt64(b); bok {
			if d, ok := int64SubChecked(ai, bi); ok {
				return d, nil
			}
			if err := bigintOverflow(a, b, "-"); err != nil && !text {
				return nil, err
			}
			return float64(ai) - float64(bi), nil
		}
	}
	aNum, aOk := toFloat64(a)
	bNum, bOk := toFloat64(b)
	if !aOk || !bOk {
		return nil, fmt.Errorf("cannot subtract non-numeric values")
	}
	if text {
		return aNum - bNum, nil // DOUBLE: '0.1' + 0.2 is 0.30000000000000004, as in MySQL
	}
	return decimalResult(aNum-bNum, a, b, '-'), nil
}

// int64SubChecked returns ai-bi and true, or false when the true difference is
// not representable as int64. Overflow requires opposite-sign operands whose
// wrapped result's sign disagrees with the minuend: a non-negative minuend
// minus a negative subtrahend cannot go negative, and a negative minuend minus
// a non-negative subtrahend cannot go non-negative.
func int64SubChecked(ai, bi int64) (int64, bool) {
	d := ai - bi
	if (ai >= 0 && bi < 0 && d < 0) || (ai < 0 && bi >= 0 && d >= 0) {
		return 0, false
	}
	return d, true
}

// int64Abs returns |v| as uint64 without overflowing for MinInt64.
func int64Abs(v int64) uint64 {
	if v < 0 {
		// The `v+1` form is deliberate: `-v` overflows for MinInt64, so the
		// negation is applied to v+1 (which is in [MinInt64+1, 0]) and 1 is
		// added back. Reached only when v < 0, so -(v+1) is in [0, MaxInt64]
		// and the uint64 conversion is value-preserving.
		return uint64(-(v + 1)) + 1 // #nosec G115 -- guarded by the branch above
	}
	return uint64(v)
}

// int64MulChecked returns ai*bi and true, or false when the true product is not
// representable as int64. The magnitudes are multiplied in 128 bits (a
// division-based check is unusable because MinInt64 / -1 is itself an overflow
// trap in Go). Only a magnitude of exactly 2^63 is representable, and only as
// the negative value MinInt64.
func int64MulChecked(ai, bi int64) (int64, bool) {
	hi, lo := bits.Mul64(int64Abs(ai), int64Abs(bi))
	const limit = uint64(1) << 63 // |MinInt64|
	if hi != 0 || lo > limit {
		return 0, false
	}
	negative := (ai < 0) != (bi < 0)
	if lo == limit {
		if !negative {
			return 0, false // +2^63 is not representable
		}
		return math.MinInt64, true
	}
	// Guarded immediately above: `hi != 0 || lo > limit` returns false, and
	// the `lo == limit` case returns early, so here lo < 2^63 and the
	// narrowing is value-preserving.
	product := int64(lo) // #nosec G115 -- guarded by the check above
	if negative {
		product = -product
	}
	return product, true
}

func multiplyValues(a, b interface{}) (interface{}, error) {
	// Text read as a number makes the arithmetic DOUBLE in MySQL: no
	// exact BIGINT (UNSIGNED) result, so no 1690 when it passes BIGINT.
	text := arithmeticText(a) || arithmeticText(b)
	a, b = arithmeticOperand(a), arithmeticOperand(b)
	if r, ok, err := unsignedArithmetic(a, b, '*'); ok && !text {
		return r, err
	}
	if r, ok := decimalArithmetic(a, b, '*'); ok && !text {
		return r, nil
	}
	if ai, aok := wholeInt64(a); aok {
		if bi, bok := wholeInt64(b); bok {
			if p, ok := int64MulChecked(ai, bi); ok {
				if p == 0 && text {
					// A DOUBLE: 'a' * -1 is -0, as in MySQL.
					af, _ := toFloat64(a)
					bf, _ := toFloat64(b)
					return af * bf, nil
				}
				return p, nil
			}
			if err := bigintOverflow(a, b, "*"); err != nil && !text {
				return nil, err
			}
			return float64(ai) * float64(bi), nil
		}
	}
	aNum, aOk := toFloat64(a)
	bNum, bOk := toFloat64(b)
	if !aOk || !bOk {
		return nil, fmt.Errorf("cannot multiply non-numeric values")
	}
	if text {
		return aNum * bNum, nil // DOUBLE: '0.1' + 0.2 is 0.30000000000000004, as in MySQL
	}
	return decimalResult(aNum*bNum, a, b, '*'), nil
}

func divideValues(a, b interface{}) (interface{}, error) {
	text := arithmeticText(a) || arithmeticText(b)
	a, b = arithmeticOperand(a), arithmeticOperand(b)
	aNum, aOk := toFloat64(a)
	bNum, bOk := toFloat64(b)
	if !aOk || !bOk {
		return nil, fmt.Errorf("cannot divide non-numeric values")
	}
	if bNum == 0 {
		return divisionByZero()
	}
	if text {
		// A text operand makes the division DOUBLE, as for + - * %:
		// ' 5 ' / -9223372036854775808 is -5.421010862427522e-19 (the
		// exact DECIMAL quotient at scale 4 was 0).
		return aNum / bNum, nil
	}
	if r, ok := decimalArithmetic(a, b, '/'); ok {
		return r, nil
	}
	if r, ok := bigIntegerQuotient(a, b, aNum, bNum); ok {
		return r, nil
	}
	return aNum / bNum, nil
}

// bigIntegerQuotient divides two integers exactly when one is past 2^53,
// where a float64 loses digits: MySQL's integer division result is a
// DECIMAL with scale 4 (9007199254740993 / 1 is 9007199254740993.0000).
func bigIntegerQuotient(a, b interface{}, af, bf float64) (interface{}, bool) {
	if math.Abs(af) < 1<<53 && math.Abs(bf) < 1<<53 {
		return nil, false
	}
	ra, ok := integerRat(a)
	if !ok {
		return nil, false
	}
	rb, ok := integerRat(b)
	if !ok || rb.Sign() == 0 {
		return nil, false
	}
	return query.ExactFraction(query.RoundRat(new(big.Rat).Quo(ra, rb), 4)), true
}

// integerRat is an int64 or uint64 as a big.Rat.
func integerRat(v interface{}) (*big.Rat, bool) {
	switch x := v.(type) {
	case int64:
		return new(big.Rat).SetInt64(x), true
	case int:
		return new(big.Rat).SetInt64(int64(x)), true
	case uint64:
		return new(big.Rat).SetInt(new(big.Int).SetUint64(x)), true
	}
	return nil, false
}

func moduloValues(a, b interface{}) (interface{}, error) {
	text := arithmeticText(a) || arithmeticText(b)
	a, b = arithmeticOperand(a), arithmeticOperand(b)
	aNum, aOk := toFloat64(a)
	bNum, bOk := toFloat64(b)
	if !aOk || !bOk {
		return nil, fmt.Errorf("cannot compute modulo of non-numeric values")
	}
	if bNum == 0 {
		return divisionByZero()
	}
	if text {
		// A text operand makes it DOUBLE, as for + - *: ' 5 ' % 3.14159
		// is fmod's 1.8584100000000001 (the exact DECIMAL remainder was
		// 1.85841).
		return math.Mod(aNum, bNum), nil
	}
	if r, ok := decimalArithmetic(a, b, '%'); ok {
		return r, nil
	}
	// A uint64 past BIGINT: an exact remainder, with the dividend's sign
	// (18446744073709551615 % 10 is 5; through float64 it was 6).
	if _, au := a.(uint64); au || isUint64(b) {
		if ra, ok := integerRat(a); ok {
			if rb, ok := integerRat(b); ok && rb.Sign() != 0 {
				r := new(big.Int).Rem(ra.Num(), rb.Num())
				if r.IsInt64() {
					return r.Int64(), nil
				}
				return r.Uint64(), nil
			}
		}
		// With a DECIMAL divisor the remainder is exact too:
		// 18446744073709551615 % -0.75 is 0.00 (float64 gave 0.25).
		if ra, ok := exactRat(a); ok {
			if rb, ok := exactRat(b); ok && rb.Sign() != 0 {
				q := new(big.Rat).Quo(ra, rb)
				trunc := new(big.Rat).SetInt(new(big.Int).Quo(q.Num(), q.Denom()))
				rem := new(big.Rat).Sub(ra, new(big.Rat).Mul(trunc, rb))
				return query.DecimalFromRat(rem), nil
			}
		}
	}
	// Use integer modulo directly (no float64 round-trip) when both are ints.
	if ai, aok := wholeInt64(a); aok {
		if bi, bok := wholeInt64(b); bok {
			if bi == 0 {
				return divisionByZero()
			}
			return ai % bi, nil
		}
	}
	// DECIMAL operands: the remainder is exact to their larger scale
	// (10.99 % 1 is 0.99, not 0.9900000000000002).
	if r, ok := decimalModulo(a, b, aNum, bNum); ok {
		return r, nil
	}
	return math.Mod(aNum, bNum), nil
}

func concatValues(a, b interface{}) string {
	return ValueToStringKey(a) + ValueToStringKey(b)
}

// matchLikeRunes is LIKE with escape character esc (0: none); esc may be
// any character, 'й' as well as '\\'.
func matchLikeRunes(s, pattern string, esc rune) bool {
	sr := []rune(s)
	pr := []rune(pattern)

	sIdx, pIdx := 0, 0
	starPIdx, starSIdx := -1, 0 // position after last '%' / string resume point

	for sIdx < len(sr) {
		if pIdx < len(pr) {
			c := pr[pIdx]
			switch {
			case esc != 0 && c == esc && pIdx+1 < len(pr):
				// Escaped character: match the next pattern rune literally.
				if sr[sIdx] == pr[pIdx+1] {
					sIdx++
					pIdx += 2
					continue
				}
			case c == '%':
				starPIdx = pIdx
				starSIdx = sIdx
				pIdx++
				continue
			case c == '_' || c == sr[sIdx]:
				sIdx++
				pIdx++
				continue
			}
		}
		// Mismatch: backtrack to the last '%', consuming one more rune.
		if starPIdx < 0 {
			return false
		}
		starSIdx++
		sIdx = starSIdx
		pIdx = starPIdx + 1
	}

	// Input consumed: any remaining pattern must be all '%'.
	for pIdx < len(pr) && pr[pIdx] == '%' {
		pIdx++
	}
	return pIdx == len(pr)
}

func castTypeToString(t query.TokenType) string {
	switch t {
	case query.TokenInteger:
		return "INTEGER"
	case query.TokenReal:
		return "REAL"
	case query.TokenText:
		return "TEXT"
	case query.TokenBoolean:
		return "BOOLEAN"
	default:
		return "TEXT"
	}
}

// negateNumber returns -v keeping integers in int64 (through float64 they
// lose precision above 2^53). -MinInt64 does not fit and becomes a
// float64, like other integer overflow; it used to wrap to MinInt64.
func negateNumber(v interface{}) (interface{}, bool) {
	switch x := v.(type) {
	case query.Decimal:
		return query.ExactFraction(new(big.Rat).Neg(x.Rat())), true
	case int64:
		if x == math.MinInt64 {
			return -float64(x), true
		}
		return -x, true
	case int:
		if x == math.MinInt {
			return -float64(x), true
		}
		return -x, true
	case float64:
		return -x, true
	case bool: // -FALSE is 0, not the float -0
		if x {
			return int64(-1), true
		}
		return int64(0), true
	}
	if isIntegerType(v) {
		if n, ok := toInt64(v); ok {
			return negateNumber(n)
		}
	}
	if f, ok := toFloat64(v); ok {
		return -f, true
	}
	return nil, false
}

// absNumber returns |v|, keeping integers in int64 like negateNumber.
func absNumber(v interface{}) (interface{}, bool) {
	if d, isDec := v.(query.Decimal); isDec {
		return query.ExactFraction(new(big.Rat).Abs(d.Rat())), true
	}
	if f, isFloat := v.(float64); isFloat {
		return math.Abs(f), true
	}
	if f, ok := toFloat64(v); !ok {
		return nil, false
	} else if f >= 0 {
		if isIntegerType(v) {
			if n, ok := toInt64(v); ok {
				return n, true
			}
		}
		return f, true
	}
	return negateNumber(v)
}

// isStringValue reports whether v is a character string (or scanned
// text), as opposed to a number, boolean or time.
func isStringValue(v interface{}) bool {
	switch v.(type) {
	case string, StringBox, *string, []byte:
		return true
	}
	return false
}

// whereColumnRef is the column a bare column reference used as a whole
// WHERE names, or nil.
func whereColumnRef(where query.Expression, columns []ColumnDef) *ColumnDef {
	var table, name string
	switch x := where.(type) {
	case *query.Identifier:
		name = x.Name
	case *query.QualifiedIdentifier:
		table, name = x.Table, x.Column
	default:
		return nil
	}
	for i := range columns {
		c := &columns[i]
		if strings.EqualFold(c.Name, name) && (table == "" || c.sourceTbl == "" || strings.EqualFold(c.sourceTbl, table)) {
			return c
		}
	}
	return nil
}

// roundInteger is ROUND(n, d) of an integer, computed exactly (half away
// from zero): MySQL keeps it an integer, so ROUND(9223372036854775807) is
// that value and ROUND(-2, -1) is 0, not -0. ok is false when the result
// does not fit a BIGINT.
func roundInteger(n int64, d int) (int64, bool) {
	if d >= 0 {
		return n, true
	}
	if d <= -20 {
		return 0, true
	}
	if d == -19 {
		// 10^19 is past BIGINT: values from 5 * 10^18 round to it
		// (ROUND(9223372036854775807, -19) is 1690 in MySQL).
		if n >= 5e18 || n <= -5e18 {
			return 0, false
		}
		return 0, true
	}
	pow := int64(1)
	for i := 0; i < -d; i++ {
		pow *= 10
	}
	q, r := n/pow, n%pow
	if r < 0 {
		r = -r
	}
	if r >= pow-r { // r >= pow/2 without overflow
		if n < 0 {
			q--
		} else {
			q++
		}
	}
	if q > math.MaxInt64/pow || q < math.MinInt64/pow {
		return 0, false
	}
	return q * pow, true
}

// roundIntegerOverflow is MySQL's 1690 for ROUND of a BIGINT whose
// result does not fit one: ROUND(9223372036854775806, -1) (it was a
// DOUBLE, 9.223372036854776e18).
func roundIntegerOverflow(n int64, d int) error {
	return fmt.Errorf("BIGINT value is out of range in 'round(%s,-(%d))'", mysqlNegatedText(ValueToStringKey(n)), -d)
}

// extremeRoundDigits answers ROUND/TRUNCATE(x, d) for a NULL d (NULL) and
// for digit counts past any double's precision, as MySQL does: d above 30
// leaves x as it is, d below -308 gives 0 (huge counts overflowed int and
// came out as NULL or x). done is false for every other d.
func extremeRoundDigits(args []interface{}) (interface{}, bool) {
	if len(args) < 2 {
		return nil, false
	}
	if args[1] == nil {
		return nil, true
	}
	d, ok := toFloat64(arithmeticOperand(args[1]))
	if !ok {
		return nil, false
	}
	switch {
	case d > 30:
		v := arithmeticOperand(args[0])
		if isNumberValue(v) {
			return v, true
		}
		return nil, false
	case d < -308:
		if _, isInt := args[0].(int64); isInt {
			return int64(0), true
		}
		return float64(0), true
	}
	return nil, false
}

func isUint64(v interface{}) bool {
	_, ok := v.(uint64)
	return ok
}

// MySQL's RADIANS and DEGREES multiply by M_PI/180 and 180/M_PI computed
// in double precision (Item_func_units); x * Pi / 180 differs in the last
// bit (RADIANS(3.14159) was 0.05483108924772865 for 0.05483108924772866).
var (
	piDouble         = math.Pi
	radiansPerDegree = piDouble / 180.0
	degreesPerRadian = 180.0 / piDouble
)
