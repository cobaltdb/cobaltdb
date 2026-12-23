package catalog

import (
	"strconv"
	"strings"
	"time"
)

// parseFlexibleTimeValue is parseFlexibleTime of a function argument v:
// text made of digits is read as MySQL's str_to_datetime reads it
// (digitTextTime: DATE('12121') is 2012-12-01 and DATE('121') NULL),
// while numbers stay date numbers (DATE(121) is 2000-01-21).
func parseFlexibleTimeValue(v interface{}) (time.Time, bool) {
	var s string
	switch x := v.(type) {
	case string:
		s = x
	case StringBox:
		s = x.String()
	case []byte:
		s = string(x)
	default:
		return parseFlexibleTime(ValueToStringKey(v))
	}
	if t, ok, digits := digitTextTime(s); digits {
		return t, ok
	}
	return parseFlexibleTime(s)
}

// digitTextTime reads text of digits (leading spaces allowed, a fraction
// after a point) as a date
// or date-time by str_to_datetime's part widths (temporalFromDigitText):
// the year has four digits when there are 4, 8 or at least 14 digits,
// else two, the other parts two each; fewer than three parts, a zero
// month or day or an impossible date are no date, and digits past the
// seconds are dropped (a function reads the value with a truncation
// warning: DATE('1212121212121') is 2012-12-12). digits is false for
// other text, and for all-zero digits (the zero date has its own
// readers).
func digitTextTime(s string) (t time.Time, ok, digits bool) {
	s = strings.TrimLeft(s, " \t\n\r")
	s, frac, _ := strings.Cut(s, ".")
	if s == "" || strings.Trim(s, "0123456789") != "" || strings.Trim(frac, "0123456789") != "" || strings.Trim(s, "0") == "" {
		return time.Time{}, false, false
	}
	yearLen := 2
	if n := len(s); n == 4 || n == 8 || n >= 14 {
		yearLen = 4
	}
	if max := yearLen + 10; len(s) > max {
		s = s[:max]
	}
	p, valid := temporalFromDigitText(s, "")
	if !valid || p.month < 1 || p.month > 12 || p.day < 1 || p.hour > 23 || p.min > 59 || p.sec > 59 {
		return time.Time{}, false, true
	}
	if p.day > daysInMonth(p.year, p.month) {
		return time.Time{}, false, true
	}
	nanos := 0
	if p.hasTime && frac != "" {
		// '1212121.5': the seconds' fraction (rounded to microseconds).
		if len(frac) > 9 {
			frac = frac[:9]
		}
		n, _ := strconv.Atoi(frac + strings.Repeat("0", 9-len(frac)))
		nanos = (n + 500) / 1000 * 1000
	}
	return time.Date(p.year, time.Month(p.month), p.day, p.hour, p.min, p.sec, nanos, time.UTC), true, true
}
