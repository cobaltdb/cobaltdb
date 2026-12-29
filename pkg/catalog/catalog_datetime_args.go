package catalog

import (
	"fmt"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// truncatedDatetimeRe is the date-time a function argument starts with
// when junk follows it: MySQL reads the parts before the junk ('2024-01-01x'
// and '2024-01-01 12:3x' are dates, with a 1292 truncation warning), while
// compact digits followed by junk ('20240101x') are no date.
var truncatedDatetimeRe = regexp.MustCompile(`^(\d{2}|\d{4})[^\d\s](\d{1,2})[^\d\s](\d{1,2})(?:[ T]+(\d{1,2})(?:[^\d\s](\d{1,2})(?:[^\d\s](\d{1,2})(\.\d{1,9})?)?)?)?`)

// parseTruncatedDatetime reads the delimited date-time at the start of s
// when what follows it does not continue a number.
func parseTruncatedDatetime(s string) (time.Time, bool) {
	m := truncatedDatetimeRe.FindStringSubmatchIndex(s)
	if m == nil || (m[1] < len(s) && s[m[1]] >= '0' && s[m[1]] <= '9') {
		return time.Time{}, false
	}
	part := func(i int) int {
		if m[2*i] < 0 {
			return 0
		}
		n, _ := strconv.Atoi(s[m[2*i]:m[2*i+1]])
		return n
	}
	y := part(1)
	if m[3]-m[2] == 2 {
		y = twoDigitYear(y)
	}
	mo, d, h, mi, sec := part(2), part(3), part(4), part(5), part(6)
	ns := 0
	if m[14] >= 0 {
		ns, _ = strconv.Atoi((s[m[14]+1:m[15]] + "000000000")[:9])
	}
	if mo < 1 || mo > 12 || d < 1 || h > 23 || mi > 59 || sec > 59 {
		return time.Time{}, false
	}
	t := time.Date(y, time.Month(mo), d, h, mi, sec, ns, time.UTC)
	if t.Day() != d {
		return time.Time{}, false // 2024-02-30x
	}
	return t, true
}

// datetimeFractionRe finds the fractional digits of the date-time a text
// starts with.
var datetimeFractionRe = regexp.MustCompile(`^\s*(?:\d{2}|\d{4})[^\d\s]\d{1,2}[^\d\s]\d{1,2}[ T]+\d{1,2}[^\d\s]\d{1,2}[^\d\s]\d{1,2}\.(\d*)`)

// UnixTimestampScale is the number of decimals MySQL gives
// UNIX_TIMESTAMP of the constant text s: the fractional digits of the
// date-time it starts with (at most 6), or 6 when it is no date-time
// (UNIX_TIMESTAMP('x') is 0.000000).
func UnixTimestampScale(s string) int {
	if _, ok := parseFlexibleTimeValue(s); !ok {
		if _, zero := parseZeroDate(s); zero {
			return 0
		}
		return 6
	}
	if m := datetimeFractionRe.FindStringSubmatch(s); m != nil {
		return min(len(m[1]), 6)
	}
	return 0
}

// unixTimestamp is UNIX_TIMESTAMP(v): the seconds since the epoch of the
// date-time v names, read in the session's zone, with v's fractional
// digits (rounded to six, as MySQL rounds them; a fraction of more than
// six digits used to drop the whole fraction), 0 before the epoch, past
// the range or when v names no date-time. A number with a fraction is a
// date-time number with fractional seconds (20240101000000.25).
func unixTimestamp(v interface{}) interface{} {
	text := ValueToStringKey(v)
	digits := ""
	var t time.Time
	ok := false
	if _, isText := toString(v); isText {
		t, ok = parseFlexibleTimeValue(v)
		if m := datetimeFractionRe.FindStringSubmatch(text); ok && m != nil {
			digits = m[1]
		}
	} else if i := strings.IndexByte(text, '.'); i > 0 && !strings.ContainsAny(text, "eE") {
		digits = text[i+1:]
		t, ok = mysqlDateNumber(text[:i])
		if n, err := strconv.ParseInt(strings.TrimPrefix(text[:i], "-"), 10, 64); err == nil && n <= 99991231 {
			digits = "" // a date number has no time: 20240101.5 is midnight
		}
	} else {
		t, ok = parseFlexibleTime(text)
	}
	if !ok {
		return int64(0)
	}
	if len(digits) > 6 && t.Nanosecond()%1000 == 0 {
		// The parse rounded the fraction to microseconds, carrying into
		// the second ('... 00:00:00.9999996' is 00:00:01.000000).
		digits = fmt.Sprintf("%06d", t.Nanosecond()/1000)
	}
	t = time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), 0, clockLocation())
	secs := t.Unix()
	if secs < 0 || secs > maxUnixTimestamp {
		return int64(0) // MySQL: 0 before the epoch and past its range
	}
	scale := min(len(digits), 6)
	if scale == 0 {
		return secs
	}
	r, okFrac := new(big.Rat).SetString(strconv.FormatInt(secs, 10) + "." + digits)
	if !okFrac {
		return secs
	}
	out := query.RoundRat(r, scale).FloatString(scale)
	if n, _ := query.SignificantDigits(out); n <= 15 {
		f, _ := strconv.ParseFloat(out, 64)
		return f
	}
	if d, okDec := query.ParseExactDecimal(out); okDec {
		return d
	}
	f, _ := strconv.ParseFloat(out, 64)
	return f
}

// datetimeJunk reports a delimited date-time text that is read up to junk
// (what parseTruncatedDatetime takes: '2024-01-01x', '2024-01-01T10:00:00Z')
// and whether the part read has a time: MySQL warns "Truncated incorrect
// date value" or "... datetime value" for it, and types DATE_ADD's result
// by that part.
func datetimeJunk(s string) (truncated, hasTime bool) {
	t := strings.TrimSpace(s)
	if _, fields, junk, applies := internalFormatParts(t); applies {
		// '0.112x' is 2000-11-02 read up to the x; '2024.01.05.10.30'
		// has no junk.
		return junk && fields >= 3, fields > 3
	}
	m := truncatedDatetimeRe.FindStringSubmatchIndex(t)
	if m == nil || m[1] >= len(t) || timeZoneOffsetRe.MatchString(t[m[1]:]) {
		return false, false // a time zone offset is no junk (MySQL 8.0.19+)
	}
	if _, ok := parseTruncatedDatetime(t); !ok {
		return false, false
	}
	return true, m[8] >= 0
}

// timeZoneOffsetRe is the offset a date-time literal may end with.
var timeZoneOffsetRe = regexp.MustCompile(`^[+-]\d{2}:\d{2}$`)

// UnixTimestampScale is the package function for the query package
// (query.UnixTimestampScaler).
func (ctx *EvalContext) UnixTimestampScale(text string) int { return UnixTimestampScale(text) }
