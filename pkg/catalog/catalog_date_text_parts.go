package catalog

import (
	"strconv"
	"strings"
	"time"
)

// strToDatetimeParts reads a date-time text's parts as MySQL's
// str_to_datetime does (sql-common/my_time.cc) for the forms the layouts
// of parseFlexibleTimeAny and parseZeroDate miss:
//
//   - leading digits followed by '.' are its "internal format": fixed
//     two-digit fields (a four-digit year when the digits number 4, 8 or
//     14 and more), a two-digit year mapped to 1970-2069, so '1.2.3' is
//     2001-02-03 and '123.1.1' 2012-03-01 01:00:00;
//   - other punctuation delimits fields of any width, and the year is read
//     as written unless it has two digits: '1-2-3' is 0001-02-03 and
//     '123/1/1' 0123-01-01.
//
// A space is allowed only after the day; the text must be read whole.
// Zero months and days are kept ('1.0000' is 2001-00-00). fields is the
// number of parts read (3 for a date alone).
func strToDatetimeParts(s string) (zeroDate, int, bool) {
	isDigit := func(c byte) bool { return c >= '0' && c <= '9' }
	isPunct := func(c byte) bool {
		return c >= '!' && c <= '/' || c >= ':' && c <= '@' || c >= '[' && c <= '`' || c >= '{' && c <= '~'
	}
	isSpace := func(c byte) bool { return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\v' || c == '\f' }
	digits := 0
	for digits < len(s) && isDigit(s[digits]) {
		digits++
	}
	if digits == 0 || digits == len(s) {
		return zeroDate{}, 0, false // digits alone are digitTextTime's
	}
	internal := s[digits] == '.'
	yearLen, fieldLen := 0, 0
	if internal {
		yearLen = 2
		if digits == 4 || digits == 8 || digits >= 14 {
			yearLen = 4
		}
		fieldLen = yearLen
	}
	var date [7]int
	var dateLen [7]int
	fracText := ""
	pos, n := 0, 0
	notZero := false
	for n < 7 && pos < len(s) && isDigit(s[pos]) {
		start := pos
		val := int(s[pos] - '0')
		pos++
		untilDelim := !internal && n != 6
		left := fieldLen
		for pos < len(s) && isDigit(s[pos]) {
			if !untilDelim {
				if left--; left <= 0 {
					break
				}
			}
			val = val*10 + int(s[pos]-'0')
			pos++
			if val > 999999 {
				return zeroDate{}, 0, false
			}
		}
		date[n], dateLen[n] = val, pos-start
		if n == 6 {
			fracText = s[start:pos]
		}
		notZero = notZero || val != 0
		field := n
		n++
		fieldLen = 2
		if pos == len(s) {
			break
		}
		if field == 2 && s[pos] == 'T' {
			pos++
			continue
		}
		if field == 5 && s[pos] == '.' {
			pos++
			fieldLen = 6
			continue
		}
		for pos < len(s) && (isPunct(s[pos]) || isSpace(s[pos])) {
			if isSpace(s[pos]) && field != 2 && field != 6 {
				return zeroDate{}, 0, false
			}
			pos++
		}
	}
	if pos != len(s) || n < 3 {
		return zeroDate{}, 0, false
	}
	if !internal {
		yearLen = dateLen[0]
	}
	year := date[0]
	if yearLen == 2 && notZero {
		if year < 70 {
			year += 2000
		} else {
			year += 1900
		}
	}
	if year > 9999 || date[1] > 12 || date[2] > 31 || date[3] > 23 || date[4] > 59 || date[5] > 59 {
		return zeroDate{}, 0, false
	}
	return zeroDate{year: year, month: date[1], day: date[2], hour: date[3], minute: date[4], second: date[5], frac: fracText}, n, true
}

// strToDatetimeFallback is strToDatetimeParts for the forms the layouts
// miss (the internal format, a one- or three-digit year), as a date-time
// without zero parts.
func strToDatetimeFallback(s string) (time.Time, bool) {
	digits := 0
	for digits < len(s) && s[digits] >= '0' && s[digits] <= '9' {
		digits++
	}
	if digits == 0 || digits == len(s) || (s[digits] != '.' && digits != 1 && digits != 3) {
		return time.Time{}, false
	}
	if strings.Trim(s[digits+1:], "0123456789") == "" {
		// A number's text ('20240101.5'): fractionalDateNumber reads it,
		// as MySQL reads the number 20240101.5.
		return time.Time{}, false
	}
	z, _, ok := strToDatetimeParts(s)
	if !ok || z.month == 0 || z.day == 0 {
		return time.Time{}, false
	}
	ns := 0
	if z.frac != "" {
		ns, _ = strconv.Atoi((z.frac + "000000000")[:9])
	}
	t := time.Date(z.year, time.Month(z.month), z.day, z.hour, z.minute, z.second, ns, time.UTC)
	if t.Day() != z.day {
		return time.Time{}, false // 1-02-30
	}
	return t, true
}
