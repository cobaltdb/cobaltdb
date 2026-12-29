package catalog

import (
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Temporal columns on write. DATE, DATETIME and TIMESTAMP values are read
// the way MySQL reads them (strict mode) and stored in their canonical
// text: a date 'YYYY-MM-DD', a date-time 'YYYY-MM-DD hh:mm:ss[.f]' rounded
// to the column's precision. Accepted forms are MySQL's: any punctuation
// between the parts ('2024/03/15', '2024.03.15'), two-digit years (00-69
// are 20xx), loose one-digit parts, 'T' before the time, digit strings and
// numbers (YYMMDD, YYYYMMDD, YYYYMMDDhhmmss, ...), and a date-time written
// to a DATE loses its time. Anything else, an impossible calendar value
// ('2024-02-30', hour 25, month 0) or a TIMESTAMP outside 1970-01-01
// 00:00:01 .. 2038-01-19 03:14:07 is an error (MySQL's 1292). These used to
// be stored as given, so '2024-02-30' and 20240315 (a number) sat in DATE
// columns. Zero dates ('0000-00-00') stay accepted: MySQL refuses them by
// default, but dumps of databases holding them load with a relaxed
// sql_mode, which the engine does not model.

// temporalKind is the declared temporal type of a column.
type temporalKind uint8

const (
	temporalNone temporalKind = iota
	temporalDate
	temporalDatetime
	temporalTimestamp
)

var delimitedTemporal = regexp.MustCompile(`^(\d{2}|\d{4})[[:punct:]]0*(\d{1,2})[[:punct:]]0*(\d{1,2})` +
	`(?:(?:[ T]|\s+)0*(\d{1,2})[[:punct:]]0*(\d{1,2})(?:[[:punct:]]0*(\d{1,2}))?(?:\.(\d*))?)?$`)

// compactISOTemporal is YYYYMMDDThhmmss[.frac] (or YYMMDD...), the T
// joining date and time digits.
var compactISOTemporal = regexp.MustCompile(`^(\d{6}|\d{8})T(\d{6}(?:\.\d*)?)$`)

// temporalOffset is a time zone offset ending a date-time literal:
// '2024-05-06 07:08:09+02:00'.
var temporalOffset = regexp.MustCompile(`([+-])(\d{2}):(\d{2})$`)

// temporalParts is a value read by parseMySQLTemporal.
type temporalParts struct {
	year, month, day, hour, min, sec int
	frac                             string // fractional-second digits, as written
	hasTime                          bool
}

func (p temporalParts) zero() bool {
	return p.year == 0 && p.month == 0 && p.day == 0
}

// valid reports whether p is a real calendar value (or the zero date).
func (p temporalParts) valid() bool {
	if p.hour > 23 || p.min > 59 || p.sec > 59 {
		return false
	}
	if p.zero() {
		return true
	}
	if p.month < 1 || p.month > 12 || p.day < 1 {
		return false
	}
	return p.day <= daysIn(p.year, time.Month(p.month))
}

// zeroInDate reports whether p is a date with a zero month or day but
// otherwise valid ('2012-00-00', '2012-05-00'), which MySQL stores as
// written when sql_mode lacks NO_ZERO_IN_DATE and strict mode.
func (p temporalParts) zeroInDate() bool {
	if p.zero() || (p.month != 0 && p.day != 0) || p.month > 12 || p.hour > 23 || p.min > 59 || p.sec > 59 {
		return false
	}
	return p.day <= 31 && (p.month == 0 || p.day == 0 || p.day <= daysIn(p.year, time.Month(p.month)))
}

// invalidDay reports a date whose day passes its month's last but not 31
// ('2024-02-31'), which DATE and DATETIME columns store as written under
// sql_mode ALLOW_INVALID_DATES.
func (p temporalParts) invalidDay() bool {
	if !boundSQLModeFlags().AllowInvalidDates || p.month < 1 || p.month > 12 || p.day < 1 || p.day > 31 {
		return false
	}
	return p.hour <= 23 && p.min <= 59 && p.sec <= 59
}

func daysIn(year int, m time.Month) int {
	if year == 0 && m == time.February {
		return 28 // MySQL's year 0 is no leap year
	}
	return time.Date(year, m+1, 0, 0, 0, 0, 0, time.UTC).Day()
}

func twoDigitYear(y int) int {
	if y < 70 {
		return 2000 + y
	}
	return 1900 + y
}

// parseMySQLTemporal reads a date or date-time written as text.
func parseMySQLTemporal(s string) (temporalParts, bool) {
	s = strings.TrimSpace(s)
	if s == "" {
		return temporalParts{}, false
	}
	if m := compactISOTemporal.FindStringSubmatch(s); m != nil {
		s = m[1] + m[2] // 20030102T131415 is 20030102131415
	}
	digits, frac, hasFrac := strings.Cut(s, ".")
	if allDigitsString(digits) && (!hasFrac || allDigitsString(frac) || frac == "") {
		return temporalFromDigits(digits, frac)
	}
	m := delimitedTemporal.FindStringSubmatch(s)
	if m == nil {
		// str_to_datetime's other forms: '1.2.3' is 2001-02-03 (its
		// internal format), '1-2-3' 0001-02-03.
		z, fields, ok := strToDatetimeParts(s)
		if !ok {
			return temporalParts{}, false
		}
		return temporalParts{year: z.year, month: z.month, day: z.day, hour: z.hour, min: z.minute,
			sec: z.second, frac: z.frac, hasTime: fields > 3}, true
	}
	atoi := func(x string) int { n, _ := strconv.Atoi(x); return n }
	p := temporalParts{year: atoi(m[1]), month: atoi(m[2]), day: atoi(m[3])}
	if len(m[1]) == 2 {
		p.year = twoDigitYear(p.year)
	}
	if m[4] != "" {
		p.hasTime = true
		p.hour, p.min, p.sec, p.frac = atoi(m[4]), atoi(m[5]), atoi(m[6]), m[7]
	}
	return p, true
}

// temporalFromDigits reads a digit string as MySQL does: YYMMDD,
// YYYYMMDD, YYMMDDhhmmss or YYYYMMDDhhmmss (shorter forms are padded on
// the left, as numbers are), with optional fraction digits.
func temporalFromDigits(digits, frac string) (temporalParts, bool) {
	n, err := strconv.ParseInt(digits, 10, 64)
	if err != nil {
		return temporalParts{}, false
	}
	if n == 0 {
		return temporalParts{}, true // the zero date
	}
	t, ok := mysqlDateNumber(strconv.FormatInt(n, 10))
	if !ok {
		return temporalParts{}, false
	}
	p := temporalParts{year: t.Year(), month: int(t.Month()), day: t.Day(),
		hour: t.Hour(), min: t.Minute(), sec: t.Second(), frac: frac}
	p.hasTime = len(digits) > 8
	return p, true
}

// temporalFromDigitText reads text made of digits as MySQL's
// str_to_datetime does, which differs from a number's reading: the year
// has four digits when there are 4, 8 or at least 14 digits, else two,
// and the other parts two digits each from the left, the last one
// possibly shorter; fewer than three parts are no date ('121' and '1212'
// are invalid, '12121' is 2012-12-01, '1212121' 2012-12-12 01:00:00,
// where the numbers 121 and 1212 are 2000-01-21 and 2000-12-12).
func temporalFromDigitText(digits, frac string) (temporalParts, bool) {
	yearLen := 2
	if n := len(digits); n == 4 || n == 8 || n >= 14 {
		yearLen = 4
	}
	var vals []int
	rest := digits
	for len(vals) < 6 && rest != "" {
		width := 2
		if len(vals) == 0 {
			width = yearLen
		}
		if width > len(rest) {
			width = len(rest)
		}
		n, _ := strconv.Atoi(rest[:width])
		vals = append(vals, n)
		rest = rest[width:]
	}
	if rest != "" {
		return temporalParts{}, false // '202402291230451'
	}
	if len(vals) < 3 {
		return temporalParts{}, false
	}
	for len(vals) < 6 {
		vals = append(vals, 0)
	}
	p := temporalParts{year: vals[0], month: vals[1], day: vals[2], hour: vals[3], min: vals[4], sec: vals[5], frac: frac}
	p.hasTime = len(digits) > yearLen+4
	if yearLen == 2 && (p.year != 0 || p.month != 0 || p.day != 0 || p.hour != 0 || p.min != 0 || p.sec != 0) {
		p.year = twoDigitYear(p.year)
	}
	return p, true
}

// normalizeTemporalValue returns the text to store for v in a column of
// kind k with fsp fractional digits, or an error naming the value.
func normalizeTemporalValue(v interface{}, k temporalKind, fsp int) (interface{}, error) {
	if str, ok := v.(string); ok && canonicalTemporalWrite(str, k, fsp) {
		return str, nil // already in the stored form (every write of a DATETIME column checks it)
	}
	var text string
	switch x := v.(type) {
	case string:
		text = x
	case int64:
		text = strconv.FormatInt(x, 10)
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return nil, incorrectTemporal(k, fmt.Sprint(x))
		}
		text = strconv.FormatFloat(x, 'f', -1, 64)
	case time.Time:
		text = x.Format("2006-01-02 15:04:05.999999999")
	case uint64:
		// Numbers past BIGINT, booleans and exact decimals are date
		// numbers too (and no date: 1292); they were stored as given.
		text = strconv.FormatUint(x, 10)
	case bool:
		text = "0"
		if x {
			text = "1"
		}
	case query.Decimal:
		text = string(x)
	case StringBox:
		text = x.String()
	case []byte:
		text = string(x)
	default:
		return v, nil
	}
	if _, ok := dateNumberWithFraction(v); ok {
		// A date number has no time to give a fraction to (MySQL's
		// number_to_datetime): 1292, or 1265 and the date when lenient.
		return nil, incorrectTemporal(k, text)
	}
	var (
		p  temporalParts
		ok bool
	)
	if dp, dok, digitText := digitTextTemporal(v, text); digitText {
		p, ok = dp, dok
	} else {
		p, ok = parseMySQLTemporal(text)
	}
	if !ok {
		// A time zone offset ('... 23:00:00+01:00') is converted, for a
		// DATE column too, as MySQL does: it was 1292 there.
		p, ok = temporalWithOffset(text)
	}
	if !ok || (!p.valid() && !(p.zeroInDate() && k != temporalTimestamp && zeroInDateKept()) && !(k != temporalTimestamp && p.invalidDay())) {
		return nil, incorrectTemporal(k, text)
	}
	if k == temporalTimestamp && p.zero() && (p.hour != 0 || p.min != 0 || p.sec != 0 || strings.Trim(p.frac, "0") != "") {
		// A TIMESTAMP holds the zero date only with a zero time (MySQL's
		// 1264; stored as zero outside strict mode).
		return nil, incorrectTemporal(k, text)
	}
	if k == temporalDate {
		if p.frac != "" && !p.zero() && !p.zeroInDate() {
			// A date-time's fraction rounds it to the second first, as
			// MySQL does: '1999-12-31 23:59:59.999' stores 2000-01-01.
			full := fmt.Sprintf("%04d-%02d-%02d %02d:%02d:%02d.%s", p.year, p.month, p.day, p.hour, p.min, p.sec, p.frac)
			if r := normalizeDatetimeText(full, 0); len(r) >= 10 {
				return r[:10], nil
			}
		}
		return fmt.Sprintf("%04d-%02d-%02d", p.year, p.month, p.day), nil
	}
	if p.zero() || p.zeroInDate() {
		return zeroPartsDatetimeText(p, fsp), nil
	}
	out := fmt.Sprintf("%04d-%02d-%02d %02d:%02d:%02d", p.year, p.month, p.day, p.hour, p.min, p.sec)
	if p.frac != "" {
		out += "." + p.frac
	}
	out = normalizeDatetimeText(out, fsp) // rounds to the precision
	if k == temporalTimestamp && !p.zero() {
		if out < "1970-01-01 00:00:01" || out >= "2038-01-19 03:14:08" {
			return nil, incorrectTemporal(k, text)
		}
	}
	return out, nil
}

// digitTextTemporal reads text v made of digits, with an optional
// fraction, as str_to_datetime does (digitText false for other values):
// by part widths (temporalFromDigitText), and when the digits end before
// the seconds a '.' is no fraction but the next part's delimiter, so
// '20000103.5' is 2000-01-03 05:00:00 and '20000103.123' 12:03:00, read
// in str_to_datetime's internal format (strToDatetimeParts).
func digitTextTemporal(v interface{}, text string) (temporalParts, bool, bool) {
	trimmed := strings.TrimSpace(text)
	digits, frac, hasFrac := strings.Cut(trimmed, ".")
	if !isTextValue(v) || !allDigitsString(digits) || hasFrac && frac != "" && !allDigitsString(frac) {
		return temporalParts{}, false, false
	}
	if frac == "" || len(digits) >= 12 {
		p, ok := temporalFromDigitText(digits, frac)
		return p, ok, true
	}
	z, fields, ok := strToDatetimeParts(trimmed)
	if !ok {
		return temporalParts{}, false, true
	}
	return temporalParts{year: z.year, month: z.month, day: z.day, hour: z.hour, min: z.minute,
		sec: z.second, frac: z.frac, hasTime: fields > 3}, true, true
}

// dateNumberWithFraction reports a number with a fraction whose whole part
// is a date number without a time (20000103.5, 103.5), returning the
// whole part: MySQL refuses it in a temporal column (1292), or stores
// the date with 1265 when lenient.
func dateNumberWithFraction(v interface{}) (int64, bool) {
	var text string
	switch x := v.(type) {
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return 0, false
		}
		text = strconv.FormatFloat(x, 'f', -1, 64)
	case query.Decimal:
		text = string(x)
	default:
		return 0, false
	}
	whole, frac, found := strings.Cut(strings.TrimPrefix(text, "+"), ".")
	if !found || strings.Trim(frac, "0") == "" || !allDigitsString(whole) {
		return 0, false
	}
	n, err := strconv.ParseInt(whole, 10, 64)
	if err != nil || n == 0 || n > 99991231 {
		return 0, false
	}
	if _, ok := mysqlDateNumber(strconv.FormatInt(n, 10)); !ok {
		return 0, false
	}
	return n, true
}

// temporalWriteNote is the note of a value whose time (a DATE column) or
// date (a TIME column) the write drops: MySQL's 1292 naming the value
// in strict writes, 1265 in lenient ones.
func temporalWriteNote(kind, text, column string) error {
	if lenient, _ := lenientWrite(); lenient {
		return fmt.Errorf("Data truncated for column '%s'", column) //nolint:staticcheck // MySQL's message (1265)
	}
	return fmt.Errorf("Incorrect %s value: '%s' for column '%s'", kind, text, column) //nolint:staticcheck // MySQL's message (1292)
}

// timeDateDropped reports a date-time written to a TIME column, whose
// date is dropped (a date-time number or text, not a DATETIME-typed
// value, temporalToTemporalColumn), and the value's text.
func timeDateDropped(v interface{}) (string, bool) {
	var text string
	switch x := v.(type) {
	case string:
		text = x
	case StringBox:
		text = x.String()
	case int64, uint64, float64, query.Decimal:
		text = temporalInputText(v)
		if _, ok := datetimeNumberTime(text); ok {
			return text, true
		}
		return "", false
	default:
		return "", false
	}
	trimmed := strings.TrimSpace(text)
	if _, ok := datetimeNumberTime(trimmed); ok {
		return text, true
	}
	if m := delimitedTemporal.FindStringSubmatch(trimmed); m != nil && m[4] != "" {
		return text, true
	}
	return "", false
}

// zeroPartsDatetimeText is the stored text of a date-time whose date is
// the zero date or has a zero month or day, its fraction rounded to fsp
// digits (truncated under TIME_TRUNCATE_FRACTIONAL). A fraction that
// rounds up to a whole second makes it the zero date-time, as in MySQL,
// whose rounding adds the second through date arithmetic, which refuses
// such dates. The fraction was kept as written, and a zero date's
// written again on every normalization ('... 00:00:00.000.000').
func zeroPartsDatetimeText(p temporalParts, fsp int) string {
	digits := (p.frac + strings.Repeat("0", fsp))[:fsp]
	if len(p.frac) > fsp && p.frac[fsp] >= '5' && !boundSQLModeFlags().TimeTruncateFractional {
		b := []byte(digits)
		i := len(b) - 1
		for ; i >= 0 && b[i] == '9'; i-- {
			b[i] = '0'
		}
		if i < 0 {
			p = temporalParts{}
		} else {
			b[i]++
		}
		digits = string(b)
	}
	out := fmt.Sprintf("%04d-%02d-%02d %02d:%02d:%02d", p.year, p.month, p.day, p.hour, p.min, p.sec)
	if fsp > 0 {
		out += "." + digits
	}
	return out
}

// canonicalTemporalWrite reports whether s is already the stored form of a
// valid, non-zero value for a column of kind k and precision fsp:
// 'YYYY-MM-DD' for DATE, 'YYYY-MM-DD hh:mm:ss' with exactly fsp
// fractional digits otherwise (TIMESTAMP within its range). Other values
// take the full parse.
func canonicalTemporalWrite(s string, k temporalKind, fsp int) bool {
	num := func(from, to int) (int, bool) {
		n := 0
		for i := from; i < to; i++ {
			c := s[i]
			if c < '0' || c > '9' {
				return 0, false
			}
			n = n*10 + int(c-'0')
		}
		return n, true
	}
	want := 10
	if k != temporalDate {
		want = 19
		if fsp > 0 {
			want += 1 + fsp
		}
	}
	if len(s) != want || s[4] != '-' || s[7] != '-' {
		return false
	}
	y, ok1 := num(0, 4)
	m, ok2 := num(5, 7)
	d, ok3 := num(8, 10)
	if !ok1 || !ok2 || !ok3 || y == 0 || m < 1 || m > 12 || d < 1 || d > daysInMonth(y, m) {
		return false
	}
	if k == temporalDate {
		return true
	}
	if s[10] != ' ' || s[13] != ':' || s[16] != ':' {
		return false
	}
	hh, ok1 := num(11, 13)
	mm, ok2 := num(14, 16)
	ss, ok3 := num(17, 19)
	if !ok1 || !ok2 || !ok3 || hh > 23 || mm > 59 || ss > 59 {
		return false
	}
	if fsp > 0 {
		if s[19] != '.' {
			return false
		}
		if _, ok := num(20, len(s)); !ok {
			return false
		}
	}
	if k == temporalTimestamp && (s < "1970-01-01 00:00:01" || s >= "2038-01-19 03:14:08") {
		return false
	}
	return true
}

// daysInMonth is the number of days of month m (1-12) of year y.
func daysInMonth(y, m int) int {
	switch m {
	case 2:
		if y%4 == 0 && (y%100 != 0 || (y%400 == 0 && y != 0)) {
			return 29
		}
		return 28
	case 4, 6, 9, 11:
		return 30
	}
	return 31
}

func incorrectTemporal(k temporalKind, text string) error {
	if k == temporalDate {
		return fmt.Errorf("incorrect date value: '%s'", printableValueText(text))
	}
	return fmt.Errorf("incorrect datetime value: '%s'", printableValueText(text))
}

// printableValueText is a value as MySQL's error messages show it
// (convert_to_printable): control characters and bytes that are no UTF-8
// as \xHH, so INSERT of b'101' into a DATE column is "Incorrect date
// value: '\x05'" (the raw byte went into the message).
func printableValueText(s string) string {
	clean := true
	for i := 0; i < len(s); i++ {
		if c := s[i]; c < 0x20 && c != '\t' && c != '\n' && c != '\r' || c == 0x7F || c >= 0x80 {
			clean = false
			break
		}
	}
	if clean {
		return s
	}
	var b strings.Builder
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		c := s[i]
		switch {
		case r == utf8.RuneError && size <= 1, c < 0x20 && c != '\t' && c != '\n' && c != '\r', c == 0x7F:
			fmt.Fprintf(&b, "\\x%02X", c)
			size = 1
		default:
			b.WriteString(s[i : i+size])
		}
		i += size
	}
	return b.String()
}

// yearColumnValue fits n into a YEAR column: 1-69 are 2001-2069, 70-99
// are 1970-1999, 0 and 1901-2155 are kept; other values are out of range.
func yearColumnValue(n int64) (int64, error) {
	switch {
	case n == 0 || (n >= 1901 && n <= 2155):
		return n, nil
	case n >= 1 && n <= 69:
		return 2000 + n, nil
	case n >= 70 && n <= 99:
		return 1900 + n, nil
	}
	return 0, fmt.Errorf("value %d is out of range for YEAR", n)
}

// yearStringZero reports a one- or two-digit string zero ('0', '00')
// written to a YEAR column: MySQL reads it as 2000, while the number 0 is
// the zero year 0000.
func yearStringZero(sqlType string, v interface{}) bool {
	str, ok := v.(string)
	if !ok {
		return false
	}
	t := strings.ToUpper(strings.TrimSpace(sqlType))
	if t != "YEAR" && !strings.HasPrefix(t, "YEAR(") {
		return false
	}
	str = strings.TrimSpace(str)
	return str == "0" || str == "00"
}

// normalizeTimeColumnValue is the value a TIME(fsp) column stores for v:
// MySQL's TIME of it ('4:3:2' is 04:03:02, '1 2:3:4' 26:03:04, 93000
// 09:30:00), rounded to fsp fractional digits. A value that is no time,
// or outside -838:59:59..838:59:59, is error 1292. TIME columns used to
// keep the text as written, so they sorted and compared as text
// ('9:00' after '10:00') and held values such as '25:61:00'.
func normalizeTimeColumnValue(v interface{}, fsp int) (interface{}, error) {
	var text string
	switch x := v.(type) {
	case string:
		text = x
	case []byte:
		text = string(x)
	case int64:
		text = strconv.FormatInt(x, 10)
	case float64:
		text = strconv.FormatFloat(x, 'f', -1, 64)
	case time.Time:
		text = x.Format("15:04:05.999999999")
	case bool:
		text = "0"
		if x {
			text = "1"
		}
	case uint64:
		text = strconv.FormatUint(x, 10)
	case query.Decimal:
		text = string(x)
	case StringBox:
		text = x.String()
	default:
		return v, nil
	}
	switch v.(type) {
	case int64, uint64, float64, query.Decimal:
		if t, ok := datetimeNumberTime(text); ok {
			text = t // 20240229123000.123 is 12:30:00.123, as number_to_time reads it
		}
	}
	// MySQL's TIME reads an empty text and a number with an exponent as
	// 00:00:00 (PHP forms send '' for an empty time; it was 1292), and
	// refuses a date without a time ('2024-02-29' was 00:00:00).
	switch trimmed := strings.TrimSpace(text); {
	case trimmed == "" || exponentNumberRe.MatchString(trimmed):
		text = "00:00:00"
	case dateOnlyRe.MatchString(trimmed):
		return nil, fmt.Errorf("incorrect time value: '%s'", printableValueText(text))
	}
	d, ok := parseTimeValue(text)
	if !ok {
		return nil, fmt.Errorf("incorrect time value: '%s'", printableValueText(text))
	}
	unit := time.Duration(math.Pow10(9 - fsp))
	if boundSQLModeFlags().TimeTruncateFractional {
		d = d.Truncate(unit) // TIME_TRUNCATE_FRACTIONAL
	} else {
		d = d.Round(unit)
	}
	if d > maxTimeValue || d < -maxTimeValue {
		return nil, fmt.Errorf("incorrect time value: '%s'", printableValueText(text))
	}
	return formatTimeColumn(d, fsp), nil
}

// datetimeNumberTime is the time part of a date-time number
// ([YY]YYMMDDhhmmss[.frac]) written to a TIME column, as MySQL's
// number_to_time takes it; ok is false for other numbers.
func datetimeNumberTime(text string) (string, bool) {
	whole, frac, _ := strings.Cut(strings.TrimPrefix(text, "+"), ".")
	if len(whole) != 14 && len(whole) != 12 {
		return "", false
	}
	for _, c := range whole {
		if c < '0' || c > '9' {
			return "", false
		}
	}
	n := len(whole)
	month, _ := strconv.Atoi(whole[n-10 : n-8])
	day, _ := strconv.Atoi(whole[n-8 : n-6])
	hour, _ := strconv.Atoi(whole[n-6 : n-4])
	minute, _ := strconv.Atoi(whole[n-4 : n-2])
	second, _ := strconv.Atoi(whole[n-2:])
	if month > 12 || day > 31 || hour > 23 || minute > 59 || second > 59 {
		return "", false
	}
	t := whole[n-6:n-4] + ":" + whole[n-4:n-2] + ":" + whole[n-2:]
	if frac != "" {
		t += "." + frac
	}
	return t, true
}

// maxTimeValue is the largest TIME value, 838:59:59.
const maxTimeValue = 838*time.Hour + 59*time.Minute + 59*time.Second

// formatTimeColumn writes d as a TIME(fsp) column value: [-]HH:MM:SS with
// exactly fsp fractional digits.
func formatTimeColumn(d time.Duration, fsp int) string {
	out := formatTimeValue(d.Truncate(time.Second))
	if d < 0 && d > -time.Second {
		out = "-" + out
	}
	if fsp > 0 {
		frac := (d - d.Truncate(time.Second)) / time.Duration(math.Pow10(9-fsp))
		if frac < 0 {
			frac = -frac
		}
		out += fmt.Sprintf(".%0*d", fsp, int64(frac))
	}
	return out
}

// exponentNumberRe is a number written with an exponent ('1e3', '1.5e1'),
// which a TIME column stores as 00:00:00, as MySQL does.
var exponentNumberRe = regexp.MustCompile(`^[+-]?\d+(\.\d+)?[eE][+-]?\d+$`)

// dateOnlyRe is a date without a time, which a TIME column refuses.
var dateOnlyRe = regexp.MustCompile(`^\d{4}-\d{1,2}-\d{1,2}$`)

// lenientTimeValue is the TIME a non-strict write stores for a value the
// column refuses: the range's end for a time past it, else 00:00:00.
// timePrefixRe is the leading part of a value MySQL reads as a time.
// A fraction may follow any of its forms ('1.5x' is 00:00:01.5,
// '12:30.5x' 12:30:00.5), and an exponent right after a digit makes
// the value no time at all ('12e5x', '12:30:15e1' are 00:00:00, while
// '12e' and '1.e1' keep their time), as MySQL's str_to_time reads them.
var timePrefixRe = regexp.MustCompile(`^-?\d+(:\d{1,2}(:\d{1,2})?)?(\.\d*)?`)

// timeExponentRe is an exponent after a time's digits.
var timeExponentRe = regexp.MustCompile(`^[eE][+-]?\d`)

func lenientTimeValue(v interface{}, fsp int) string {
	if f, ok := timeNumberPastRange(v); ok {
		// A number past TIME's range is clipped to it, as MySQL's
		// number_to_time does (3221225470.5 and 99999999 are 838:59:59).
		if f > 0 {
			return formatTimeColumn(maxTimeValue, fsp)
		}
		return formatTimeColumn(-maxTimeValue, fsp)
	}
	text := ValueToStringKey(v)
	if dateOnlyRe.MatchString(strings.TrimSpace(text)) {
		// A date is read by its leading number: '2024-02-29' is 00:20:24.
		text = timePrefixRe.FindString(strings.TrimSpace(text))
	}
	if _, ok := parseTimeValue(text); !ok {
		// MySQL keeps the time a value starts with: '12abc' is 00:00:12.
		trimmed := strings.TrimSpace(text)
		if prefix := timePrefixRe.FindString(trimmed); prefix != "" {
			last := prefix[len(prefix)-1]
			if last >= '0' && last <= '9' && timeExponentRe.MatchString(trimmed[len(prefix):]) {
				return formatTimeColumn(0, fsp)
			}
			text = strings.TrimSuffix(prefix, ".")
		}
	}
	if d, ok := parseTimeValue(text); ok {
		unit := time.Duration(math.Pow10(9 - fsp))
		if boundSQLModeFlags().TimeTruncateFractional {
			d = d.Truncate(unit)
		} else {
			d = d.Round(unit) // '3.25e' into TIME(1) is 00:00:03.3
		}
		if d > maxTimeValue {
			d = maxTimeValue
		} else if d < -maxTimeValue {
			d = -maxTimeValue
		}
		return formatTimeColumn(d, fsp)
	}
	return formatTimeColumn(0, fsp)
}

// temporalWithOffset reads a date-time followed by a time zone offset
// ('2024-05-06T07:08:09+02:00', MySQL 8.0.19's form) as that instant in
// the session's time zone, as MySQL stores it. Offsets run from -14:00 to
// +14:00.
func temporalWithOffset(text string) (temporalParts, bool) {
	m := temporalOffset.FindStringSubmatchIndex(text)
	if m == nil {
		return temporalParts{}, false
	}
	p, ok := parseMySQLTemporal(text[:m[0]])
	if !ok || !p.hasTime || p.zero() || !p.valid() {
		return temporalParts{}, false
	}
	hours, _ := strconv.Atoi(text[m[4]:m[5]])
	minutes, _ := strconv.Atoi(text[m[6]:m[7]])
	offset := hours*3600 + minutes*60
	if text[m[2]:m[3]] == "-" {
		offset = -offset
	}
	if minutes > 59 || offset > 14*3600 || offset < -14*3600 {
		return temporalParts{}, false
	}
	at := time.Date(p.year, time.Month(p.month), p.day, p.hour, p.min, p.sec, 0, time.FixedZone("", offset))
	local := at.In(clockLocation())
	p.year, p.month, p.day = local.Year(), int(local.Month()), local.Day()
	p.hour, p.min, p.sec = local.Hour(), local.Minute(), local.Second()
	return p, true
}

// castYear is CAST(val AS YEAR) as MySQL 8.4 computes it: a number is
// rounded and read as a YEAR column reads it (1-69 are 2000-2069, 70-99
// 1970-1999, 0 and 1901-2155 themselves), a string by its leading
// integer ('0' and '00' are 2000); anything else is NULL with a warning.
// It used to return the value unchanged (CAST(24 AS YEAR) was 24).
func castYear(val interface{}) interface{} {
	var n int64
	text := ValueToStringKey(val)
	if s, ok := toString(val); ok {
		s = strings.TrimSpace(s)
		i, ok := leadingInteger(s)
		if !ok {
			noteWarning(fmt.Errorf("Incorrect YEAR value: '%s'", text)) //nolint:staticcheck // MySQL's message (1525)
			return nil
		}
		if _, err := strconv.ParseInt(s, 10, 64); err != nil {
			noteWarning(errTruncatedValue("YEAR", text))
		}
		if i == 0 && len(strings.TrimLeft(s, "+-")) > 0 && strings.Trim(s, "0") == "" {
			return int64(2000)
		}
		n = i
	} else if b, ok := val.(bool); ok {
		if b {
			n = 1
		}
	} else if f, ok := toFloat64(val); ok {
		f = math.Round(f)
		if f < -1e18 || f > 1e18 {
			noteWarning(errTruncatedValue("YEAR", text))
			return nil
		}
		n = int64(f)
	} else {
		return nil
	}
	y, err := yearColumnValue(n)
	if err != nil {
		noteWarning(errTruncatedValue("YEAR", strconv.FormatInt(n, 10)))
		return nil
	}
	return y
}

// dateTimeDropped reports a date-time with a non-zero time written to a
// DATE column (the time is dropped) and the value's text.
func dateTimeDropped(v interface{}) (string, bool) {
	var text string
	switch x := v.(type) {
	case string:
		text = x
	case StringBox:
		text = x.String()
	case int64, uint64, float64, query.Decimal:
		text = temporalInputText(v)
	default:
		return "", false
	}
	p, ok, digitText := digitTextTemporal(v, text)
	if !digitText {
		p, ok = parseMySQLTemporal(text)
	}
	if !ok || !p.hasTime {
		return "", false
	}
	if p.hour == 0 && p.min == 0 && p.sec == 0 && strings.Trim(p.frac, "0") == "" {
		return "", false
	}
	return text, true
}

// timeNumberPastRange reports a number whose magnitude passes TIME's
// largest value as a number (8385959.999999, 838:59:59), returning it.
func timeNumberPastRange(v interface{}) (float64, bool) {
	var f float64
	switch x := v.(type) {
	case int64:
		f = float64(x)
	case float64:
		f = x
	case uint64:
		f = float64(x)
	case query.Decimal:
		r := x.Rat()
		if r == nil {
			return 0, false
		}
		f, _ = r.Float64()
	default:
		return 0, false
	}
	if math.IsNaN(f) || math.Abs(f) <= 8385959 {
		return 0, false
	}
	return f, true
}

// zeroDateRefused reports whether out, a value normalizeTemporalValue
// stores, is the zero date while the calling goroutine's session has
// NO_ZERO_DATE in its sql_mode (MySQL 8.4's default): strict writes fail
// with 1292, others store it with 1264 (lenientColumnValue). Code without
// a session (the embedded API, replication, WAL replay) keeps zero dates.
func zeroDateRefused(out interface{}) bool {
	s, ok := out.(string)
	if !ok || !strings.HasPrefix(s, "0000-00-00") || strings.Trim(s[10:], " 0:.") != "" {
		return false
	}
	m, bound := zeroDateModes.Load(goroutineID())
	return bound && m.(zeroDateMode).noZeroDate
}

// refusedZeroDate is a zero date a statement writes to a DATE, DATETIME
// or TIMESTAMP column while its session's sql_mode has NO_ZERO_DATE
// (markRefusedZeroDate, applied to INSERT values and UPDATE SET values):
// the column's limits refuse it (1292), or a non-strict write stores the
// zero date with 1264. Zero dates already stored, and defaults, are not
// marked: MySQL checks only the values a statement writes, so an UPDATE
// of another column of such a row works.
type refusedZeroDate struct {
	text string // the value as written ('0', '0000-00-00')
	zero string // the stored zero date
}

// String is the zero date, for code reading the row before it is checked
// (BEFORE INSERT triggers).
func (z refusedZeroDate) String() string { return z.zero }

// markRefusedZeroDate is v, or v marked refusedZeroDate when it is a zero
// date col's session refuses.
func markRefusedZeroDate(col *ColumnDef, v interface{}) interface{} {
	if v == nil || col == nil || col.SQLType == "" {
		return v
	}
	l := declaredLimitsFor(col.SQLType)
	if l.temporal == temporalNone {
		return v
	}
	m, bound := zeroDateModes.Load(goroutineID())
	if !bound || !m.(zeroDateMode).noZeroDate {
		return v
	}
	out, err := normalizeTemporalValue(v, l.temporal, l.datetimeFSP)
	if err != nil {
		return v
	}
	if s, ok := out.(string); ok && strings.HasPrefix(s, "0000-00-00") && strings.Trim(s[10:], " 0:.") == "" {
		return refusedZeroDate{text: temporalInputText(v), zero: s}
	}
	return v
}

// temporalInputText is v as MySQL names it in a 1292 message.
func temporalInputText(v interface{}) string {
	switch x := v.(type) {
	case refusedZeroDate:
		return x.text
	case string:
		return x
	case StringBox:
		return x.String()
	case []byte:
		return string(x)
	case int64:
		return strconv.FormatInt(x, 10)
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64)
	case bool:
		if x {
			return "1"
		}
		return "0" // SET d = FALSE: Incorrect date value: '0'
	case query.Decimal:
		return string(x)
	}
	return fmt.Sprint(v)
}
