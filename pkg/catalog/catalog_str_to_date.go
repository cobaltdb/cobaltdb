package catalog

import (
	"fmt"
	"strings"
	"time"
)

// STR_TO_DATE follows MySQL's extract_date_time (item_timefunc.cc): spaces
// in the input are skipped before each format element and spaces in the
// format match nothing, other literal characters must match exactly,
// numbers are read up to the element's width (a sign allowed, no digits
// an error), month and day names match a unique prefix of a whole word,
// parsing stops when the input ends (the rest of the format is ignored)
// and trailing input is ignored. The result type comes from the format
// (`strToDateResultType`), and the session's sql_mode decides about zero
// parts (`boundZeroDateMode`).

var (
	strToDateMonths   = []string{"January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"}
	strToDateMonthsAb = []string{"Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"}
	// MySQL's day names start on Monday: %W gives 1 for Monday, 7 for Sunday.
	strToDateDays   = []string{"Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"}
	strToDateDaysAb = []string{"Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"}
)

type strToDateParts struct {
	year, month, day, hour, minute, second, micro int
}

type strToDateParser struct {
	s   string
	pos int
	t   strToDateParts
}

// number reads a number of up to width characters (my_strtoll10 over
// them: an optional sign, then digits); ok is false without digits.
func (p *strToDateParser) number(width int) (int, bool) {
	end := min(p.pos+width, len(p.s))
	i := p.pos
	neg := false
	if i < end && (p.s[i] == '-' || p.s[i] == '+') {
		neg = p.s[i] == '-'
		i++
	}
	start := i
	n := 0
	for i < end && p.s[i] >= '0' && p.s[i] <= '9' {
		n = n*10 + int(p.s[i]-'0')
		i++
	}
	if i == start {
		return 0, false
	}
	p.pos = i
	if neg {
		n = -n
	}
	return n, true
}

// word matches the whole alphabetic word at pos against names: an exact
// name, else the one name it is a prefix of; it returns the 1-based index.
func (p *strToDateParser) word(names []string) (int, bool) {
	end := p.pos
	for end < len(p.s) && (p.s[end] >= 'a' && p.s[end] <= 'z' || p.s[end] >= 'A' && p.s[end] <= 'Z') {
		end++
	}
	w := p.s[p.pos:end]
	if w == "" {
		return 0, false
	}
	found := 0
	for i, n := range names {
		if strings.EqualFold(n, w) {
			p.pos = end
			return i + 1, true
		}
		if len(w) < len(n) && strings.EqualFold(n[:len(w)], w) {
			if found != 0 {
				return 0, false // ambiguous ('Ma': March or May)
			}
			found = i + 1
		}
	}
	if found == 0 {
		return 0, false
	}
	p.pos = end
	return found, true
}

func strToDateSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v'
}

// year2000 maps a year of at most two digits as MySQL does (0-69: 20xx,
// 70-99: 19xx).
func year2000(y int) int {
	switch {
	case y < 0 || y >= 100:
		return y
	case y < 70:
		return y + 2000
	default:
		return y + 1900
	}
}

// parse runs format over the input from pos; it reports false where MySQL
// returns NULL. sub is set for the formats %r and %T stand for.
func (p *strToDateParser) parse(format string, sub bool) bool {
	weekday, yearday, daypart := 0, 0, 0
	weekNumber, strictYear := -1, -1
	usaTime, sundayFirst, strictWeek, strictYearSunday := false, false, false, false
	for i := 0; i < len(format) && p.pos < len(p.s); i++ {
		for p.pos < len(p.s) && strToDateSpace(p.s[p.pos]) {
			p.pos++
		}
		if p.pos >= len(p.s) {
			break
		}
		if format[i] != '%' || i+1 >= len(format) {
			if !strToDateSpace(format[i]) {
				if p.s[p.pos] != format[i] {
					return false
				}
				p.pos++
			}
			continue
		}
		i++
		var ok bool
		var n int
		switch format[i] {
		case 'Y':
			start := p.pos
			if n, ok = p.number(4); ok {
				if p.pos-start <= 2 {
					n = year2000(n)
				}
				p.t.year = n
			}
		case 'y':
			if n, ok = p.number(2); ok {
				p.t.year = year2000(n)
			}
		case 'm', 'c':
			p.t.month, ok = p.number(2)
		case 'M':
			p.t.month, ok = p.word(strToDateMonths)
		case 'b':
			p.t.month, ok = p.word(strToDateMonthsAb)
		case 'd', 'e':
			p.t.day, ok = p.number(2)
		case 'D':
			if p.t.day, ok = p.number(2); ok {
				p.pos = min(p.pos+2, len(p.s)) // the suffix: st, nd, th
			}
		case 'h', 'I', 'l':
			usaTime = true
			p.t.hour, ok = p.number(2)
		case 'k', 'H':
			p.t.hour, ok = p.number(2)
		case 'i':
			p.t.minute, ok = p.number(2)
		case 's', 'S':
			p.t.second, ok = p.number(2)
		case 'f':
			start := p.pos
			if n, ok = p.number(6); ok {
				for d := p.pos - start; d < 6; d++ {
					n *= 10
				}
				p.t.micro = n
			}
		case 'p':
			if len(p.s)-p.pos < 2 || !usaTime {
				return false
			}
			switch strings.ToUpper(p.s[p.pos : p.pos+2]) {
			case "PM":
				daypart = 12
			case "AM":
			default:
				return false
			}
			p.pos += 2
			ok = true
		case 'W':
			weekday, ok = p.word(strToDateDays)
		case 'a':
			weekday, ok = p.word(strToDateDaysAb)
		case 'w':
			if weekday, ok = p.number(1); ok {
				if weekday < 0 || weekday >= 7 {
					return false
				}
				if weekday == 0 {
					weekday = 7
				}
			}
		case 'j':
			yearday, ok = p.number(3)
		case 'V', 'U', 'v', 'u':
			sundayFirst = format[i] == 'U' || format[i] == 'V'
			strictWeek = format[i] == 'V' || format[i] == 'v'
			if weekNumber, ok = p.number(2); ok && (weekNumber < 0 || (strictWeek && weekNumber == 0) || weekNumber > 53) {
				return false
			}
		case 'X', 'x':
			strictYearSunday = format[i] == 'X'
			strictYear, ok = p.number(4)
		case 'r':
			ok = p.parse("%I:%i:%S %p", true)
		case 'T':
			ok = p.parse("%H:%i:%S", true)
		case '.':
			for p.pos < len(p.s) && isASCIIPunct(p.s[p.pos]) {
				p.pos++
			}
			ok = true
		case '@':
			for p.pos < len(p.s) && (p.s[p.pos] >= 'a' && p.s[p.pos] <= 'z' || p.s[p.pos] >= 'A' && p.s[p.pos] <= 'Z') {
				p.pos++
			}
			ok = true
		case '#':
			for p.pos < len(p.s) && p.s[p.pos] >= '0' && p.s[p.pos] <= '9' {
				p.pos++
			}
			ok = true
		default:
			return false
		}
		if !ok {
			return false
		}
	}
	if usaTime {
		if p.t.hour > 12 || p.t.hour < 1 {
			return false
		}
		p.t.hour = p.t.hour%12 + daypart
	}
	if sub {
		return true
	}
	if yearday > 0 {
		days := mysqlDayNumber(p.t.year, 1, 1) + yearday - 1
		if !p.setDayNumber(days) {
			return false
		}
	}
	if weekNumber >= 0 && weekday != 0 {
		// %V/%v need %X/%x of the same kind; %U/%u go with %Y.
		if (strictWeek && (strictYear < 0 || strictYearSunday != sundayFirst)) || (!strictWeek && strictYear >= 0) {
			return false
		}
		y := p.t.year
		if strictWeek {
			y = strictYear
		}
		days := mysqlDayNumber(y, 1, 1)
		first := mysqlWeekday(days, sundayFirst)
		if sundayFirst {
			if first != 0 {
				days += 7
			}
			days += -first + (weekNumber-1)*7 + weekday%7
		} else {
			if first > 3 {
				days += 7
			}
			days += -first + (weekNumber-1)*7 + weekday - 1
		}
		if !p.setDayNumber(days) {
			return false
		}
	}
	t := p.t
	if t.month < 0 || t.month > 12 || t.day < 0 || t.day > 31 || t.hour < 0 || t.hour > 23 ||
		t.minute < 0 || t.minute > 59 || t.second < 0 || t.second > 59 || t.year < 0 || t.micro < 0 {
		return false
	}
	return true
}

func isASCIIPunct(c byte) bool {
	return c > ' ' && c < 0x7f && !isASCIIAlnum(c)
}

// mysqlDayNumber is MySQL's calc_daynr (TO_DAYS of the date).
func mysqlDayNumber(year, month, day int) int {
	if year == 0 && month == 0 {
		return 0
	}
	delsum := 365*year + 31*(month-1) + day
	if month <= 2 {
		year--
	} else {
		delsum -= (month*4 + 23) / 10
	}
	temp := ((year/100 + 1) * 3) / 4
	return delsum + year/4 - temp
}

// mysqlWeekday is calc_weekday: 0 is Monday, or Sunday when sundayFirst.
func mysqlWeekday(daynr int, sundayFirst bool) int {
	if sundayFirst {
		return (daynr + 6) % 7
	}
	return (daynr + 5) % 7
}

// setDayNumber sets the date to MySQL's day number n (get_date_from_daynr).
func (p *strToDateParser) setDayNumber(n int) bool {
	if n <= 0 || n > 3652424 {
		return false
	}
	if n < 366 {
		p.t.year, p.t.month, p.t.day = 0, 0, 0
		return true
	}
	t, ok := fromDays(int64(n))
	if !ok {
		return false
	}
	p.t.year, p.t.month, p.t.day = t.Year(), int(t.Month()), t.Day()
	return true
}

// strToDateResultType is the type MySQL gives STR_TO_DATE from its format
// (get_date_time_result_type): a DATE without time parts, a TIME without
// date parts, a DATETIME with both; %f adds six fractional digits.
func strToDateResultType(format string) (date, tm, frac bool) {
	for i := 0; i+1 < len(format); i++ {
		if format[i] != '%' {
			continue
		}
		i++
		switch format[i] {
		case 'd', 'e', 'c', 'm', 'M', 'b', 'D', 'Y', 'y', 'x', 'X', 'W', 'a', 'w', 'V', 'v', 'u', 'U', 'j':
			date = true
		case 'H', 'k', 'h', 'I', 'l', 'i', 'S', 's', 'p', 'r', 'T':
			tm = true
		case 'f':
			tm, frac = true, true
		}
	}
	return date, tm, frac
}

// mysqlStrToDate is STR_TO_DATE(s, format): a date, time or date-time by
// the format, NULL when s does not match it or names an impossible date,
// or has a zero part the session's sql_mode refuses.
func mysqlStrToDate(s, format string) interface{} {
	p := &strToDateParser{s: s}
	if !p.parse(format, false) {
		return nil
	}
	t := p.t
	date, tm, frac := strToDateResultType(format)
	clock := fmt.Sprintf("%02d:%02d:%02d", t.hour, t.minute, t.second)
	if frac {
		clock += fmt.Sprintf(".%06d", t.micro)
	}
	if tm && !date {
		return clock
	}
	mode := boundZeroDateMode()
	zeroPart := t.year == 0 || t.month == 0 || t.day == 0
	allZero := t.year == 0 && t.month == 0 && t.day == 0
	switch {
	case mode.noZeroDate && zeroPart:
		return nil
	case mode.noZeroInDate && (t.month == 0 || t.day == 0) && !allZero:
		return nil
	}
	if t.month != 0 && t.day > daysIn(t.year, time.Month(t.month)) {
		return nil // February 30
	}
	out := fmt.Sprintf("%04d-%02d-%02d", t.year, t.month, t.day)
	if tm {
		out += " " + clock
	}
	return out
}

// StrToDateType is the type MySQL gives STR_TO_DATE with the constant
// format: DATE, TIME or DATETIME, with six fractional digits for %f.
func StrToDateType(format string) string {
	date, tm, frac := strToDateResultType(format)
	switch {
	case tm && !date:
		if frac {
			return "TIME(6)"
		}
		return "TIME"
	case tm:
		if frac {
			return "DATETIME(6)"
		}
		return "DATETIME"
	}
	return "DATE"
}
