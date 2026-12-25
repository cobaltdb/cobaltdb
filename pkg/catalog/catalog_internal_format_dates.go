package catalog

import (
	"fmt"
	"strings"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// internalFormatParts reads a string whose leading digits are followed by
// a point ('0.112', '2024.0105', '20240105.5') as MySQL's str_to_datetime
// reads it in its "internal format": every field has a fixed width (the
// year four digits when the leading run has 4, 8 or at least 14 digits,
// else two; the other parts two), a field ends at a delimiter or its
// width, and a point after the seconds starts their fraction. So
// '0.112' is 2000-11-02, '20240105.5' 2024-01-05 05:00:00 and
// '1212121.5' 2012-12-12 01:05:00 (they were NULL, or read the point as
// a fraction). applies is false for other strings; junk reports text
// left after the parts read.
func internalFormatParts(s string) (p temporalParts, fields int, junk, applies bool) {
	s = strings.TrimLeft(s, " \t\n\r")
	digits := 0
	for digits < len(s) && isASCIIDigit(s[digits]) {
		digits++
	}
	if digits == 0 || digits == len(s) || s[digits] != '.' {
		return p, 0, false, false
	}
	yearLen := 2
	if digits == 4 || digits == 8 || digits >= 14 {
		yearLen = 4
	}
	var parts [6]int
	yearDigits := 0
	pos := 0
	for fields < 6 && pos < len(s) {
		if !isASCIIDigit(s[pos]) {
			break
		}
		width := 2
		if fields == 0 {
			width = yearLen
		}
		start := pos
		v := 0
		for pos < len(s) && isASCIIDigit(s[pos]) && pos-start < width {
			v = v*10 + int(s[pos]-'0')
			pos++
		}
		if fields == 0 {
			yearDigits = pos - start
		}
		parts[fields] = v
		fields++
		if pos == len(s) {
			break
		}
		if fields == 6 && s[pos] == '.' {
			end := pos + 1
			for end < len(s) && isASCIIDigit(s[end]) {
				end++
			}
			p.frac = s[pos+1 : end]
			pos = end
			break
		}
		for pos < len(s) && (isASCIIPunct(s[pos]) || s[pos] == ' ' || s[pos] == '\t') {
			if (s[pos] == ' ' || s[pos] == '\t') && fields != 3 {
				return p, fields, true, true // a space only between date and time
			}
			pos++
		}
	}
	if yearDigits <= 2 {
		if parts[0] < 70 {
			parts[0] += 2000
		} else {
			parts[0] += 1900
		}
	}
	p.year, p.month, p.day, p.hour, p.min, p.sec = parts[0], parts[1], parts[2], parts[3], parts[4], parts[5]
	p.hasTime = fields > 3
	return p, fields, pos < len(s), true
}

// internalFormatTime is internalFormatParts as a date-time: ok is false
// for fewer than three parts or an impossible date.
func internalFormatTime(s string) (t time.Time, ok, applies bool) {
	p, fields, _, applies := internalFormatParts(s)
	if !applies {
		return time.Time{}, false, false
	}
	if fields < 3 || p.month < 1 || p.month > 12 || p.day < 1 || p.day > daysInMonth(p.year, p.month) ||
		p.hour > 23 || p.min > 59 || p.sec > 59 {
		return time.Time{}, false, true
	}
	nanos := 0
	if frac := p.frac; frac != "" {
		if len(frac) > 9 {
			frac = frac[:9]
		}
		for len(frac) < 9 {
			frac += "0"
		}
		n := 0
		for i := 0; i < 9; i++ {
			n = n*10 + int(frac[i]-'0')
		}
		nanos = (n + 500) / 1000 * 1000
	}
	return time.Date(p.year, time.Month(p.month), p.day, p.hour, p.min, p.sec, nanos, time.UTC), true, true
}

func isASCIIDigit(c byte) bool { return c >= '0' && c <= '9' }

// NoteTemporalCast records MySQL's 1292 for CAST(val AS DATE | DATETIME |
// TIME)
// (query.TemporalCastNoter): "Incorrect datetime value" when the cast is
// NULL, "Truncated incorrect date|datetime value" when text was read up
// to junk; the error of a strict data change, as in MySQL.
func (ctx *EvalContext) NoteTemporalCast(val, out interface{}, typeName string) {
	if val == nil {
		return
	}
	if typeName == "TIME" {
		// CAST('x' AS TIME) and CAST('10:30x' AS TIME) warn "Truncated
		// incorrect time value", as TIME() does.
		text, readable := temporalArgText(val)
		if d, isDecimal := val.(query.Decimal); isDecimal {
			text, readable = string(d), true
		}
		if !readable {
			return
		}
		if out == nil {
			noteConversion(fmt.Errorf("Truncated incorrect time value: '%s'", text)) //nolint:staticcheck // MySQL's message (1292)
		} else if _, read, ok := parseTimeArgText(val); ok && isTextValue(val) && read != strings.TrimSpace(text) {
			noteConversion(fmt.Errorf("Truncated incorrect time value: '%s'", text)) //nolint:staticcheck // MySQL's message (1292)
		}
		return
	}
	if out == nil {
		var text string
		switch x := val.(type) {
		case float64:
			text = query.MySQLDoubleText(x)
		case query.Decimal:
			text = string(x)
		default:
			text = ValueToStringKey(val)
		}
		noteConversion(fmt.Errorf("Incorrect datetime value: '%s'", text)) //nolint:staticcheck // MySQL's message (1292)
		return
	}
	if !isTextValue(val) {
		return
	}
	text := ValueToStringKey(val)
	if junk, hasTime := datetimeJunk(text); junk && hasTime {
		noteConversion(fmt.Errorf("Truncated incorrect datetime value: '%s'", text)) //nolint:staticcheck // MySQL's message (1292)
	} else if junk {
		noteConversion(fmt.Errorf("Truncated incorrect date value: '%s'", text)) //nolint:staticcheck // MySQL's message (1292)
	}
}
