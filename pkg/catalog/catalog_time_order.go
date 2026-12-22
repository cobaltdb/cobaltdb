package catalog

import (
	"strconv"
	"strings"
)

// TIME values beyond 99 hours or negative ('100:55:50', '-02:00:00')
// do not sort as text: '100:55:50' < '24:00:00' and '-02:00:00' <
// '-01:00:00' compared byte-wise, so comparisons, ORDER BY and MIN/MAX of
// TIME columns (durations) were wrong. Two-digit, non-negative times keep
// the byte-wise order, which is already the time order.

// compareLongTimes compares a and b as durations when both are TIME
// values ([-]h+:mm:ss[.frac]) and one has three or more hour digits or a
// sign; ok is false otherwise (the caller compares the text).
func compareLongTimes(a, b string) (int, bool) {
	if !unusualTimeText(a) && !unusualTimeText(b) {
		return 0, false
	}
	x, ok := timeTextSeconds(a)
	if !ok {
		return 0, false
	}
	y, ok := timeTextSeconds(b)
	if !ok {
		return 0, false
	}
	switch {
	case x < y:
		return -1, true
	case x > y:
		return 1, true
	}
	return 0, true
}

// CompareTimeTexts is compareLongTimes for the engine's set operation
// sorts: ok is false unless a and b are TIME texts whose byte order may
// differ from their time order.
func CompareTimeTexts(a, b string) (int, bool) {
	return compareLongTimes(a, b)
}

// unusualTimeText reports, cheaply, whether s may be a TIME text whose
// byte order differs from its time order: a leading minus or a colon
// after three or more digits.
func unusualTimeText(s string) bool {
	if len(s) < 8 {
		return false
	}
	if s[0] == '-' {
		return s[1] >= '0' && s[1] <= '9'
	}
	return s[0] >= '0' && s[0] <= '9' && s[1] >= '0' && s[1] <= '9' && s[2] >= '0' && s[2] <= '9' && strings.IndexByte(s[:8], ':') > 2
}

// timeTextSeconds reads [-]h+:mm:ss[.frac] as signed seconds.
func timeTextSeconds(s string) (float64, bool) {
	neg := strings.HasPrefix(s, "-")
	if neg {
		s = s[1:]
	}
	h, rest, ok := strings.Cut(s, ":")
	if !ok || h == "" || len(h) > 4 {
		return 0, false
	}
	m, sec, ok := strings.Cut(rest, ":")
	if !ok || len(m) != 2 || len(sec) < 2 {
		return 0, false
	}
	frac := ""
	if i := strings.IndexByte(sec, '.'); i >= 0 {
		sec, frac = sec[:i], sec[i:]
	}
	if len(sec) != 2 {
		return 0, false
	}
	hv, err1 := strconv.Atoi(h)
	mv, err2 := strconv.Atoi(m)
	sv, err3 := strconv.Atoi(sec)
	if err1 != nil || err2 != nil || err3 != nil || mv > 59 || sv > 59 {
		return 0, false
	}
	total := float64(hv*3600 + mv*60 + sv)
	if frac != "" {
		f, err := strconv.ParseFloat("0"+frac, 64)
		if err != nil {
			return 0, false
		}
		total += f
	}
	if neg {
		total = -total
	}
	return total, true
}

// timeColumn reports whether col is declared TIME, whose text values do
// not sort in time order (compareLongTimes): index ranges and ordered
// index walks are not used for it.
func timeColumn(col *ColumnDef) bool {
	if col == nil || col.SQLType == "" {
		return false
	}
	t := strings.ToUpper(strings.TrimSpace(col.SQLType))
	return strings.HasPrefix(t, "TIME") && !strings.HasPrefix(t, "TIMESTAMP")
}
