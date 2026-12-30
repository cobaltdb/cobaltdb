package query

import (
	"fmt"
	"math"
	"strings"
)

// Compound INTERVAL units (MySQL): INTERVAL '1:30' HOUR_MINUTE,
// INTERVAL '1 2' YEAR_MONTH, INTERVAL '2 10:11:12.5' DAY_MICROSECOND. The
// value is a string of number groups separated by any punctuation, with
// an optional leading minus; groups missing on the left count as zero
// (MySQL assumes the leftmost parts were left out), and a microsecond
// group shorter than six digits is scaled ('1.5' SECOND_MICROSECOND is 1
// second and 500000 microseconds).

// compoundIntervalFields lists each compound unit's fields, largest first.
var compoundIntervalFields = map[string][]string{
	"YEAR_MONTH":         {"YEAR", "MONTH"},
	"DAY_HOUR":           {"DAY", "HOUR"},
	"DAY_MINUTE":         {"DAY", "HOUR", "MINUTE"},
	"DAY_SECOND":         {"DAY", "HOUR", "MINUTE", "SECOND"},
	"DAY_MICROSECOND":    {"DAY", "HOUR", "MINUTE", "SECOND", "MICROSECOND"},
	"HOUR_MINUTE":        {"HOUR", "MINUTE"},
	"HOUR_SECOND":        {"HOUR", "MINUTE", "SECOND"},
	"HOUR_MICROSECOND":   {"HOUR", "MINUTE", "SECOND", "MICROSECOND"},
	"MINUTE_SECOND":      {"MINUTE", "SECOND"},
	"MINUTE_MICROSECOND": {"MINUTE", "SECOND", "MICROSECOND"},
	"SECOND_MICROSECOND": {"SECOND", "MICROSECOND"},
}

// IsCompoundIntervalUnit reports whether u (uppercased) is a compound unit.
func IsCompoundIntervalUnit(u string) bool {
	_, ok := compoundIntervalFields[u]
	return ok
}

// CompoundIntervalHasTime reports whether a compound unit has a time part.
func CompoundIntervalHasTime(u string) bool {
	return u != "YEAR_MONTH" && IsCompoundIntervalUnit(u)
}

// compoundInterval parses v for unit into months and microseconds; ok is
// false when it has more groups than the unit has fields.
func compoundInterval(v interface{}, unit string) (months, micros int64, ok bool) {
	fields := compoundIntervalFields[unit]
	s := strings.TrimSpace(fmt.Sprint(v))
	if b, isBytes := v.([]byte); isBytes {
		s = strings.TrimSpace(string(b))
	}
	neg := strings.HasPrefix(s, "-")
	if neg {
		s = s[1:]
	}
	var groups []string
	cur := ""
	for i := 0; i < len(s); i++ {
		if s[i] >= '0' && s[i] <= '9' {
			cur += string(s[i])
			continue
		}
		if cur != "" {
			groups = append(groups, cur)
			cur = ""
		}
	}
	if cur != "" {
		groups = append(groups, cur)
	}
	if len(groups) == 0 || len(groups) > len(fields) {
		return 0, 0, false
	}
	// Groups fill the rightmost fields.
	vals := make(map[string]int64, len(fields))
	off := len(fields) - len(groups)
	for i, g := range groups {
		f := fields[off+i]
		if f == "MICROSECOND" && len(g) < 6 {
			g += strings.Repeat("0", 6-len(g))
		}
		var n int64
		for _, c := range g {
			n = n*10 + int64(c-'0')
			if n > 1<<50 {
				return 0, 0, false
			}
		}
		vals[f] = n
	}
	months = vals["YEAR"]*12 + vals["MONTH"]
	limit := uint64(math.MaxInt64)
	if neg {
		limit++
	}
	var total uint64
	for _, field := range []struct {
		name   string
		factor uint64
	}{
		{"DAY", 86400000000}, {"HOUR", 3600000000}, {"MINUTE", 60000000}, {"SECOND", 1000000}, {"MICROSECOND", 1},
	} {
		n := uint64(vals[field.name])
		if n > (limit-total)/field.factor {
			return 0, 0, false
		}
		total += n * field.factor
	}
	if neg {
		months = -months
		if total > 0 {
			micros = -int64(total-1) - 1
		}
	} else {
		micros = int64(total)
	}
	return months, micros, true
}
