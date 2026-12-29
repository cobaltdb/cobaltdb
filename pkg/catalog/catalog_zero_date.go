package catalog

import (
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Zero dates. MySQL stores '0000-00-00' and '0000-00-00 00:00:00' (and
// dates with a zero month or day) without strict mode, and its date
// functions read their parts: YEAR, MONTH and DAY give 0, DATE() gives
// '0000-00-00', DATE_FORMAT writes the numeric specifiers ('%Y,%m,%e' is
// '0000,00,0', Leantime's milestone timeline) and is NULL for those that
// need a calendar (%W, %b, %j, ...), UNIX_TIMESTAMP gives 0. time.Time
// cannot hold such a date, so parseFlexibleTime refuses it and every one
// of these returned NULL. WordPress keeps post_date_gmt '0000-00-00
// 00:00:00' for drafts.

// zeroDate is a date with a zero year, month or day.
type zeroDate struct {
	year, month, day, hour, minute, second int
	frac                                   string // fraction digits, if any
}

// parseZeroDate reads 'YYYY-MM-DD[ hh:mm:ss[.f]]' whose month or day is
// zero; other values report false (parseFlexibleTime reads them).
func parseZeroDate(v interface{}) (zeroDate, bool) {
	switch n := v.(type) {
	case nil:
		return zeroDate{}, false
	case int64:
		return zeroDateNumber(n)
	case float64:
		// A whole number is a date number too: DAY(1e3) is DAY(1000), the
		// zero-day date 2000-10-00.
		if n == math.Trunc(n) && math.Abs(n) < 1e15 {
			return zeroDateNumber(int64(n))
		}
		if n > 0 && n < 1e15 {
			// A fraction is the date number's microseconds: DAY(0.1) and
			// DAY(20240100.5) are 0, as for 0 and 20240100, and
			// DATE_FORMAT(0.1, '%f') is 100000 (the zero date's and
			// date-time numbers' microseconds; a date number's go).
			z, ok := zeroDateNumber(int64(n))
			if f := strconv.FormatFloat(n-math.Trunc(n), 'f', 6, 64); ok && (n < 1 || n >= 101000000) && strings.HasPrefix(f, "0.") {
				z.frac = f[2:]
			}
			return z, ok
		}
		return zeroDate{}, false
	case bool:
		if !n {
			return zeroDateNumber(0) // FALSE is 0, the zero date: DAY(FALSE) is 0
		}
		return zeroDate{}, false
	case query.Decimal:
		// An exact DECIMAL is a number, never date text ('1.0000').
		return parseZeroDate(n.Float64())
	}
	s := strings.TrimSpace(ValueToStringKey(v))
	if z, ok := digitTextZeroDate(s); ok {
		return z, true // '20240100', read by str_to_datetime's part widths
	}
	if len(s) < 10 || s[4] != '-' || s[7] != '-' {
		// Other delimited forms by str_to_datetime's rules: '1.0000' is
		// 2001-00-00, '1-00-00' 0001-00-00.
		if z, _, ok := strToDatetimeParts(s); ok && (z.month == 0 || z.day == 0) {
			return z, true
		}
		return zeroDate{}, false
	}
	num := func(t string) (int, bool) {
		n, err := strconv.Atoi(t)
		return n, err == nil && n >= 0
	}
	var z zeroDate
	var ok1, ok2, ok3 bool
	z.year, ok1 = num(s[0:4])
	z.month, ok2 = num(s[5:7])
	z.day, ok3 = num(s[8:10])
	if !ok1 || !ok2 || !ok3 || z.month > 12 || z.day > 31 || (z.month != 0 && z.day != 0) {
		return zeroDate{}, false
	}
	rest := strings.TrimSpace(s[10:])
	rest = strings.TrimPrefix(rest, "T")
	if rest != "" {
		clock, frac, _ := strings.Cut(rest, ".")
		parts := strings.Split(clock, ":")
		if len(parts) != 3 {
			return zeroDate{}, false
		}
		var okh, okm, oks bool
		z.hour, okh = num(parts[0])
		z.minute, okm = num(parts[1])
		z.second, oks = num(parts[2])
		if !okh || !okm || !oks {
			return zeroDate{}, false
		}
		z.frac = frac
	}
	return z, true
}

// zeroDateNumber reads a date number (YYMMDD, YYYYMMDD, with hhmmss) with
// a zero month or day, in number_to_datetime's ranges; 0 is the zero
// date.
func zeroDateNumber(n int64) (zeroDate, bool) {
	switch {
	case n == 0:
		return zeroDate{}, true
	case n < 101:
		return zeroDate{}, false
	case n <= 691231:
		n = (n + 20000000) * 1000000
	case n < 700101:
		return zeroDate{}, false
	case n <= 991231:
		n = (n + 19000000) * 1000000
	case n < 10000101:
		return zeroDate{}, false
	case n <= 99991231:
		n *= 1000000
	case n < 101000000:
		return zeroDate{}, false
	case n <= 691231235959:
		n += 20000000000000
	case n < 700101000000:
		return zeroDate{}, false
	case n <= 991231235959:
		n += 19000000000000
	case n > 99991231235959:
		return zeroDate{}, false
	}
	z := zeroDate{
		year: int(n / 10000000000), month: int(n / 100000000 % 100), day: int(n / 1000000 % 100),
		hour: int(n / 10000 % 100), minute: int(n / 100 % 100), second: int(n % 100),
	}
	if z.month > 12 || z.day > 31 || (z.month != 0 && z.day != 0) || z.hour > 23 || z.minute > 59 || z.second > 59 {
		return zeroDate{}, false
	}
	return z, true
}

// zeroDateField answers YEAR/MONTH/DAY/DAYOFMONTH of a zero date; the
// other date parts of one are NULL.
func zeroDateField(name string, v interface{}) (interface{}, bool) {
	z, ok := parseZeroDate(v)
	if !ok {
		return nil, false
	}
	switch name {
	case "YEAR":
		return int64(z.year), true
	case "MONTH":
		return int64(z.month), true
	case "DAY", "DAYOFMONTH":
		return int64(z.day), true
	case "HOUR":
		return int64(z.hour), true
	case "MINUTE":
		return int64(z.minute), true
	case "SECOND":
		return int64(z.second), true
	case "QUARTER":
		return int64((z.month + 2) / 3), true
	}
	return nil, true
}

// formatZeroDate writes DATE_FORMAT of a zero date: numeric specifiers
// with their zero parts, NULL when the format needs a calendar. A date
// with a month and day 0 ('2000-10-00', DATE_FORMAT(1000, ...)) is the
// day before the month's first to MySQL's calendar specifiers (calc_daynr
// counts day 0 so): %W of it is the weekday of the 30th of September,
// %j 274 and %D 0th; %M names its month.
func formatZeroDate(format string, z zeroDate) interface{} {
	daynr := mysqlDayNumber(z.year, z.month, z.day)
	var b strings.Builder
	for i := 0; i < len(format); i++ {
		c := format[i]
		if c != '%' || i+1 >= len(format) {
			b.WriteByte(c)
			continue
		}
		i++
		h12 := z.hour % 12
		if h12 == 0 {
			h12 = 12
		}
		switch format[i] {
		case 'Y':
			fmt.Fprintf(&b, "%04d", z.year)
		case 'y':
			fmt.Fprintf(&b, "%02d", z.year%100)
		case 'm':
			fmt.Fprintf(&b, "%02d", z.month)
		case 'c':
			fmt.Fprintf(&b, "%d", z.month)
		case 'd':
			fmt.Fprintf(&b, "%02d", z.day)
		case 'e':
			fmt.Fprintf(&b, "%d", z.day)
		case 'H':
			fmt.Fprintf(&b, "%02d", z.hour)
		case 'k':
			fmt.Fprintf(&b, "%d", z.hour)
		case 'h', 'I':
			fmt.Fprintf(&b, "%02d", h12)
		case 'l':
			fmt.Fprintf(&b, "%d", h12)
		case 'i':
			fmt.Fprintf(&b, "%02d", z.minute)
		case 's', 'S':
			fmt.Fprintf(&b, "%02d", z.second)
		case 'f':
			b.WriteString((z.frac + "000000")[:6])
		case 'p':
			if z.hour < 12 {
				b.WriteString("AM")
			} else {
				b.WriteString("PM")
			}
		case 'T':
			fmt.Fprintf(&b, "%02d:%02d:%02d", z.hour, z.minute, z.second)
		case 'r':
			ampm := "AM"
			if z.hour >= 12 {
				ampm = "PM"
			}
			fmt.Fprintf(&b, "%02d:%02d:%02d %s", h12, z.minute, z.second, ampm)
		case '%':
			b.WriteByte('%')
		case 'b', 'M':
			if z.month == 0 {
				return nil
			}
			b.WriteString(applyMySQLDateFormat("%"+string(format[i]), time.Date(2000, time.Month(z.month), 1, 0, 0, 0, 0, time.UTC)))
		case 'D':
			fmt.Fprintf(&b, "%d%s", z.day, ordinalSuffix(z.day))
		case 'j':
			fmt.Fprintf(&b, "%03d", daynr-mysqlDayNumber(z.year, 1, 1)+1)
		case 'a', 'W', 'w':
			if z.month == 0 && z.year == 0 {
				return nil
			}
			wd := mysqlWeekday(daynr, false) // 0 is Monday
			switch format[i] {
			case 'w':
				fmt.Fprintf(&b, "%d", (wd+1)%7)
			case 'W':
				b.WriteString(boundLocale().days[wd])
			default:
				b.WriteString(boundLocale().daysShort[wd])
			}
		case 'U', 'u', 'V', 'v', 'X', 'x':
			behaviour := map[byte]int{'U': weekFirstWeekday, 'u': weekMondayFirst,
				'V': weekYear | weekFirstWeekday, 'v': weekYear | weekMondayFirst,
				'X': weekYear | weekFirstWeekday, 'x': weekYear | weekMondayFirst}[format[i]]
			week, year := mysqlCalcWeek(z.year, z.month, z.day, behaviour)
			if format[i] == 'X' || format[i] == 'x' {
				fmt.Fprintf(&b, "%04d", year)
			} else {
				fmt.Fprintf(&b, "%02d", week)
			}
		default:
			b.WriteByte(format[i])
		}
	}
	return b.String()
}

// TemporalNumber converts the value of a DATE, DATETIME, TIMESTAMP or
// TIME column to the number MySQL uses in arithmetic
// (query.TemporalNumberEvaluator): '2024-03-05' is 20240305,
// '2024-03-05 10:11:12' is 20240305101112, '10:11:12' is 101112; a
// fraction is kept ('...12.5' is 20240305101112.5). Date-shaped strings
// that are not such columns keep their leading number.
func (ctx *EvalContext) TemporalNumber(e query.Expression, v interface{}) (interface{}, bool) {
	var s string
	switch x := v.(type) {
	case string:
		s = x
	case StringBox:
		s = x.String()
	default:
		return v, false
	}
	if n, ok := ctx.mixedExtremeNumber(e, s); ok {
		return n, true
	}
	base := ctx.temporalExprBase(e, s)
	if base == "" {
		return v, false
	}
	if n, ok := temporalTextNumber(s, base == "TIME"); ok {
		return n, true
	}
	return v, false
}

// mixedExtremeNumber is the number of GREATEST/LEAST of a DATE/DATETIME
// argument and a non-temporal one, whose value s is the chosen argument
// as written: MySQL compares them as date-times and reads the result as
// a DOUBLE, a value that names no date being 0 (LEAST(2.5, d) + 0 is 0,
// GREATEST(2.5, d) + 0 the date's 20240131000000 without the 2.5's
// digit).
func (ctx *EvalContext) mixedExtremeNumber(e query.Expression, s string) (interface{}, bool) {
	fc, ok := e.(*query.FunctionCall)
	if !ok || !(strings.EqualFold(fc.Name, "GREATEST") || strings.EqualFold(fc.Name, "LEAST")) {
		return nil, false
	}
	date, other := false, false
	for _, a := range fc.Args {
		if _, null := a.(*query.NullLiteral); null {
			continue
		}
		switch ctx.temporalExprBase(a, s) {
		case "DATE", "DATETIME", "TIMESTAMP":
			date = true
		case "TIME":
			return nil, false
		default:
			other = true
		}
	}
	if !date || !other {
		return nil, false
	}
	if temporalShapeBase(s) == "" {
		return float64(0), true
	}
	n, ok := temporalTextNumber(s, false)
	if !ok {
		return float64(0), true
	}
	switch x := n.(type) {
	case int64:
		return float64(x), true
	case float64:
		return x, true
	case query.Decimal:
		if f, err := strconv.ParseFloat(string(x), 64); err == nil {
			return f, true
		}
	}
	return n, true
}

// temporalTextNumber is the number MySQL reads a DATE, DATETIME,
// TIMESTAMP or TIME value s as: its digits, a TIME's sign and any
// fraction kept ('2024-03-05 10:11:12.5' is 20240305101112.5).
func temporalTextNumber(s string, isTime bool) (interface{}, bool) {
	whole, frac, _ := strings.Cut(strings.TrimSpace(s), ".")
	digits := strings.Map(func(r rune) rune {
		if r >= '0' && r <= '9' {
			return r
		}
		if r == '-' && isTime {
			return r
		}
		return -1
	}, whole)
	if digits == "" {
		return nil, false
	}
	if frac != "" {
		// 20240101000000.123456 has more digits than a float64 holds.
		if d, ok := query.ParseExactDecimal(digits + "." + frac); ok {
			return d, true
		}
		if f, err := strconv.ParseFloat(digits+"."+frac, 64); err == nil {
			return f, true
		}
		return nil, false
	}
	n, err := strconv.ParseInt(digits, 10, 64)
	if err != nil {
		return nil, false
	}
	return n, true
}

// temporalExprBase is MySQL's temporal type of e, whose value is s: DATE,
// DATETIME, TIMESTAMP or TIME for such column references (and MIN/MAX of
// them); for temporal functions and casts DATETIME or TIME by the shape of
// s (a date counts as DATETIME); "" for anything else.
func (ctx *EvalContext) temporalExprBase(e query.Expression, s string) string {
	var col *ColumnDef
	base := ""
	switch x := e.(type) {
	case *query.StringLiteral:
		// MIN/MAX/ANY_VALUE of a TIME column substituted into a grouped
		// row keep the column's type (DATE/DATETIME values are dates as
		// text already).
		if y := x.Source; y != nil && len(y.Args) == 1 && extremeAggregates[strings.ToUpper(y.Name)] && !x.Hex {
			if ctx.temporalExprBase(y.Args[0], s) == "TIME" {
				return "TIME"
			}
		}
		return ""

	case *query.SubqueryExpr:
		// (SELECT d FROM t ...) has d's type: compared with a number or
		// in arithmetic it is its number.
		if ctx.subqueryTemporalType(x.Query) == "" {
			return ""
		}
		return temporalShapeBase(s)
	case *query.Identifier:
		col = ctx.columnNamed("", x.Name)
	case *query.QualifiedIdentifier:
		col = ctx.columnNamed(x.Table, x.Column)
	case *query.BinaryExpr:
		// d + INTERVAL 1 DAY has d's type, or DATETIME with a time unit.
		_, l := x.Left.(*query.IntervalExpr)
		_, r := x.Right.(*query.IntervalExpr)
		if !l && !r {
			return ""
		}
		return temporalShapeBase(s)
	case *query.CaseExpr:
		branches := make([]query.Expression, 0, len(x.Whens)+1)
		for _, w := range x.Whens {
			if w != nil {
				branches = append(branches, w.Result)
			}
		}
		if x.Else != nil {
			branches = append(branches, x.Else)
		}
		return ctx.branchTemporalBase(branches, s, true)
	case *query.CastExpr, *query.FunctionCall:
		// NOW() + 0, CURDATE() + 0, SEC_TO_TIME(2378) + 0 and CAST(... AS
		// DATETIME) + 0: a temporal function's or cast's value is its
		// number too (MySQL types it DATE, DATETIME or TIME).
		switch y := x.(type) {
		case *query.FunctionCall:
			switch strings.ToUpper(y.Name) {
			case "IF":
				if len(y.Args) == 3 {
					return ctx.branchTemporalBase(y.Args[1:], s, true)
				}
			case "IFNULL", "COALESCE":
				// These convert a number next to a temporal value to the
				// string result: IFNULL(t, 2) + 0 is 10 for t 10:00:00.
				return ctx.branchTemporalBase(y.Args, s, false)
			case "GREATEST", "LEAST":
				// With a DATE/DATETIME argument they return that type
				// (query.temporalExtreme): GREATEST(d, 20250101) + 0 is
				// 20250101.
				times := 0
				for _, a := range y.Args {
					if _, null := a.(*query.NullLiteral); null {
						continue
					}
					switch ctx.temporalExprBase(a, s) {
					case "DATE", "DATETIME", "TIMESTAMP":
						return temporalShapeBase(s)
					case "TIME":
						times++
						continue
					}
					times = -len(y.Args) // another argument: compared as strings
				}
				if times > 0 {
					// Of TIME values only they return a TIME: GREATEST(a,
					// b) + 0 is 100 for '00:01:00'.
					return "TIME"
				}
				return ""
			}
			if up := strings.ToUpper(y.Name); (up == "MIN" || up == "MAX" || up == "ANY_VALUE") && len(y.Args) == 1 {
				// MAX(d) + 0: the aggregate has its column's type.
				return ctx.temporalExprBase(y.Args[0], s)
			}
			if !temporalResultFunctions[strings.ToUpper(y.Name)] {
				return ""
			}
		case *query.CastExpr:
			switch strings.ToUpper(y.TypeName) {
			case "DATE", "DATETIME", "TIMESTAMP", "TIME":
			default:
				return ""
			}
		}
		if base = temporalShapeBase(s); base == "" {
			return ""
		}
	}
	if base == "" {
		if col == nil || col.SQLType == "" {
			return ""
		}
		base = strings.ToUpper(strings.TrimSpace(col.SQLType))
		if i := strings.IndexAny(base, "( "); i >= 0 {
			base = base[:i]
		}
	}
	switch base {
	case "DATE", "DATETIME", "TIMESTAMP", "TIME":
		return base
	}
	return ""
}

// branchTemporalBase is the temporal type of an IF/CASE/IFNULL/COALESCE
// value s whose branches are temporal expressions, numbers or NULL: MySQL
// reads the chosen branch's own number, so ABS(IF(c, TIME('10:00:00'),
// 1)) is 100000 (it read '10:00:00' as 10). A string branch makes the
// result a string, read by its leading number, and so does a number
// branch of IFNULL/COALESCE (numbers false). IF/CASE (numbers true) read
// the chosen branch alone, so other branches that cannot have given s
// (arithmetic, a string literal of another value) do not count:
// IF(1, LAST_DAY(d), NULL & 2.5) + 0 is 20240229.
func (ctx *EvalContext) branchTemporalBase(branches []query.Expression, s string, numbers bool) string {
	if s == "" {
		return ""
	}
	temporal := false
	for _, b := range branches {
		switch x := b.(type) {
		case *query.NullLiteral:
			continue
		case *query.NumberLiteral, *query.BooleanLiteral:
			if numbers {
				continue
			}
			return ""
		case *query.StringLiteral:
			if numbers && x.Value != s {
				continue
			}
		}
		if ctx.temporalExprBase(b, s) == "" {
			if x, isBinary := b.(*query.BinaryExpr); numbers && isBinary && x.Operator != query.TokenConcat {
				continue // a number, or a predicate's truth value
			}
			if x, isCall := b.(*query.FunctionCall); numbers && isCall && query.NumericResultFunction(x.Name) {
				continue // IF(c, ADDTIME(t, 1e3), MOD(5, '12x')) / 1 reads the time's number
			}
			return ""
		}
		temporal = true
	}
	if !temporal {
		return ""
	}
	return temporalShapeBase(s)
}

// TemporalType implements query.TemporalTypeEvaluator: the temporal type
// of e (a column, a temporal function or CAST, MIN/MAX of one), with a
// date-shaped value without a time read as a DATE.
func (ctx *EvalContext) TemporalType(e query.Expression, v interface{}) string {
	var s string
	switch x := v.(type) {
	case string:
		s = x
	case StringBox:
		s = x.String()
	default:
		if _, isNumber := v.(int64); !isNumber {
			return ""
		}
	}
	base := ctx.temporalExprBase(e, s)
	if base == "DATETIME" && s != "" && !strings.Contains(strings.TrimSpace(s), " ") {
		if _, isCol := e.(*query.Identifier); !isCol {
			if _, isQCol := e.(*query.QualifiedIdentifier); !isQCol {
				return "DATE" // CURDATE(), DATE(x): date-shaped without a time
			}
		}
	}
	return base
}

// temporalShapeBase is DATETIME for a date-shaped s (with or without a
// time), TIME for a time-shaped one, else "".
func temporalShapeBase(s string) string {
	switch t := strings.TrimSpace(s); {
	case temporalDateShape.MatchString(t):
		return "DATETIME"
	case temporalTimeShape.MatchString(t):
		return "TIME"
	}
	return ""
}

// TemporalJSONValue returns v, the value of e, as MySQL embeds a DATETIME,
// TIMESTAMP or TIME value in JSON (query.TemporalJSONEvaluator): with six
// fractional digits, JSON_OBJECT('t', dt) is {"t": "2024-01-05
// 10:00:00.000000"}. DATE values and other expressions are left alone.
func (ctx *EvalContext) TemporalJSONValue(e query.Expression, v interface{}) (interface{}, bool) {
	var s string
	switch x := v.(type) {
	case string:
		s = x
	case StringBox:
		s = x.String()
	default:
		return v, false
	}
	t := strings.TrimSpace(s)
	if !temporalTimeShape.MatchString(t) && !(temporalDateShape.MatchString(t) && strings.Contains(t, " ")) {
		return v, false
	}
	if ctx.temporalExprBase(e, t) == "" || query.UntypedAddTime(e) {
		return v, false // ADDTIME('10:00:00', '1:00') is a string: "11:00:00"
	}
	if fc, ok := e.(*query.FunctionCall); ok && (strings.EqualFold(fc.Name, "GREATEST") || strings.EqualFold(fc.Name, "LEAST")) {
		for _, a := range fc.Args {
			if _, null := a.(*query.NullLiteral); !null && ctx.temporalExprBase(a, "") == "" {
				// GREATEST(d, 0) of a date and a non-date carries the
				// function's own digits (none here), not six:
				// JSON_ARRAY(GREATEST(d, 0)) is ["2024-01-31 00:00:00"].
				return t, true
			}
		}
	}
	whole, frac, _ := strings.Cut(t, ".")
	if len(frac) < 6 {
		frac += strings.Repeat("0", 6-len(frac))
	}
	return whole + "." + frac, true
}

// temporalColumnBase is the base declared type of a DATE, DATETIME or
// TIMESTAMP column ("" otherwise).
func temporalColumnBase(col *ColumnDef) string {
	if col == nil || col.SQLType == "" {
		return ""
	}
	base := strings.ToUpper(strings.TrimSpace(col.SQLType))
	if i := strings.IndexAny(base, "( "); i >= 0 {
		base = base[:i]
	}
	switch base {
	case "DATE", "DATETIME", "TIMESTAMP":
		return base
	}
	return ""
}

// temporalFromNumber reads a number compared with a DATE, DATETIME or
// TIMESTAMP column as MySQL does, as a date number (20240131,
// 20240131101112, 240131; 0 the zero date): d = 20240131 compares d with
// '2024-01-31'.
// ok is false for other columns and for numbers that are no date.
func temporalFromNumber(col *ColumnDef, v interface{}) (string, bool) {
	var n int64
	switch x := v.(type) {
	case int64:
		n = x
	case float64:
		if x != math.Trunc(x) || x < 0 || x > 99991231235959 {
			return "", false
		}
		n = int64(x)
	default:
		return "", false
	}
	base := temporalColumnBase(col)
	if base == "" || n < 0 {
		return "", false
	}
	if n == 0 {
		// 0 is the zero date, as MySQL reads it next to a date column
		// (d = 0 found no row through an index on d, and made d IN
		// (0, 20240102) compare no item as a date).
		if base == "DATE" {
			return "0000-00-00", true
		}
		return withColumnFraction(col, "0000-00-00 00:00:00"), true
	}
	t, ok := mysqlDateNumber(strconv.FormatInt(n, 10))
	if !ok {
		return "", false
	}
	if base == "DATE" {
		return t.Format("2006-01-02"), true
	}
	return withColumnFraction(col, t.Format("2006-01-02 15:04:05")), true
}

// fractionalTemporalNumber reads a date-time number with a fraction
// (20240131101112.5, an exact DECIMAL past a double's digits too; a date
// number's fraction is dropped) compared with or looked up in a DATETIME
// or TIMESTAMP column as the column's value it names: rounded to the
// column's fractional digits, as MySQL converts a number constant to the
// column's type (d = 20240131101112.4999 holds for a DATETIME(3) '...
// 12.500'; such numbers matched no row). ok is false for other values
// and columns.
func fractionalTemporalNumber(col *ColumnDef, v interface{}) (string, bool) {
	var text string
	switch x := v.(type) {
	case query.Decimal:
		text = string(x)
		if !strings.Contains(text, ".") {
			return "", false
		}
	case float64:
		if x == math.Trunc(x) || x < 0 || math.IsInf(x, 0) || math.IsNaN(x) {
			return "", false
		}
		text = strconv.FormatFloat(x, 'f', -1, 64)
	default:
		return "", false
	}
	if base := temporalColumnBase(col); base != "DATETIME" && base != "TIMESTAMP" {
		return "", false
	}
	t, ok := fractionalDateNumber(text)
	if !ok {
		return "", false
	}
	fsp := declaredLimitsFor(col.SQLType).datetimeFSP
	t = t.Round(time.Duration(math.Pow10(9 - fsp)))
	if fsp == 0 {
		return t.Format("2006-01-02 15:04:05"), true
	}
	return t.Format("2006-01-02 15:04:05." + strings.Repeat("0", fsp)), true
}

// withColumnFraction is the date-time text s with the fractional digits
// col stores: a DATETIME(2) holds the zero date as '0000-00-00
// 00:00:00.00', which d = 0 compared with '0000-00-00 00:00:00' as text.
func withColumnFraction(col *ColumnDef, s string) string {
	if l := declaredLimitsFor(col.SQLType); l.temporal == temporalDatetime || l.temporal == temporalTimestamp {
		if a, ok := alignFraction(s, l.datetimeFSP); ok {
			return a
		}
	}
	return s
}

// TemporalComparand implements query.TemporalComparisonEvaluator: other, a
// number compared with the DATE/DATETIME/TIMESTAMP column reference col,
// as the date it names; when it names no date, the column's value is
// compared as its number instead (colVal returned converted).
func (ctx *EvalContext) TemporalComparand(col query.Expression, colVal, other interface{}) (interface{}, interface{}, bool) {
	return ctx.TemporalComparandOf(col, colVal, other, true)
}

// TemporalBoundOf implements query.TemporalBoundEvaluator: as
// TemporalComparandOf, but a date compared with a TIME column is the
// TIME its leading digits name ('2024-01-01' is 00:20:24), as MySQL
// converts a BETWEEN bound.
func (ctx *EvalContext) TemporalBoundOf(col query.Expression, colVal, other interface{}, constant bool) (interface{}, interface{}, bool) {
	if s, isText := other.(string); isText && constant && dateOnlyText.MatchString(s) {
		if def := ctx.columnOf(col); def != nil && def.SQLType != "" {
			if l := declaredLimitsFor(def.SQLType); l.isTime {
				lead := strings.TrimSpace(s)
				lead = lead[:strings.IndexByte(lead, '-')]
				if t, ok := timeComparandOf(lead, l.timeFSP, true); ok {
					return colVal, t, true
				}
			}
		}
	}
	return ctx.TemporalComparandOf(col, colVal, other, constant)
}

// TemporalColumnFrac implements query.TemporalFracEvaluator: the
// fractional digits of a DATE/DATETIME/TIMESTAMP/TIME column.
func (ctx *EvalContext) TemporalColumnFrac(e query.Expression) (int, bool) {
	def := ctx.columnOf(e)
	if def == nil || def.SQLType == "" {
		return 0, false
	}
	t := declaredTemporal(def.SQLType)
	switch t.kind {
	case "DATE":
		return 0, true
	case "DATETIME", "TIME":
		return t.fsp, true
	}
	return 0, false
}

// noDateTextComparand is the zero date for another column's text that
// names no date, compared with a DATE/DATETIME/TIMESTAMP column: MySQL
// converts the text to the column's type, and 'abc' or '9' become the
// zero date (s >= d is false, s < d true).
func (ctx *EvalContext) noDateTextComparand(col query.Expression, other interface{}) (interface{}, bool) {
	var text string
	switch x := other.(type) {
	case string:
		text = x
	case StringBox:
		text = x.String()
	default:
		return nil, false
	}
	def := ctx.columnOf(col)
	base := temporalColumnBase(def)
	if base == "" {
		return nil, false
	}
	if temporalTimeShape.MatchString(strings.TrimSpace(text)) {
		return nil, false // a TIME value: today's date-time (timeBesideDate)
	}
	if _, ok := textDateOperand(text, declaredLimitsFor(def.SQLType)); ok {
		return nil, false
	}
	if canonicalDateText(strings.TrimLeft(text, " ")) {
		return nil, false
	}
	if _, ok := textDateOperand(text, declaredLimitsFor("DATE")); ok {
		return nil, false // a date compared with a DATETIME is its midnight
	}
	if base == "DATE" {
		return "0000-00-00", true
	}
	return "0000-00-00 00:00:00", true
}

// columnOf is the column definition a column reference names.
func (ctx *EvalContext) columnOf(col query.Expression) *ColumnDef {
	switch x := col.(type) {
	case *query.Identifier:
		return ctx.columnNamed("", x.Name)
	case *query.QualifiedIdentifier:
		return ctx.columnNamed(x.Table, x.Column)
	}
	return nil
}

// TemporalComparandOf implements query.TemporalOperandEvaluator: as
// TemporalComparand, told whether other is a constant. Only a constant is
// converted to a TIME column's digits; another column's value keeps its
// own (a TIME '10:00:01' is not a TIME(1) '10:00:00.5').
func (ctx *EvalContext) TemporalComparandOf(col query.Expression, colVal, other interface{}, constant bool) (interface{}, interface{}, bool) {
	if ctx.Catalog != nil && ctx.Catalog.yearColumns.Load() {
		if y, ok := ctx.yearComparand(col, other); ok {
			return colVal, y, true
		}
	}
	if !constant {
		if v, ok := ctx.noDateTextComparand(col, other); ok {
			return colVal, v, true
		}
	}
	timeOperand, isoOperand := false, false
	switch x := other.(type) {
	case int64, float64, query.Decimal:
		// An exact DECIMAL too: 20240131101112.123456 has more digits
		// than a double, and compared with the column's text as a
		// number it matched nothing.
		timeOperand = ctx.Catalog != nil && ctx.Catalog.timeColumns.Load()
	case string:
		// A string compared with a TIME column (only once some table has
		// one), or an ISO date-time ('2024-05-06T07:08:09') compared with
		// a DATE/DATETIME/TIMESTAMP column; only strings that may be
		// either, so other string comparisons pay nothing.
		if !mayBeTimeText(x) {
			return colVal, other, false
		}
		timeOperand = ctx.Catalog != nil && ctx.Catalog.timeColumns.Load()
		// A canonical date-time is aligned to the column's fractional
		// digits ('... 09' against a DATETIME(3)'s '... 09.000').
		isoOperand = looseTemporalText(x) || (len(x) >= 19 && canonicalDateText(x))
		if !timeOperand && !isoOperand {
			return colVal, other, false
		}
	default:
		return colVal, other, false
	}
	var def *ColumnDef
	switch x := col.(type) {
	case *query.Identifier:
		def = ctx.columnNamed("", x.Name)
	case *query.QualifiedIdentifier:
		def = ctx.columnNamed(x.Table, x.Column)
	case *query.CastExpr, *query.FunctionCall, *query.BinaryExpr, *query.SubqueryExpr:
		return ctx.temporalExprComparand(col, colVal, other)
	}
	if timeOperand && def != nil && def.SQLType != "" {
		if l := declaredLimitsFor(def.SQLType); l.isTime {
			if _, isText := other.(string); isText && !constant {
				// Another column's text is compared as a string, as MySQL
				// compares a TIME (no date) with a string that is no
				// constant: a TIME '10:00:00' is not a VARCHAR
				// '10:00:00.000'.
				return colVal, other, false
			}
			if t, ok := timeComparandOf(other, l.timeFSP, constant); ok {
				return colVal, t, true
			}
			return colVal, other, false
		}
	}
	if isoOperand && temporalColumnBase(def) != "" {
		// The column holds canonical 'YYYY-MM-DD hh:mm:ss' text: compare
		// with a date written another way ('2024-05-06T07:08:09',
		// '2001-2-5', '20010205', '01/04/14') in that form, as MySQL
		// converts the string to the column's type.
		l := declaredLimitsFor(def.SQLType)
		if !constant {
			// Another column's text: a DATE reads its date only.
			if v, ok := textDateOperand(other.(string), l); ok {
				return colVal, v, true
			}
		} else if v, ok := canonicalTemporalText(other.(string), l); ok {
			return colVal, v, true
		}
	}
	if _, isText := other.(string); isText {
		return colVal, other, false
	}
	if temporalColumnBase(def) == "" {
		return colVal, other, false
	}
	if t, ok := temporalFromNumber(def, other); ok {
		return colVal, t, true
	}
	if t, ok := fractionalTemporalNumber(def, other); ok {
		return colVal, t, true
	}
	if v, ok := ctx.TemporalNumber(col, colVal); ok {
		return v, other, true
	}
	return colVal, other, false
}

// temporalExprComparand is TemporalComparand for a temporal expression
// (CAST AS DATE, DATE(), CURDATE(), d + INTERVAL ...) compared with a
// number: MySQL compares the expression as its number (YYYYMMDD,
// YYYYMMDDhhmmss, hhmmss), so DATE('2024-01-01') = 20240101 and
// CAST('10:00:00' AS TIME) = 100000 are true, while CAST('2024-01-01' AS
// DATETIME) = 20240101 is false (only a column reads the number as a
// date). The date text was compared with the number as a string.
func (ctx *EvalContext) temporalExprComparand(e query.Expression, v, other interface{}) (interface{}, interface{}, bool) {
	switch other.(type) {
	case int64, float64:
	default:
		return v, other, false
	}
	if n, ok := ctx.TemporalNumber(e, v); ok {
		return n, other, true
	}
	return v, other, false
}

// temporalResultFunctions return DATE, DATETIME or TIME values, which
// arithmetic reads as numbers (TemporalNumber).
var temporalResultFunctions = map[string]bool{
	"NOW": true, "SYSDATE": true, "CURRENT_TIMESTAMP": true, "LOCALTIME": true,
	"LOCALTIMESTAMP": true, "UTC_TIMESTAMP": true, "CURDATE": true, "CURRENT_DATE": true,
	"UTC_DATE": true, "CURTIME": true, "CURRENT_TIME": true, "UTC_TIME": true,
	"SEC_TO_TIME": true, "MAKETIME": true, "MAKEDATE": true, "TIME": true, "DATE": true,
	"TIMESTAMP": true, "FROM_UNIXTIME": true, "FROM_DAYS": true, "STR_TO_DATE": true,
	"DATE_ADD": true, "DATE_SUB": true, "ADDDATE": true, "SUBDATE": true, "ADDTIME": true,
	"SUBTIME": true, "TIMEDIFF": true, "LAST_DAY": true, "CONVERT_TZ": true,
}

var (
	temporalDateShape = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}( \d{2}:\d{2}:\d{2}(\.\d+)?)?$`)
	temporalTimeShape = regexp.MustCompile(`^-?\d+:\d{2}:\d{2}(\.\d+)?$`)
)

// looseTemporalText reports whether s may be a date or date-time written
// other than canonically ('2001-2-5', '2001/02/05', '20010205',
// '2024-05-06T07:08:09'): canonical text compares as it is, and other
// strings are not looked at further.
func looseTemporalText(s string) bool {
	if len(s) > 1 && s[0] == ' ' {
		t := strings.TrimLeft(s, " ")
		return t != "" && t[0] >= '0' && t[0] <= '9' // str_to_datetime skips leading spaces
	}
	if s == "" || s[0] < '0' || s[0] > '9' || canonicalDateText(s) {
		return false
	}
	if strings.ContainsAny(s, "-/:.T") || truncatedDatetimeRe.MatchString(s) {
		return true
	}
	// Compact digits, read by str_to_datetime's part widths
	// (temporalFromDigitText): '12121' is 2012-12-01; under five digits
	// they make fewer than three parts.
	if len(s) < 5 {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// canonicalDateText reports whether s is 'YYYY-MM-DD' or 'YYYY-MM-DD
// hh:mm:ss[.frac]' (temporalDateShape), checked byte by byte: it runs for
// every comparison of a string with a column.
func canonicalDateText(s string) bool {
	digits := func(from, to int) bool {
		for i := from; i < to; i++ {
			if s[i] < '0' || s[i] > '9' {
				return false
			}
		}
		return true
	}
	if len(s) < 10 || !digits(0, 4) || s[4] != '-' || !digits(5, 7) || s[7] != '-' || !digits(8, 10) {
		return false
	}
	if len(s) == 10 {
		return true
	}
	if len(s) < 19 || s[10] != ' ' || !digits(11, 13) || s[13] != ':' || !digits(14, 16) || s[16] != ':' || !digits(17, 19) {
		return false
	}
	return len(s) == 19 || (len(s) > 20 && s[19] == '.' && digits(20, len(s)))
}

// canonicalTemporalText converts s, compared with a DATE, DATETIME or
// TIMESTAMP column of limits l, to the column's canonical text: the
// date-time ('2001-02-05 10:00:00'), or for a DATE column the date when
// the time is midnight (a DATE equals only a midnight date-time). ok is
// false when s is canonical already or names no date.
func canonicalTemporalText(s string, l *declaredLimits) (string, bool) {
	if len(s) > 1 && s[0] == ' ' {
		// str_to_datetime skips leading spaces (' 2012-12-01').
		if t := strings.TrimLeft(s, " "); t != "" && t[0] >= '0' && t[0] <= '9' {
			if out, ok := canonicalTemporalText(t, l); ok {
				return out, true
			}
			if canonicalDateText(t) {
				return t, true
			}
		}
	}
	if l != nil && (l.temporal == temporalDatetime || l.temporal == temporalTimestamp) && len(s) >= 19 && canonicalDateText(s) {
		return alignFraction(s, l.datetimeFSP)
	}
	if l == nil || l.temporal == 0 || !looseTemporalText(s) {
		return "", false
	}
	fsp := l.datetimeFSP
	if l.temporal == temporalDate {
		fsp = 6
	}
	v, err := normalizeTemporalValue(s, temporalDatetime, fsp)
	if err != nil {
		t, ok := parseTruncatedDatetime(s)
		if !ok {
			return "", false
		}
		// A delimited date with junk after it is read up to the junk
		// ('2024-01-01 junk', '2024@01@01'), as MySQL converts it.
		v = t.Format("2006-01-02 15:04:05.999999")
		if l.temporal != temporalDate {
			if aligned, changed := alignFraction(v.(string), l.datetimeFSP); changed {
				v = aligned
			}
		}
	}
	text, ok := v.(string)
	if !ok {
		return "", false
	}
	if l.temporal == temporalDate {
		if date, rest, found := strings.Cut(text, " "); found && strings.Trim(rest, "0:.") == "" {
			return date, true
		}
	}
	return text, true
}

// alignFraction writes a canonical 'YYYY-MM-DD hh:mm:ss[.frac]' text with
// the fractional digits of a DATETIME(fsp)/TIMESTAMP(fsp) column, which
// stores exactly fsp of them, so the texts compare as the times do:
// '... 09' and '... 09.12300' equal a DATETIME(3)'s '... 09.000' and
// '... 09.123', as in MySQL (they compared as text and never matched).
// Non-zero digits past fsp are kept: MySQL compares at full precision, so
// '... 09.1234' equals no DATETIME(3) value, and its text still orders
// right against the stored ones. ok is false when the text needs no
// change.
func alignFraction(s string, fsp int) (string, bool) {
	whole, frac := s[:19], ""
	if len(s) > 20 {
		frac = s[20:]
	}
	switch {
	case len(frac) == fsp:
		return "", false
	case len(frac) < fsp:
		return whole + "." + frac + strings.Repeat("0", fsp-len(frac)), true
	case strings.Trim(frac[fsp:], "0") != "":
		return "", false
	case fsp == 0:
		return whole, true
	}
	return whole + "." + frac[:fsp], true
}

// mayBeTimeText reports whether s could be a TIME value: it starts with a
// digit, or a minus sign and a digit.
func mayBeTimeText(s string) bool {
	s = strings.TrimPrefix(strings.TrimSpace(s), "-")
	return s != "" && s[0] >= '0' && s[0] <= '9'
}

// timeComparand is v, compared with a TIME(fsp) column, in the column's
// stored form ('4:3:2' and 40302 are 04:03:02), so that equality, IN and
// ranges compare as MySQL compares TIME values: TIME columns hold
// canonical [-]HH:MM:SS[.frac] text. A value with more fractional digits
// than fsp is rounded to fsp (truncated under TIME_TRUNCATE_FRACTIONAL),
// as MySQL converts it to the column's type. ok is false for a value that
// is no time.
func timeComparand(v interface{}, fsp int) (string, bool) {
	return timeComparandOf(v, fsp, true)
}

// timeComparandOf is timeComparand for a constant v; another value keeps
// the fractional digits it has past fsp, so it equals no stored value.
// dateOnlyText is a date without a time ('2024-01-01').
var dateOnlyText = regexp.MustCompile(`^\s*\d{2,4}-\d{1,2}-\d{1,2}\s*$`)

func timeComparandOf(v interface{}, fsp int, constant bool) (string, bool) {
	var d time.Duration
	var ok bool
	switch x := v.(type) {
	case string:
		if constant && dateOnlyText.MatchString(x) {
			// A date is no TIME constant: MySQL compares the column with
			// it as text (TIME '10:30:00' < '2024-01-01'; it was read as
			// 00:00:00).
			return "", false
		}
		d, ok = parseTimeValue(x)
	case int64, float64:
		d, ok = parseTimeValue(x)
	case query.Decimal:
		d, ok = parseTimeValue(string(x))
	}
	if !ok {
		return "", false
	}
	// MySQL converts the constant to the column's TIME(fsp): t1 =
	// '10:00:00.47' holds for a TIME(1) '10:00:00.5' (it matched nothing).
	unit := time.Duration(math.Pow10(9 - fsp))
	switch {
	case !constant:
		if d != d.Truncate(unit) {
			fsp = 6
		}
	case boundSQLModeFlags().TimeTruncateFractional:
		d = d.Truncate(unit)
	default:
		d = d.Round(unit)
	}
	if d > maxTimeValue || d < -maxTimeValue {
		return "", false
	}
	return formatTimeColumn(d, fsp), true
}

// yearComparand converts a constant compared with a YEAR column to the
// year it names, as MySQL converts it to the column's type: 24 and '24'
// are 2024, 70 is 1970, the string '0' is 2000 and the number 0 the zero
// year (a YEAR column = 24 found no row). ok is false when col is no YEAR
// column or other names no other year.
func (ctx *EvalContext) yearComparand(col query.Expression, other interface{}) (int64, bool) {
	switch other.(type) {
	case int64, float64, string:
	default:
		return 0, false
	}
	var def *ColumnDef
	switch x := col.(type) {
	case *query.Identifier:
		def = ctx.columnNamed("", x.Name)
	case *query.QualifiedIdentifier:
		def = ctx.columnNamed(x.Table, x.Column)
	}
	if def == nil || def.SQLType == "" || !declaredLimitsFor(def.SQLType).isYear {
		return 0, false
	}
	return yearOfConstant(other)
}

// yearOfConstant is the year a constant compared with a YEAR column
// names when that differs from its number (24 is 2024, '0' is 2000);
// ok is false otherwise.
func yearOfConstant(v interface{}) (int64, bool) {
	var n int64
	switch x := v.(type) {
	case int64:
		n = x
	case float64:
		if x != math.Trunc(x) || math.Abs(x) > 1e4 {
			return 0, false
		}
		n = int64(x)
	case string:
		t := strings.TrimSpace(x)
		if t == "" || len(t) > 4 {
			return 0, false
		}
		p, err := strconv.ParseInt(t, 10, 64)
		if err != nil {
			return 0, false
		}
		if p == 0 && len(t) <= 2 {
			return 2000, true
		}
		n = p
	default:
		return 0, false
	}
	y, err := yearColumnValue(n)
	if err != nil || y == n {
		return 0, false
	}
	return y, true
}

// TimeAsDatetime implements query.TimeAsDatetimeEvaluator: a TIME value as
// the date-time it is on the statement's day (past 24 hours on later days,
// negative ones on earlier days), as MySQL converts a TIME to DATETIME.
func (ctx *EvalContext) TimeAsDatetime(v interface{}) (string, bool) {
	t, ok := timeOnStatementDay(v)
	if !ok {
		return "", false
	}
	// The TIME's fractional digits stay (TIME(3) is DATETIME(3)):
	// SEC_TO_TIME('100') + INTERVAL 1 DAY keeps six zeros.
	if n := fractionDigits(ValueToStringKey(v)); n > 0 && t.Nanosecond()%int(math.Pow10(9-min(n, 6))) == 0 {
		return t.Format("2006-01-02 15:04:05." + strings.Repeat("0", min(n, 6))), true
	}
	return t.Format("2006-01-02 15:04:05.999999"), true
}

// timeOnStatementDay is a TIME value as the instant it is on the
// statement's day (past 24 hours on later days, negative ones on earlier
// days).
func timeOnStatementDay(v interface{}) (time.Time, bool) {
	d, ok := parseTimeValue(v)
	if !ok {
		return time.Time{}, false
	}
	now := clockNow()
	day := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)
	return day.Add(d), true
}

// RefusedZeroDateText implements query.ZeroDateTextEvaluator.
func (ctx *EvalContext) RefusedZeroDateText(e query.Expression, v interface{}) bool {
	if !arithmeticText(v) {
		return false
	}
	mode, bound := zeroDateModeBound()
	if !bound || !mode.noZeroDate {
		return false
	}
	z, ok := parseZeroDate(v)
	if !ok || z.year != 0 || z.month != 0 || z.day != 0 || z.hour != 0 || z.minute != 0 || z.second != 0 || strings.Trim(z.frac, "0") != "" {
		return false
	}
	s := ValueToStringKey(v)
	if ctx.temporalExprBase(e, s) != "" {
		return false // a DATE/DATETIME column's zero date
	}
	noteConversion(fmt.Errorf("Incorrect datetime value: '%s'", s)) //nolint:staticcheck // MySQL's message (1292)
	return true
}

// ordinalSuffix is the English suffix of a day number (%D).
func ordinalSuffix(day int) string {
	if day >= 10 && day <= 19 {
		return "th"
	}
	switch day % 10 {
	case 1:
		return "st"
	case 2:
		return "nd"
	case 3:
		return "rd"
	}
	return "th"
}

// MySQL's week_behaviour flags for calc_week.
const (
	weekMondayFirst  = 1
	weekYear         = 2
	weekFirstWeekday = 4
)

// mysqlDaysInYear is calc_days_in_year over MySQL's unsigned year.
func mysqlDaysInYear(year uint32) int {
	if year&3 == 0 && (year%100 != 0 || (year%400 == 0 && year != 0)) {
		return 366
	}
	return 365
}

// mysqlCalcWeek is MySQL's calc_week with its unsigned arithmetic, for
// dates with a zero part: DATE_FORMAT(0, '%U') is 613566757 (the zero
// date's day number 0 lies before its year's first day) and
// DATE_FORMAT('0000-01-00', '%X') 4294967295 (the year before 0).
func mysqlCalcWeek(year, month, day, behaviour int) (week, outYear uint32) {
	daynr := int64(mysqlDayNumber(year, month, day))
	first := int64(mysqlDayNumber(year, 1, 1))
	mondayFirst := behaviour&weekMondayFirst != 0
	inWeekYear := behaviour&weekYear != 0
	firstWeekday := behaviour&weekFirstWeekday != 0
	weekday := mysqlWeekday(int(first), !mondayFirst)
	y := uint32(year)
	if month == 1 && day <= 7-weekday {
		if !inWeekYear && ((firstWeekday && weekday != 0) || (!firstWeekday && weekday >= 4)) {
			return 0, y
		}
		inWeekYear = true
		y--
		days := mysqlDaysInYear(y)
		first -= int64(days)
		weekday = (weekday + 53*7 - days) % 7
	}
	var days uint32
	if (firstWeekday && weekday != 0) || (!firstWeekday && weekday >= 4) {
		days = uint32(daynr - (first + int64(7-weekday)))
	} else {
		days = uint32(daynr - (first - int64(weekday)))
	}
	if inWeekYear && days >= 52*7 {
		weekday = (weekday + mysqlDaysInYear(y)) % 7
		if (!firstWeekday && weekday < 4) || (firstWeekday && weekday == 0) {
			return 1, y + 1
		}
	}
	return days/7 + 1, y
}
