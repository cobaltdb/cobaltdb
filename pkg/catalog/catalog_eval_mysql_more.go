package catalog

import (
	"encoding/hex"
	"fmt"
	"math"
	"math/big"
	"math/bits"
	"net"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// More MySQL scalar functions that applications and tools call and that
// failed with "unknown function": date and time arithmetic (DAYNAME,
// QUARTER, TIMEDIFF, TIME_TO_SEC, CONVERT_TZ, ...), FORMAT, string and set
// helpers (FIND_IN_SET, STRCMP, SOUNDEX), network and UUID conversions, and
// session-function fallbacks. TIME values are strings ("838:59:59" range).

func init() {
	for name, h := range mysqlMoreHandlers {
		scalarFunctionHandlers[name] = h
	}
	scalarFunctionHandlers["CHAR_UTF8"] = charUTF8Handler
}

// charUTF8Handler is CHAR(n, ... USING utf8mb4|utf8mb3), parsed as
// CHAR_UTF8(charset, n, ...): the bytes CHAR writes, or NULL with MySQL's
// 1300 warning when they are not valid UTF-8 (CHAR(233 USING utf8mb4)).
func charUTF8Handler(args []interface{}) (interface{}, error) {
	if len(args) < 2 {
		return nil, nil
	}
	r := evalStringChar(args[1:])
	if r.err != nil || r.val == nil {
		return r.val, r.err
	}
	text := ValueToStringKey(r.val)
	if !utf8.ValidString(text) {
		noteWarning(fmt.Errorf("Invalid %s character string: '%X'", ValueToStringKey(args[0]), text)) //nolint:staticcheck // MySQL's message (1300)
		return nil, nil
	}
	return text, nil
}

// mysqlStandardFormats are GET_FORMAT's results.
var mysqlStandardFormats = map[string]string{
	"DATE USA":          "%m.%d.%Y",
	"DATE JIS":          "%Y-%m-%d",
	"DATE ISO":          "%Y-%m-%d",
	"DATE EUR":          "%d.%m.%Y",
	"DATE INTERNAL":     "%Y%m%d",
	"DATETIME USA":      "%Y-%m-%d %H.%i.%s",
	"DATETIME JIS":      "%Y-%m-%d %H:%i:%s",
	"DATETIME ISO":      "%Y-%m-%d %H:%i:%s",
	"DATETIME EUR":      "%Y-%m-%d %H.%i.%s",
	"DATETIME INTERNAL": "%Y%m%d%H%i%s",
	"TIME USA":          "%h:%i:%s %p",
	"TIME JIS":          "%H:%i:%s",
	"TIME ISO":          "%H:%i:%s",
	"TIME EUR":          "%H.%i.%s",
	"TIME INTERNAL":     "%H%i%s",
}

// argTime parses a date/datetime argument; ok is false for NULL or junk.
func argTime(args []interface{}, i int) (time.Time, bool) {
	if i >= len(args) || args[i] == nil {
		return time.Time{}, false
	}
	return parseFlexibleTimeValue(args[i])
}

func argInt(args []interface{}, i int) (int64, bool) {
	if i >= len(args) || args[i] == nil {
		return 0, false
	}
	if n, ok := toInt64(args[i]); ok {
		return n, true
	}
	if f, ok := toFloat64(args[i]); ok {
		// Saturated past BIGINT, as MySQL's val_int reads a DOUBLE
		// (int64(1e20) is the smallest int64 on amd64).
		switch {
		case f >= math.MaxInt64:
			return math.MaxInt64, true
		case f <= math.MinInt64:
			return math.MinInt64, true
		}
		return int64(f), true
	}
	return 0, false
}

func anyNil(args []interface{}) bool {
	for _, a := range args {
		if a == nil {
			return true
		}
	}
	return false
}

// parseTimeValue reads a MySQL TIME ('[-][D ]HH:MM:SS[.fraction]', 'HH:MM',
// a datetime's time part, or seconds as a number) as a duration.
func parseTimeValue(v interface{}) (time.Duration, bool) {
	return parseTimeValueMode(v, false)
}

// parseTimeValueMode is parseTimeValue; lenient reads a days-and-hours
// text up to junk after it ('2 3 4' is 51:00:00, '1 2' 00:00:01), as
// MySQL's functions do, where a column write refuses it (1292).
func parseTimeValueMode(v interface{}, lenient bool) (time.Duration, bool) {
	if v == nil {
		return 0, false
	}
	switch n := v.(type) {
	case int64:
		return hhmmssNumber(float64(n))
	case float64:
		return hhmmssNumber(n)
	}
	s := strings.TrimSpace(ValueToStringKey(v))
	if t, ok := parseFlexibleTimeDigits(s, true); ok && strings.ContainsAny(s, "-/") && len(s) >= 10 &&
		!(t.Year() == 0 && t.Month() == time.February && t.Day() == 29) {
		d := time.Duration(t.Hour())*time.Hour + time.Duration(t.Minute())*time.Minute +
			time.Duration(t.Second())*time.Second + time.Duration(t.Nanosecond())
		return d.Round(time.Microsecond), true
	}
	neg := strings.HasPrefix(s, "-")
	s = strings.TrimPrefix(s, "-")
	var days int64
	if i := strings.IndexByte(s, ' '); i > 0 {
		d, err := strconv.ParseInt(s[:i], 10, 64)
		if err != nil || d > math.MaxUint32 {
			return 0, false // '99999999999999 10' is no TIME
		}
		rest := strings.TrimLeft(s[i+1:], " ") // '-10  1:22:33' (MySQL skips the spaces)
		if len(rest) < 2 || rest[0] < '0' || rest[0] > '9' {
			// No day part (str_to_time wants two characters after it):
			// '1 2' and '1 x' are the number 1, 00:00:01.
			if !lenient && rest != "" {
				return 0, false
			}
			dur, ok := hhmmssNumber(float64(d))
			if neg {
				dur = -dur
			}
			return dur, ok
		}
		days, s = d, rest
		if !strings.Contains(s, ":") {
			// 'D H[.f]': the hours follow the days ('1 10' is 34:00:00,
			// '2 3 4' 51:00:00, the rest read up to).
			j := 0
			for j < len(s) && s[j] >= '0' && s[j] <= '9' {
				j++
			}
			hours, err := strconv.ParseInt(s[:j], 10, 64)
			if err != nil || hours > 1<<20 {
				hours = 1 << 20 // past TIME's range: 838:59:59
			}
			frac := 0.0
			if j < len(s) && s[j] == '.' {
				k := j + 1
				for k < len(s) && s[k] >= '0' && s[k] <= '9' {
					k++
				}
				frac, _ = strconv.ParseFloat("0"+s[j:k], 64)
				j = k
			}
			if !lenient && j < len(s) {
				return 0, false
			}
			if days > 1<<20 || days*24+hours > 1<<20 {
				hours = 1 << 20
				days = 0
			}
			dur := time.Duration(days*24+hours)*time.Hour + time.Duration(math.Round(frac*1e6))*time.Microsecond
			if neg {
				dur = -dur
			}
			return dur, true
		}
	}
	frac := 0.0
	if i := strings.IndexByte(s, '.'); i >= 0 {
		// The fraction is digits only: '-3.5e1' is no TIME (it read as
		// 3 + 5 seconds).
		if strings.TrimLeft(s[i+1:], "0123456789") != "" {
			return 0, false
		}
		f, err := strconv.ParseFloat("0"+s[i:], 64)
		if err != nil {
			return 0, false
		}
		frac, s = f, s[:i]
	}
	parts := strings.Split(s, ":")
	if len(parts) < 2 || len(parts) > 3 {
		if len(parts) == 1 { // HHMMSS as a string
			if strings.ContainsAny(s, "eExX") {
				return 0, false // TIME('12e5') is NULL: no exponent in a TIME text
			}
			f, err := strconv.ParseFloat(s, 64)
			if err != nil {
				return 0, false
			}
			d, ok := hhmmssNumber(f + frac)
			if neg {
				d = -d
			}
			return d, ok
		}
		return 0, false
	}
	var hms [3]int64
	for i, p := range parts {
		n, err := strconv.ParseInt(p, 10, 64)
		if err != nil || n < 0 || (i > 0 && n > 59) {
			return 0, false // minutes and seconds stop at 59 ('25:61:00' is no TIME)
		}
		hms[i] = n
	}
	d := time.Duration(days*24+hms[0])*time.Hour + time.Duration(hms[1])*time.Minute +
		time.Duration(hms[2])*time.Second + time.Duration(math.Round(frac*1e6))*time.Microsecond
	if neg {
		d = -d
	}
	return d, true
}

// timeFunc is TIME(x): MySQL's TIME value of x, with x's fractional
// digits ('25:00:00', '-01:02:03.5' and TIME of a DATETIME(3) value with
// three digits; a date-time layout dropped the fraction and turned hours
// past 23 into NULL). With SQLite modifiers it is SQLite's time().
func timeFunc(args []interface{}) (interface{}, error) {
	if len(args) != 1 {
		return dateTimeFunc("15:04:05")(args)
	}
	if args[0] == nil {
		return nil, nil
	}
	if _, isTime := args[0].(time.Time); isTime {
		return dateTimeFunc("15:04:05")(args)
	}
	d, text, ok := parseTimeArgText(args[0])
	if !ok {
		return nil, nil
	}
	n := argFractionDigits(args[0], text)
	if n == 0 {
		return formatTimeValue(d), nil
	}
	whole := d.Truncate(time.Second)
	out := formatTimeValue(whole)
	if d < 0 && whole == 0 {
		out = "-" + out
	}
	digits := text[strings.LastIndexByte(text, '.')+1:]
	if d == maxTimeValue || d == -maxTimeValue {
		// Clipped to 838:59:59: no fraction left (TIME('20240105.5') is
		// 838:59:59.0).
		digits = strings.Repeat("0", n)
	}
	if len(digits) > n {
		// More digits than TIME keeps: rounded, as MySQL does
		// ('10:00:00.123456789' is 10:00:00.123457), from the duration
		// parseTimeValue rounded to microseconds.
		micro := (d - whole) / time.Microsecond
		if micro < 0 {
			micro = -micro
		}
		return out + "." + fmt.Sprintf("%06d", int64(micro))[:n], nil
	}
	return out + "." + digits[:n], nil
}

// hhmmssNumber reads a number as HHMMSS, as MySQL reads numeric TIMEs.
func hhmmssNumber(f float64) (time.Duration, bool) {
	neg := f < 0
	f = math.Abs(f)
	if f >= 1e15 {
		return 0, false // int64(f) would overflow: MINUTE(-9223372036854775808) is NULL
	}
	whole := int64(f)
	if whole > 8385959 {
		// Past TIME's range a number is a date-time when it is long
		// enough to be one (number_to_time): HOUR(20240501101112) is 10.
		if neg || whole < 10000000000 || f >= 1e15 {
			return 0, false
		}
		t, ok := mysqlDateNumber(strconv.FormatInt(whole, 10))
		if !ok {
			return 0, false
		}
		whole = int64(t.Hour()*10000 + t.Minute()*100 + t.Second())
		f = float64(whole) + (f - math.Trunc(f))
	}
	sec, min, hour := whole%100, (whole/100)%100, whole/10000
	if sec > 59 || min > 59 {
		return 0, false
	}
	// The fraction is rounded to microseconds: 3.14159 is 3.141589999...
	// as a float64, and truncating it made ADDTIME(5, 3.14159) .141589.
	d := time.Duration(hour)*time.Hour + time.Duration(min)*time.Minute + time.Duration(sec)*time.Second +
		time.Duration(math.Round((f-float64(whole))*1e6))*time.Microsecond
	if neg {
		d = -d
	}
	return d, true
}

// formatTimeValue prints a duration as MySQL TIME, clamped to its
// ±838:59:59 range; fractional seconds are kept when present.
func formatTimeValue(d time.Duration) string {
	const max = 838*time.Hour + 59*time.Minute + 59*time.Second
	if d > max {
		d = max
	} else if d < -max {
		d = -max
	}
	sign := ""
	if d < 0 {
		sign, d = "-", -d
	}
	h := int64(d / time.Hour)
	m := int64(d/time.Minute) % 60
	s := int64(d/time.Second) % 60
	out := fmt.Sprintf("%s%02d:%02d:%02d", sign, h, m, s)
	if ns := int64(d % time.Second); ns != 0 {
		out += "." + strings.TrimRight(fmt.Sprintf("%06d", ns/1000), "0")
	}
	return out
}

// noteClippedTime records MySQL's 1292 for a TIME result past
// 838:59:59, which is clipped: the value as computed, with the result's n
// fractional digits (ADDTIME('500:00:00', '500:00:00') warns
// '1000:00:00').
func noteClippedTime(d time.Duration, n int) {
	if d <= maxTimeValue && d >= -maxTimeValue {
		return
	}
	sign := ""
	if d < 0 {
		sign, d = "-", -d
	}
	text := fmt.Sprintf("%s%02d:%02d:%02d", sign, int64(d/time.Hour), int64(d/time.Minute)%60, int64(d/time.Second)%60)
	if n > 0 {
		text += "." + fmt.Sprintf("%06d", int64(d%time.Second)/1000)[:min(n, 6)]
	}
	noteConversion(fmt.Errorf("Truncated incorrect time value: '%s'", text)) //nolint:staticcheck // MySQL's message (1292)
}

// toDays is MySQL's day number (TO_DAYS, calc_daynr): days since year
// 0, where 1970-01-01 is day 719528 and year 0 is no leap year.
func toDays(t time.Time) int64 {
	return int64(mysqlDayNumber(t.Year(), int(t.Month()), t.Day()))
}

// mysqlWeekdayOf is t's weekday by MySQL's calendar (Go's year 0 has a
// February 29, so its January and February dates are a day off).
func mysqlWeekdayOf(t time.Time) time.Weekday {
	return time.Weekday(mysqlWeekday(int(toDays(t)), true))
}

// mysqlYearDay is t's day of the year by MySQL's calendar.
func mysqlYearDay(t time.Time) int {
	return int(toDays(t)) - mysqlDayNumber(t.Year(), 1, 1) + 1
}

func fromDays(n int64) (time.Time, bool) {
	if n < 366 || n > 3652424 {
		return time.Time{}, false
	}
	return time.Unix((n-719528)*86400, 0).UTC(), true
}

// tzLocation reads a CONVERT_TZ zone: '+hh:mm', 'SYSTEM' or a zone name.
func tzLocation(s string) (*time.Location, bool) {
	if strings.EqualFold(s, "SYSTEM") {
		return systemLocation(), true
	}
	if len(s) >= 5 && (s[0] == '+' || s[0] == '-') {
		parts := strings.SplitN(s[1:], ":", 2)
		if len(parts) == 2 {
			h, err1 := strconv.Atoi(parts[0])
			m, err2 := strconv.Atoi(parts[1])
			// MySQL's offsets run from -13:59 to +14:00.
			if err1 == nil && err2 == nil && m < 60 && (h < 14 || h == 14 && m == 0 && s[0] == '+') {
				off := h*3600 + m*60
				if s[0] == '-' {
					off = -off
				}
				return time.FixedZone(s, off), true
			}
		}
		return nil, false
	}
	loc, err := time.LoadLocation(s)
	return loc, err == nil
}

// mysqlFormatExact is FORMAT(v, d) of an integer or exact DECIMAL v
// without a float64 (FORMAT(9007199254740993, 0) lost its last digit);
// ok is false for other values.
func mysqlFormatExact(v interface{}, d int64) (string, bool) {
	var r *big.Rat
	switch x := v.(type) {
	case int64:
		if math.Abs(float64(x)) < 1<<53 {
			return "", false
		}
		r = new(big.Rat).SetInt64(x)
	case uint64:
		r = new(big.Rat).SetInt(new(big.Int).SetUint64(x))
	case query.Decimal:
		r = x.Rat()
	default:
		return "", false
	}
	if r == nil {
		return "", false
	}
	if d < 0 {
		d = 0
	}
	if d > 30 {
		d = 30
	}
	s := query.RoundRat(r, int(d)).FloatString(int(d))
	neg := strings.HasPrefix(s, "-")
	s = strings.TrimPrefix(s, "-")
	intPart, frac := s, ""
	if i := strings.IndexByte(s, '.'); i >= 0 {
		intPart, frac = s[:i], s[i:]
	}
	var b strings.Builder
	if neg && strings.Trim(s, "0.") != "" {
		b.WriteByte('-')
	}
	for i, c := range intPart {
		if i > 0 && (len(intPart)-i)%3 == 0 {
			b.WriteByte(',')
		}
		b.WriteRune(c)
	}
	b.WriteString(frac)
	return b.String(), true
}

// mysqlFormatNumber is FORMAT(x, d): rounded to d decimals with thousands
// separators.
func mysqlFormatNumber(x float64, d int64) string {
	if d < 0 {
		d = 0
	}
	if d > 30 {
		d = 30
	}
	// Half away from zero, as MySQL rounds a DECIMAL (a DOUBLE argument
	// arrives rounded half to even, FunctionCall.Evaluate); a value with
	// too many digits to scale is kept.
	// The rounding is done on the value's shortest decimal digits, exactly:
	// scaling the float by 10^d left binary noise in long fractions
	// (FORMAT(1.5, 30) ended ...0000200000000000000).
	s := roundedShortestFixed(math.Abs(x), int(d))
	intPart, frac := s, ""
	if i := strings.IndexByte(s, '.'); i >= 0 {
		intPart, frac = s[:i], s[i:]
	}
	var b strings.Builder
	if (x < 0 && strings.Trim(s, "0.") != "") || (x == 0 && math.Signbit(x)) {
		b.WriteByte('-') // -0 is a DOUBLE rounded to zero from below
	}
	for i, c := range intPart {
		if i > 0 && (len(intPart)-i)%3 == 0 {
			b.WriteByte(',')
		}
		b.WriteRune(c)
	}
	b.WriteString(frac)
	return b.String()
}

// roundedShortestFixed is r rounded half away from zero to d decimals
// from its shortest round-trip digits, written with d decimals.
func roundedShortestFixed(r float64, d int) string {
	if math.IsInf(r, 0) || math.IsNaN(r) {
		return strconv.FormatFloat(r, 'f', d, 64)
	}
	rat, ok := new(big.Rat).SetString(strconv.FormatFloat(r, 'g', -1, 64))
	if !ok {
		return strconv.FormatFloat(r, 'f', d, 64)
	}
	scale := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(d)), nil)
	num := new(big.Int).Mul(rat.Num(), scale)
	q, m := new(big.Int).QuoRem(num, rat.Denom(), new(big.Int))
	if new(big.Int).Mul(m, big.NewInt(2)).Cmp(rat.Denom()) >= 0 {
		q.Add(q, big.NewInt(1))
	}
	return new(big.Rat).SetFrac(q, scale).FloatString(d)
}

// numberLocale is how FORMAT(x, d, locale) writes a number: its decimal
// point, thousands separator (MySQL's bg_BG has a NUL byte, others none)
// and whether digits group as in India (last three, then pairs).
type numberLocale struct {
	decimal   byte
	thousands string
	indian    bool
}

// apply rewrites FORMAT's en_US text ("-1,234.5") for the locale.
func (l numberLocale) apply(s string) string {
	neg := strings.HasPrefix(s, "-")
	s = strings.TrimPrefix(s, "-")
	intPart, frac := s, ""
	if i := strings.IndexByte(s, '.'); i >= 0 {
		intPart, frac = s[:i], s[i+1:]
	}
	digits := strings.ReplaceAll(intPart, ",", "")
	var groups []string
	for size := 3; len(digits) > size; {
		groups = append([]string{digits[len(digits)-size:]}, groups...)
		digits = digits[:len(digits)-size]
		if l.indian {
			size = 2
		}
	}
	groups = append([]string{digits}, groups...)
	var b strings.Builder
	if neg {
		b.WriteByte('-')
	}
	b.WriteString(strings.Join(groups, l.thousands))
	if frac != "" {
		b.WriteByte(l.decimal)
		b.WriteString(frac)
	}
	return b.String()
}

// mysqlNumberLocales are the locales whose FORMAT output differs from
// en_US (MySQL 8.4's results); an unknown locale formats as en_US.
var mysqlNumberLocales = map[string]numberLocale{
	// ca_ES de_AT el_GR eu_ES fr_BE fr_CA fr_CH fr_FR fr_LU gl_ES hr_HR it_IT nl_BE nl_NL pl_PL pt_BR pt_PT sl_SI
	"ca_es": {decimal: ',', thousands: "", indian: false},
	"de_at": {decimal: ',', thousands: "", indian: false},
	"el_gr": {decimal: ',', thousands: "", indian: false},
	"eu_es": {decimal: ',', thousands: "", indian: false},
	"fr_be": {decimal: ',', thousands: "", indian: false},
	"fr_ca": {decimal: ',', thousands: "", indian: false},
	"fr_ch": {decimal: ',', thousands: "", indian: false},
	"fr_fr": {decimal: ',', thousands: "", indian: false},
	"fr_lu": {decimal: ',', thousands: "", indian: false},
	"gl_es": {decimal: ',', thousands: "", indian: false},
	"hr_hr": {decimal: ',', thousands: "", indian: false},
	"it_it": {decimal: ',', thousands: "", indian: false},
	"nl_be": {decimal: ',', thousands: "", indian: false},
	"nl_nl": {decimal: ',', thousands: "", indian: false},
	"pl_pl": {decimal: ',', thousands: "", indian: false},
	"pt_br": {decimal: ',', thousands: "", indian: false},
	"pt_pt": {decimal: ',', thousands: "", indian: false},
	"sl_si": {decimal: ',', thousands: "", indian: false},
	// bg_BG
	"bg_bg": {decimal: ',', thousands: "\x00", indian: false},
	// cs_CZ es_CR et_EE fi_FI lv_LV mk_MK ru_RU sk_SK sv_FI sv_SE
	"cs_cz": {decimal: ',', thousands: " ", indian: false},
	"es_cr": {decimal: ',', thousands: " ", indian: false},
	"et_ee": {decimal: ',', thousands: " ", indian: false},
	"fi_fi": {decimal: ',', thousands: " ", indian: false},
	"lv_lv": {decimal: ',', thousands: " ", indian: false},
	"mk_mk": {decimal: ',', thousands: " ", indian: false},
	"ru_ru": {decimal: ',', thousands: " ", indian: false},
	"sk_sk": {decimal: ',', thousands: " ", indian: false},
	"sv_fi": {decimal: ',', thousands: " ", indian: false},
	"sv_se": {decimal: ',', thousands: " ", indian: false},
	// it_CH rm_CH
	"it_ch": {decimal: ',', thousands: "'", indian: false},
	"rm_ch": {decimal: ',', thousands: "'", indian: false},
	// be_BY da_DK de_BE de_DE de_LU es_AR es_BO es_CL es_CO es_EC es_ES es_PY es_UY es_VE fo_FO hu_HU id_ID is_IS lt_LT mn_MN nb_NO no_NO ro_RO ru_UA sq_AL tr_TR uk_UA vi_VN
	"be_by": {decimal: ',', thousands: ".", indian: false},
	"da_dk": {decimal: ',', thousands: ".", indian: false},
	"de_be": {decimal: ',', thousands: ".", indian: false},
	"de_de": {decimal: ',', thousands: ".", indian: false},
	"de_lu": {decimal: ',', thousands: ".", indian: false},
	"es_ar": {decimal: ',', thousands: ".", indian: false},
	"es_bo": {decimal: ',', thousands: ".", indian: false},
	"es_cl": {decimal: ',', thousands: ".", indian: false},
	"es_co": {decimal: ',', thousands: ".", indian: false},
	"es_ec": {decimal: ',', thousands: ".", indian: false},
	"es_es": {decimal: ',', thousands: ".", indian: false},
	"es_py": {decimal: ',', thousands: ".", indian: false},
	"es_uy": {decimal: ',', thousands: ".", indian: false},
	"es_ve": {decimal: ',', thousands: ".", indian: false},
	"fo_fo": {decimal: ',', thousands: ".", indian: false},
	"hu_hu": {decimal: ',', thousands: ".", indian: false},
	"id_id": {decimal: ',', thousands: ".", indian: false},
	"is_is": {decimal: ',', thousands: ".", indian: false},
	"lt_lt": {decimal: ',', thousands: ".", indian: false},
	"mn_mn": {decimal: ',', thousands: ".", indian: false},
	"nb_no": {decimal: ',', thousands: ".", indian: false},
	"no_no": {decimal: ',', thousands: ".", indian: false},
	"ro_ro": {decimal: ',', thousands: ".", indian: false},
	"ru_ua": {decimal: ',', thousands: ".", indian: false},
	"sq_al": {decimal: ',', thousands: ".", indian: false},
	"tr_tr": {decimal: ',', thousands: ".", indian: false},
	"uk_ua": {decimal: ',', thousands: ".", indian: false},
	"vi_vn": {decimal: ',', thousands: ".", indian: false},
	// ar_SA sr_RS
	"ar_sa": {decimal: '.', thousands: "", indian: false},
	"sr_rs": {decimal: '.', thousands: "", indian: false},
	// de_CH
	"de_ch": {decimal: '.', thousands: "'", indian: false},
	// en_IN ta_IN te_IN
	"en_in": {decimal: '.', thousands: ",", indian: true},
	"ta_in": {decimal: '.', thousands: ",", indian: true},
	"te_in": {decimal: '.', thousands: ",", indian: true},
}

// soundex is MySQL's SOUNDEX (no 4-character cap). Only A-Z have codes;
// a first letter outside ASCII is kept as written (SOUNDEX('ébène') is
// 'é150'), where the first byte of its UTF-8 form was written. Letters
// are MySQL's my_uni_isalpha: A-Z, a-z and every character from U+00C0
// (SOUNDEX('💡b') is '💡100'; Unicode's letter class skipped it).
func soundex(s string) string {
	codes := map[rune]byte{'B': '1', 'F': '1', 'P': '1', 'V': '1', 'C': '2', 'G': '2', 'J': '2', 'K': '2',
		'Q': '2', 'S': '2', 'X': '2', 'Z': '2', 'D': '3', 'T': '3', 'L': '4', 'M': '5', 'N': '5', 'R': '6'}
	var out []byte
	var last byte
	chars := 0
	for i, r := range s {
		if (r < 'A' || r > 'Z') && (r < 'a' || r > 'z') && r < 0xC0 {
			continue
		}
		if r == utf8.RuneError {
			if _, size := utf8.DecodeRuneInString(s[i:]); size <= 1 {
				continue // a byte that is no UTF-8 (UNHEX('abc')): no letter, as in MySQL
			}
		}
		if r < utf8.RuneSelf {
			r = unicode.ToUpper(r)
		}
		code, coded := codes[r]
		if chars == 0 {
			out = utf8.AppendRune(out, r)
			chars++
			last = code
			continue
		}
		// Uncoded letters (vowels, H, W, Y) are skipped without separating
		// equal codes, as MySQL does: SOUNDEX('Tymczak') is T520.
		if coded && code != last {
			out = append(out, code)
			chars++
		}
		if coded {
			last = code
		}
	}
	for chars > 0 && chars < 4 {
		out = append(out, '0')
		chars++
	}
	return string(out)
}

var mysqlMoreHandlers = map[string]functionHandler{
	// GET_FORMAT(type, standard) is the DATE_FORMAT format of a standard
	// (the parser passes the type keyword as a string).
	"GET_FORMAT": func(args []interface{}) (interface{}, error) {
		if len(args) != 2 || args[0] == nil || args[1] == nil {
			return nil, nil
		}
		kind := strings.ToUpper(ValueToStringKey(args[0]))
		if kind == "TIMESTAMP" {
			kind = "DATETIME"
		}
		f, ok := mysqlStandardFormats[kind+" "+strings.ToUpper(ValueToStringKey(args[1]))]
		if !ok {
			return nil, nil
		}
		return f, nil
	},
	// MYSQL_TRIM(str, remstr, mode) is TRIM([LEADING|TRAILING|BOTH] remstr
	// FROM str): remstr is removed as a whole string, repeatedly.
	"MYSQL_TRIM": func(args []interface{}) (interface{}, error) {
		if len(args) != 3 || args[0] == nil || args[1] == nil {
			return nil, nil
		}
		s, rem, mode := ValueToStringKey(args[0]), ValueToStringKey(args[1]), ValueToStringKey(args[2])
		if rem == "" {
			return s, nil
		}
		if mode != "TRAILING" {
			for strings.HasPrefix(s, rem) {
				s = s[len(rem):]
			}
		}
		if mode != "LEADING" {
			for strings.HasSuffix(s, rem) {
				s = s[:len(s)-len(rem)]
			}
		}
		return s, nil
	},
	"MICROSECOND": func(args []interface{}) (interface{}, error) {
		if len(args) < 1 || args[0] == nil {
			return nil, nil
		}
		text := ValueToStringKey(args[0])
		timeText := strings.Contains(text, ":") && !strings.ContainsAny(text, "-/")
		if t, ok := parseFlexibleTime(text); ok && !timeText {
			// (A time text is read as a TIME first: '10:11:12.000500' is
			// also the date 2010-11-12 to MySQL's date parser.)
			return int64(t.Nanosecond() / 1000), nil
		}
		// A TIME value: the digits after the point.
		if i := strings.LastIndexByte(text, '.'); i >= 0 && strings.Contains(text, ":") {
			frac := (text[i+1:] + "000000")[:6]
			if n, err := strconv.ParseInt(frac, 10, 64); err == nil {
				return n, nil
			}
		}
		if d, ok := parseTimeArg(args[0]); ok {
			// A number is a TIME (HHMMSS.ffffff): MICROSECOND(0.1) is
			// 100000; MICROSECOND('12') is 0.
			frac := (d % time.Second) / time.Microsecond
			if frac < 0 {
				frac = -frac
			}
			return int64(frac), nil
		}
		return nil, nil // no time: MICROSECOND('abc') is NULL
	},
	// WEEKOFYEAR(d) is WEEK(d, 3): ISO weeks.
	"WEEKOFYEAR": func(args []interface{}) (interface{}, error) {
		t, ok := argTime(args, 0)
		if !ok {
			return nil, nil
		}
		_, week := t.ISOWeek()
		return int64(week), nil
	},
	// OCTET_LENGTH is LENGTH: bytes.
	"OCTET_LENGTH": func(args []interface{}) (interface{}, error) {
		if len(args) < 1 || args[0] == nil {
			return nil, nil
		}
		return int64(len(ValueToStringKey(args[0]))), nil
	},
	// ADDDATE(d, n) adds n days; ADDDATE(d, INTERVAL ...) is DATE_ADD.
	"ADDDATE": dateAddDays(1),
	"SUBDATE": dateAddDays(-1),
	"DAYNAME": func(args []interface{}) (interface{}, error) {
		if t, ok := argTime(args, 0); ok {
			return localeWeekday(mysqlWeekdayOf(t)), nil
		}
		return nil, nil
	},
	"MONTHNAME": func(args []interface{}) (interface{}, error) {
		if t, ok := argTime(args, 0); ok {
			return localeMonth(t.Month()), nil
		}
		if len(args) > 0 {
			// A zero-day date has a month: MONTHNAME(1000) is October.
			if z, ok := parseZeroDate(args[0]); ok && z.month >= 1 && z.month <= 12 {
				return localeMonth(time.Month(z.month)), nil
			}
		}
		return nil, nil
	},
	"QUARTER": dateFieldFunc(func(t time.Time) int64 { return int64(t.Month()-1)/3 + 1 }, "QUARTER"),
	"TO_DAYS": func(args []interface{}) (interface{}, error) {
		if t, ok := argTime(args, 0); ok {
			return toDays(t), nil
		}
		return nil, nil
	},
	"FROM_DAYS": func(args []interface{}) (interface{}, error) {
		n, ok := argInt(args, 0)
		if !ok && len(args) > 0 && arithmeticText(args[0]) {
			// Text is read by its leading integer, as MySQL's val_int
			// does: FROM_DAYS('739000x') is 2023-04-25.
			n, ok = query.LeadingInteger(ValueToStringKey(args[0])), true
		}
		if !ok {
			return nil, nil
		}
		if t, ok := fromDays(n); ok {
			return t.Format("2006-01-02"), nil
		}
		return "0000-00-00", nil
	},
	"MAKEDATE": func(args []interface{}) (interface{}, error) {
		year, ok1 := argInt(args, 0)
		day, ok2 := argInt(args, 1)
		if !ok1 || !ok2 || day <= 0 || year < 0 || year > 9999 || day > 3652425 {
			return nil, nil
		}
		if year < 70 {
			year += 2000
		} else if year < 100 {
			year += 1900
		}
		out := time.Date(int(year), 1, 1, 0, 0, 0, 0, time.UTC).AddDate(0, 0, int(day-1))
		if out.Year() > 9999 {
			return nil, nil // past MySQL's last date: MAKEDATE(9999, 366) is NULL
		}
		return out.Format("2006-01-02"), nil
	},
	"MAKETIME": func(args []interface{}) (interface{}, error) {
		h, ok1 := argInt(args, 0)
		m, ok2 := argInt(args, 1)
		if !ok1 || !ok2 || len(args) < 3 || args[2] == nil || m < 0 || m > 59 {
			return nil, nil
		}
		hourText := strconv.FormatInt(h, 10)
		if u, big := args[0].(uint64); big && u > math.MaxInt64 {
			h, hourText = math.MaxInt64, strconv.FormatUint(u, 10) // MAKETIME(18446744073709551615, 0, 0) is 838:59:59
		}
		if h > 838 || h < -838 {
			// Past TIME's range (an hour multiplied out overflowed):
			// 838:59:59 with MySQL's warning, the hour as read.
			if s, ok := toFloat64(quietArithmeticOperand(args[2])); !ok || s < 0 || s >= 60 {
				return nil, nil
			}
			sec := strings.TrimSpace(ValueToStringKey(args[2]))
			if f, isFloat := args[2].(float64); isFloat {
				sec = query.MySQLDoubleText(f)
			}
			if i := strings.IndexByte(sec, '.'); i == 1 || i < 0 && len(sec) < 2 {
				sec = "0" + sec
			}
			noteConversion(fmt.Errorf("Truncated incorrect time value: '%s:%02d:%s'", hourText, m, sec)) //nolint:staticcheck // MySQL's message (1292)
			out := "838:59:59"
			if h < 0 {
				out = "-838:59:59"
			}
			if d, isDec := args[2].(query.Decimal); isDec {
				if _, frac, found := strings.Cut(string(d), "."); found {
					out = padTimeFraction(out, min(len(frac), 6))
				}
			} else if arithmeticText(args[2]) {
				out = padTimeFraction(out, 6)
			}
			return out, nil
		}
		text := arithmeticText(args[2])
		if text {
			// MySQL reads the seconds as a DECIMAL: '3.5x' is 3.5, warned.
			raw := ValueToStringKey(args[2])
			if t := strings.TrimSpace(raw); numericPrefixRe.FindString(t) != t {
				noteConversion(fmt.Errorf("Truncated incorrect DECIMAL value: '%s'", raw)) //nolint:staticcheck // MySQL's message (1292)
			}
		}
		s, ok := toFloat64(quietArithmeticOperand(args[2]))
		if !ok || s < 0 || s >= 60 {
			return nil, nil
		}
		sign := time.Duration(1)
		if h < 0 {
			sign, h = -1, -h
		}
		made := sign * (time.Duration(h)*time.Hour + time.Duration(m)*time.Minute + time.Duration(math.Round(s*1e6))*time.Microsecond)
		out := formatTimeValue(made)
		carried := int64(math.Round(s*1e6))/1e6 != int64(s)
		if (made > maxTimeValue || made < -maxTimeValue) && carried {
			// The microseconds' rounding carried past 838:59:59: MySQL
			// warns the time cut at microseconds, then the seconds as
			// read (text and DOUBLEs with nine digits).
			neg := map[bool]string{true: "-"}[sign < 0]
			micros := int64(math.Trunc(s * 1e6))
			noteConversion(fmt.Errorf("Truncated incorrect time value: '%s%d:%02d:%02d.%06d'", neg, h, m, micros/1e6, micros%1e6)) //nolint:staticcheck // MySQL's message (1292)
			sec := strconv.FormatFloat(s, 'f', 9, 64)
			if d, isDec := args[2].(query.Decimal); isDec {
				sec = string(d)
			}
			if strings.Index(sec, ".") == 1 {
				sec = "0" + sec
			}
			noteConversion(fmt.Errorf("Truncated incorrect time value: '%s%d:%02d:%s'", neg, h, m, sec)) //nolint:staticcheck // MySQL's message (1292)
		} else if made > maxTimeValue || made < -maxTimeValue {
			// MAKETIME(839, 0, 1.25) warns '839:00:01.25' (the seconds as given).
			sec := strings.TrimSpace(ValueToStringKey(args[2]))
			if f, isFloat := args[2].(float64); isFloat {
				sec = query.MySQLDoubleText(f)
			}
			if !strings.Contains(sec, ".") && len(sec) < 2 || strings.Index(sec, ".") == 1 {
				sec = "0" + sec
			}
			noteConversion(fmt.Errorf("Truncated incorrect time value: '%s%d:%02d:%s'", map[bool]string{true: "-"}[sign < 0], h, m, sec)) //nolint:staticcheck // MySQL's message (1292)
		}
		if text {
			out = padTimeFraction(out, 6) // a string second: six digits, as in MySQL
		} else if d, isDec := args[2].(query.Decimal); isDec {
			// A DECIMAL or DOUBLE second keeps its digits (FunctionCall.Evaluate
			// passes them, timeFractionArguments): MAKETIME(1, 2, 3.50) is
			// 01:02:03.50.
			if _, frac, found := strings.Cut(string(d), "."); found {
				out = padTimeFraction(out, min(len(frac), 6))
			}
		}
		return out, nil
	},
	"SEC_TO_TIME": func(args []interface{}) (interface{}, error) {
		if len(args) < 1 || args[0] == nil {
			return nil, nil
		}
		// Text is read by its leading number and typed with six
		// fractional digits, as MySQL does: SEC_TO_TIME('12x') is
		// 00:00:12.000000 (it was NULL).
		text := arithmeticText(args[0])
		s, ok := toFloat64(arithmeticOperand(args[0]))
		if !ok {
			return nil, nil
		}
		// TIME's range ends at 838:59:59: past it the value is clamped
		// (SEC_TO_TIME(9223372036854775807) wrapped around to 00:00:00).
		if s > 3020399 || s < -3020399 {
			// Warned with the argument as written: 1292 "Truncated
			// incorrect time value: '3020400'".
			raw := strings.TrimSpace(ValueToStringKey(args[0]))
			if f, isFloat := args[0].(float64); isFloat {
				raw = query.MySQLDoubleText(f)
			}
			noteConversion(fmt.Errorf("Truncated incorrect time value: '%s'", raw)) //nolint:staticcheck // MySQL's message (1292)
			s = math.Max(math.Min(s, 3020399), -3020399)
		}
		out := formatTimeValue(time.Duration(math.Round(s*1e6)) * time.Microsecond)
		if text {
			out = padTimeFraction(out, 6)
		} else if d, isDec := args[0].(query.Decimal); isDec {
			// A DECIMAL keeps its scale: SEC_TO_TIME(1.0000) is
			// 00:00:01.0000 (FunctionCall.Evaluate passes the scale).
			if _, frac, found := strings.Cut(string(d), "."); found {
				out = padTimeFraction(out, min(len(frac), 6))
			}
		}
		return out, nil
	},
	"TIME_TO_SEC": func(args []interface{}) (interface{}, error) {
		if len(args) < 1 {
			return nil, nil
		}
		d, ok := parseTimeArg(args[0])
		if !ok {
			return nil, nil
		}
		return int64(d / time.Second), nil
	},
	"TIMEDIFF": func(args []interface{}) (interface{}, error) {
		if len(args) < 2 || anyNil(args) {
			return nil, nil
		}
		a, b := ValueToStringKey(args[0]), ValueToStringKey(args[1])
		// Both arguments must be of one kind, as in MySQL: date-times
		// subtract, and a date-time with a date or a time is NULL; a date
		// is read as a time by its leading number (TIMEDIFF('2024-02-29',
		// '00:00:00') is 00:20:24, TIMEDIFF('2024-01-01', '2023-01-01')
		// 00:00:01).
		ka, kb := timediffKind(a), timediffKind(b)
		if ka != kb && (ka != 0 || kb != 0) {
			if ka+kb != 1 {
				return nil, nil
			}
			ka = 0
		}
		if ka == 1 {
			ka = 0
		}
		// The result has the wider argument's fractional digits:
		// TIMEDIFF('10:00:00.50', '01:00:00') is '09:00:00.50'.
		frac := max(argFractionDigits(args[0], a), argFractionDigits(args[1], b))
		switch ka {
		case 2:
			ta, _ := parseFlexibleTime(a)
			tb, _ := parseFlexibleTime(b)
			noteClippedTime(ta.Sub(tb), frac)
			return padTimeFraction(formatTimeValue(ta.Sub(tb)), frac), nil
		}
		// Times are read up to junk, as the other TIME functions read
		// them: TIMEDIFF('10:30:00', '12x') is 10:29:48.
		da, ok1 := parseTimeArg(args[0])
		db, ok2 := parseTimeArg(args[1])
		if !ok1 || !ok2 {
			return nil, nil
		}
		noteClippedTime(da-db, frac)
		return padTimeFraction(formatTimeValue(da-db), frac), nil
	},
	"TIMESTAMP": timestampFunc,
	"ADDTIME":   addTimeHandler(1),
	"SUBTIME":   addTimeHandler(-1),
	"TIME_FORMAT": func(args []interface{}) (interface{}, error) {
		if len(args) < 2 || anyNil(args) {
			return nil, nil
		}
		d, ok := parseTimeArg(args[0])
		if !ok {
			return nil, nil
		}
		neg := d < 0
		if neg {
			d = -d
		}
		h, m, s := int64(d/time.Hour), int64(d/time.Minute)%60, int64(d/time.Second)%60
		format := ValueToStringKey(args[1])
		var b strings.Builder
		if neg {
			b.WriteByte('-')
		}
		for i := 0; i < len(format); i++ {
			if format[i] != '%' || i+1 >= len(format) {
				b.WriteByte(format[i])
				continue
			}
			i++
			switch format[i] {
			case 'H':
				fmt.Fprintf(&b, "%02d", h)
			case 'k': // no padding (MySQL: '09:05:03' is 9)
				fmt.Fprintf(&b, "%d", h)
			case 'h', 'I', 'l':
				h12 := h % 12
				if h12 == 0 {
					h12 = 12
				}
				if format[i] == 'l' {
					fmt.Fprintf(&b, "%d", h12)
				} else {
					fmt.Fprintf(&b, "%02d", h12)
				}
			case 'i':
				fmt.Fprintf(&b, "%02d", m)
			case 's', 'S':
				fmt.Fprintf(&b, "%02d", s)
			case 'f':
				fmt.Fprintf(&b, "%06d", int64(d%time.Second)/1000)
			case 'p':
				if h%24 < 12 {
					b.WriteString("AM")
				} else {
					b.WriteString("PM")
				}
			case 'T':
				fmt.Fprintf(&b, "%02d:%02d:%02d", h, m, s)
			case 'r':
				h12 := h % 12
				if h12 == 0 {
					h12 = 12
				}
				ampm := "AM"
				if h%24 >= 12 {
					ampm = "PM"
				}
				fmt.Fprintf(&b, "%02d:%02d:%02d %s", h12, m, s, ampm)
			case 'Y':
				b.WriteString("0000") // a TIME has zero date parts
			case 'y', 'm', 'd':
				b.WriteString("00")
			case 'c', 'e':
				b.WriteByte('0')
			case 'M', 'b', 'W', 'a', 'D', 'j', 'U', 'u', 'V', 'v', 'X', 'x', 'w':
				return nil, nil // names and week/day numbers of no date
			case '%':
				b.WriteByte('%')
			default:
				b.WriteByte(format[i])
			}
		}
		return b.String(), nil
	},
	"PERIOD_ADD":  periodAdd,
	"PERIOD_DIFF": periodDiff,
	"CONVERT_TZ": func(args []interface{}) (interface{}, error) {
		if len(args) < 3 || anyNil(args) {
			return nil, nil
		}
		from, ok1 := tzLocation(ValueToStringKey(args[1]))
		to, ok2 := tzLocation(ValueToStringKey(args[2]))
		if !ok1 || !ok2 {
			return nil, nil
		}
		t, ok := argTime(args, 0)
		if !ok {
			return nil, nil
		}
		local := time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), from)
		out := local.In(to)
		if out.Nanosecond() != 0 {
			return out.Format("2006-01-02 15:04:05.999999"), nil
		}
		return out.Format("2006-01-02 15:04:05"), nil
	},
	// SLEEP(n) inside expressions (top-level SELECT/DO SLEEP runs in the
	// engine, where a killed query interrupts it).
	"SLEEP": func(args []interface{}) (interface{}, error) {
		if len(args) != 1 || args[0] == nil {
			return nil, nil
		}
		if secs, ok := toFloat64(args[0]); ok && secs > 0 {
			time.Sleep(time.Duration(secs * float64(time.Second)))
		}
		return int64(0), nil
	},
	"SYSDATE": func(args []interface{}) (interface{}, error) {
		return time.Now().In(clockLocation()).Format("2006-01-02 15:04:05"), nil
	},
	"FORMAT": func(args []interface{}) (interface{}, error) {
		if len(args) < 2 || args[0] == nil || args[1] == nil {
			return nil, nil
		}
		x, ok := toFloat64(args[0])
		if !ok {
			// Text counts by its leading number: FORMAT('abc', 2) is
			// 0.00 (it was NULL), FORMAT('12x', 1) 12.0.
			x, ok = toFloat64(arithmeticOperand(args[0]))
		}
		d, ok2 := argInt(args, 1)
		if !ok || !ok2 {
			return nil, nil
		}
		if d < 0 {
			d = 0 // FORMAT('2024', -1) is 2,024 (it rounded to 2,020)
		}
		out := mysqlFormatNumber(x, d)
		if exact, isExact := mysqlFormatExact(args[0], d); isExact {
			out = exact // integers and DECIMALs past a float64's digits
		}
		if len(args) >= 3 && args[2] != nil {
			if loc, ok := mysqlNumberLocales[strings.ToLower(ValueToStringKey(args[2]))]; ok {
				out = loc.apply(out)
			}
		}
		return out, nil
	},
	"BIT_COUNT": func(args []interface{}) (interface{}, error) {
		if len(args) < 1 || args[0] == nil {
			return nil, nil
		}
		// The 64-bit value as the bit operators read it: BIT_COUNT of
		// 18446744073709551615 is 64 (argInt clamped it to BIGINT).
		n, ok := bitOperand(args[0])
		if !ok {
			return nil, nil
		}
		return int64(bits.OnesCount64(n)), nil
	},
	"CONV": func(args []interface{}) (interface{}, error) {
		if len(args) < 3 || anyNil(args) {
			return nil, nil
		}
		from, ok1 := argInt(args, 1)
		to, ok2 := argInt(args, 2)
		if !ok1 || !ok2 || from < -36 || from > 36 || to < -36 || to > 36 || abs64(from) < 2 || abs64(to) < 2 {
			return nil, nil
		}
		raw := ValueToStringKey(args[0])
		if raw == "" {
			return nil, nil // CONV('', 10, 2) is NULL (' ' is 0)
		}
		s := strings.TrimSpace(raw)
		neg := strings.HasPrefix(s, "-")
		s = strings.TrimPrefix(s, "-")
		if !neg {
			s = strings.TrimPrefix(s, "+") // CONV('+7', 10, 2) is 111
		}
		// MySQL reads the longest valid prefix.
		end := 0
		for end < len(s) {
			if d, err := strconv.ParseInt(string(s[end]), int(abs64(from)), 64); err != nil || d < 0 {
				break
			}
			end++
		}
		n := new(big.Int)
		if end > 0 {
			n.SetString(strings.ToLower(s[:end]), int(abs64(from)))
		}
		return strings.ToUpper(convRange(n, neg, from > 0, to > 0).Text(int(abs64(to)))), nil
	},
	"INET_ATON": func(args []interface{}) (interface{}, error) {
		if len(args) < 1 || args[0] == nil {
			return nil, nil
		}
		if n, ok := mysqlInetAton(ValueToStringKey(args[0])); ok {
			return n, nil
		}
		return nil, nil
	},
	"INET_NTOA": func(args []interface{}) (interface{}, error) {
		n, ok := argInt(args, 0)
		if !ok || n < 0 || n > math.MaxUint32 {
			return nil, nil
		}
		return net.IPv4(byte(n>>24), byte(n>>16), byte(n>>8), byte(n)).String(), nil
	},
	"IS_UUID": func(args []interface{}) (interface{}, error) {
		if len(args) < 1 || args[0] == nil {
			return nil, nil
		}
		_, ok := parseUUIDText(ValueToStringKey(args[0]))
		return ok, nil
	},
	"UUID_TO_BIN": func(args []interface{}) (interface{}, error) {
		if len(args) < 1 || args[0] == nil {
			return nil, nil
		}
		b, ok := parseUUIDText(ValueToStringKey(args[0]))
		if !ok {
			return nil, fmt.Errorf("Incorrect string value: '%s' for function uuid_to_bin", ValueToStringKey(args[0])) //nolint:staticcheck // MySQL's message (1411)
		}
		if swap, _ := argInt(args, 1); swap != 0 {
			// time-high, time-mid, time-low: index-friendly order.
			b = joinBytes(b[6:8], b[4:6], b[0:4], b[8:])
		}
		return string(b), nil
	},
	"BIN_TO_UUID": func(args []interface{}) (interface{}, error) {
		if len(args) < 1 || args[0] == nil {
			return nil, nil
		}
		b := []byte(ValueToStringKey(args[0]))
		if len(b) != 16 {
			return nil, fmt.Errorf("Incorrect string value: '%s' for function bin_to_uuid", ValueToStringKey(args[0])) //nolint:staticcheck // MySQL's message (1411)
		}
		if swap, _ := argInt(args, 1); swap != 0 {
			b = joinBytes(b[4:8], b[2:4], b[0:2], b[8:])
		}
		h := hex.EncodeToString(b)
		return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:], nil
	},
	"STRCMP": func(args []interface{}) (interface{}, error) {
		if len(args) < 2 || anyNil(args) {
			return nil, nil
		}
		return int64(strings.Compare(ValueToStringKey(args[0]), ValueToStringKey(args[1]))), nil
	},
	"FIND_IN_SET": func(args []interface{}) (interface{}, error) {
		if len(args) < 2 || anyNil(args) {
			return nil, nil
		}
		needle := ValueToStringKey(args[0])
		if strings.Contains(needle, ",") {
			return int64(0), nil
		}
		list := ValueToStringKey(args[1])
		if list == "" {
			return int64(0), nil
		}
		for i, item := range strings.Split(list, ",") {
			if item == needle {
				return int64(i + 1), nil
			}
		}
		return int64(0), nil
	},
	"MAKE_SET": func(args []interface{}) (interface{}, error) {
		mask, ok := argInt(args, 0)
		if !ok {
			return nil, nil
		}
		var parts []string
		for i := 1; i < len(args) && i <= 64; i++ {
			if mask&(1<<(i-1)) != 0 && args[i] != nil {
				parts = append(parts, ValueToStringKey(args[i]))
			}
		}
		return strings.Join(parts, ","), nil
	},
	"EXPORT_SET": func(args []interface{}) (interface{}, error) {
		if len(args) < 3 || anyNil(args) {
			return nil, nil
		}
		mask, ok := argInt(args, 0)
		if !ok {
			return nil, nil
		}
		on, off, sep, n := ValueToStringKey(args[1]), ValueToStringKey(args[2]), ",", int64(64)
		if len(args) > 3 {
			sep = ValueToStringKey(args[3])
		}
		if len(args) > 4 {
			if v, ok := argInt(args, 4); ok && v >= 0 && v <= 64 {
				n = v
			}
		}
		parts := make([]string, n)
		for i := int64(0); i < n; i++ {
			if uint64(mask)&(1<<uint(i)) != 0 {
				parts[i] = on
			} else {
				parts[i] = off
			}
		}
		return strings.Join(parts, sep), nil
	},
	"SOUNDEX": func(args []interface{}) (interface{}, error) {
		if len(args) < 1 || args[0] == nil {
			return nil, nil
		}
		return soundex(ValueToStringKey(args[0])), nil
	},
	// VALUES(col) outside ON DUPLICATE KEY UPDATE (which replaces it
	// before evaluation) is NULL, with warning 1681 (engine).
	"VALUES": func(args []interface{}) (interface{}, error) {
		return nil, nil
	},
	"ANY_VALUE": func(args []interface{}) (interface{}, error) {
		if len(args) != 1 {
			return nil, fmt.Errorf("ANY_VALUE requires 1 argument")
		}
		return args[0], nil
	},
	// Scanned text is a StringBox: CHARSET(col) of a VARCHAR column was
	// 'binary'.
	"CHARSET": func(args []interface{}) (interface{}, error) {
		if len(args) > 0 {
			if _, isString := toString(args[0]); !isString {
				return "binary", nil
			}
		}
		return "utf8mb4", nil
	},
	"COLLATION": func(args []interface{}) (interface{}, error) {
		if len(args) > 0 && args[0] != nil {
			if _, isString := toString(args[0]); !isString {
				return "binary", nil
			}
		}
		return DefaultCollation, nil
	},
	query.ExtractTimeFunction: extractTimeHandler,
	// Session functions without a session value (no statement has set one
	// yet, or no session): LAST_INSERT_ID(expr) returns expr.
	"LAST_INSERT_ID": func(args []interface{}) (interface{}, error) {
		if len(args) > 0 {
			noteExplicitLastInsertID(args[0])
			return args[0], nil
		}
		if v, ok := boundSessionValue("last_insert_id"); ok && v != nil {
			return v, nil
		}
		return int64(0), nil
	},
	"ROW_COUNT": func(args []interface{}) (interface{}, error) {
		if v, ok := boundSessionValue("row_count"); ok && v != nil {
			return v, nil
		}
		return int64(-1), nil
	},
	"FOUND_ROWS": func(args []interface{}) (interface{}, error) {
		if v, ok := boundSessionValue("found_rows"); ok && v != nil {
			return v, nil
		}
		return int64(0), nil
	},
}

func joinBytes(parts ...[]byte) []byte {
	var out []byte
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

func abs64(n int64) int64 {
	if n < 0 {
		return -n
	}
	return n
}

// parseUUIDText reads a UUID in its hex forms (with or without dashes or
// braces) as 16 bytes.
func parseUUIDText(s string) ([]byte, bool) {
	s = strings.TrimSuffix(strings.TrimPrefix(s, "{"), "}")
	if len(s) == 36 {
		if s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' {
			return nil, false
		}
		s = strings.ReplaceAll(s, "-", "")
	}
	if len(s) != 32 {
		return nil, false
	}
	b, err := hex.DecodeString(s)
	return b, err == nil
}

// addTimeHandler is ADDTIME (sign 1) and SUBTIME (sign -1): a datetime or
// time plus or minus a time.
// timestampFunc is MySQL's TIMESTAMP(expr [, time]): expr as a datetime,
// plus time when given, with as many fractional digits as the arguments
// have (EF Core writes DateTime parameters as TIMESTAMP('...')).
func timestampFunc(args []interface{}) (interface{}, error) {
	if len(args) == 0 || anyNil(args) {
		return nil, nil
	}
	s := ValueToStringKey(args[0])
	t, ok := parseFlexibleTimeValue(args[0])
	if !ok {
		return nil, nil
	}
	fsp := fractionDigits(s)
	if _, isNumber := fractionalDateNumber(s); isNumber {
		// TIMESTAMP(20240101123045.123) keeps the number's fraction digits.
		fsp = min(len(s)-strings.IndexByte(s, '.')-1, 6)
	}
	if text, isText := args[0].(string); isText {
		if p, _, _, applies := internalFormatParts(text); applies {
			// Only a fraction of the seconds counts: TIMESTAMP('20240105.5')
			// is 05:00:00, the point a delimiter.
			fsp = min(len(p.frac), 6)
		}
	}
	if len(args) > 1 {
		// The time is read as ADDTIME reads it: a date-time is NULL, a
		// time before junk counts ('01:00:00x'), and a number's
		// decimals are digits of the result (TIMESTAMP(d, 5.5) is
		// '... 00:00:05.5').
		if addTimeDatetimeDelta(args[1]) {
			return nil, nil
		}
		delta, ok := parseTimeArg(addTimeDeltaText(args[1]))
		if !ok {
			return nil, nil
		}
		t = t.Add(delta)
		if d := argFractionDigits(args[1], ValueToStringKey(args[1])); d > fsp {
			fsp = d
		}
	}
	const layout = "2006-01-02 15:04:05.000000"
	if fsp == 0 {
		return t.Format(layout[:19]), nil
	}
	return t.Format(layout[:20+fsp]), nil
}

// fractionDigits counts the fractional-second digits of a time text.
// argFractionDigits is the fractional digits a TIME function's argument
// gives its result: a DECIMAL's scale (a DOUBLE comes as a Decimal of six
// digits, query.timeFractionArguments), else the time text's digits.
func argFractionDigits(v interface{}, text string) int {
	if d, ok := v.(query.Decimal); ok {
		if _, frac, found := strings.Cut(string(d), "."); found {
			return min(len(frac), 6)
		}
		return 0
	}
	if arithmeticText(v) {
		// A string in number form keeps its digits too: TIME('1.50') is
		// 00:00:01.50.
		if m := numericPrefixRe.FindString(strings.TrimSpace(text)); m != "" && !strings.ContainsAny(m, "eE") {
			if _, frac, found := strings.Cut(m, "."); found {
				return min(len(frac), 6)
			}
		}
	}
	return fractionDigits(text)
}

func fractionDigits(s string) int {
	i := strings.LastIndexByte(s, '.')
	if i < 0 || !strings.Contains(s[:i], ":") {
		return 0
	}
	n := 0
	for _, r := range s[i+1:] {
		if r < '0' || r > '9' {
			break
		}
		n++
	}
	if n > 6 {
		n = 6
	}
	return n
}

func addTimeHandler(sign time.Duration) functionHandler {
	return func(args []interface{}) (interface{}, error) {
		if len(args) < 2 || anyNil(args) {
			return nil, nil
		}
		if addTimeDatetimeDelta(args[1]) {
			return nil, nil // a date-time is no interval: ADDTIME(t, '2024-02-29 13:45:10') is NULL
		}
		delta, ok := parseTimeArg(addTimeDeltaText(args[1])) // '12x' is 00:00:12, as in MySQL
		if !ok {
			return nil, nil
		}
		args[0] = signedTimeNumber(args[0])
		s := ValueToStringKey(args[0])
		// The result has the fractional digits of the wider argument, as
		// MySQL's ADDTIME(DATETIME(3) column, '01:00:00') prints
		// '... 13:00:00.000'.
		frac := fractionDigits(s)
		if n := fractionDigits(ValueToStringKey(args[1])); n > frac {
			frac = n
		}
		// Date text without a time is a TIME read by its leading number
		// (ADDTIME('2024-02-29', -1) is 00:20:23), as MySQL's get_time
		// reads it; a DATE value arrives as midnight (query.dateAsMidnight).
		if t, ok := parseFlexibleTime(s); ok && len(s) >= 10 && strings.ContainsAny(s, "-/") && !dateOnlyTimeRe.MatchString(strings.TrimSpace(s)) {
			return formatAddedDatetime(t.Add(sign*delta), frac), nil
		}
		if dateTimeNumber(args[0]) {
			// A number past TIME's range is a date-time number, as MySQL's
			// number_to_time reads it: ADDTIME(20240101123045, '1') is
			// 2024-01-01 12:30:46 (it was the TIME 12:30:46).
			t, ok := parseFlexibleTime(s)
			if !ok {
				return nil, nil
			}
			out := t.Add(sign * delta)
			if out.Year() > 9999 {
				return nil, nil
			}
			if strings.Contains(s, ".") {
				frac = 6 // a fractional number is read as DOUBLE: six digits
			}
			return formatAddedDatetime(out, frac), nil
		}
		base, ok := parseTimeArg(args[0])
		if !ok {
			return nil, nil
		}
		noteClippedTime(base+sign*delta, 0) // MySQL's warning drops the fraction here
		return padTimeFraction(formatTimeValue(base+sign*delta), frac), nil
	}
}

// formatAddedDatetime writes an ADDTIME/SUBTIME date-time result with
// frac fractional digits, or the digits it has when frac is 0.
func formatAddedDatetime(out time.Time, frac int) string {
	if frac > 0 {
		// A number's fraction counts too (fractionDigits reads time
		// text only): ADDTIME('... 10.5', -0.75) is '... 09.75', not
		// the '... 09.7' a one-digit format cut it to.
		if us := strings.TrimRight(fmt.Sprintf("%06d", out.Nanosecond()/1000), "0"); len(us) > frac {
			frac = len(us)
		}
		return out.Format("2006-01-02 15:04:05." + strings.Repeat("0", frac))
	}
	if out.Nanosecond() != 0 {
		return out.Format("2006-01-02 15:04:05.999999")
	}
	return out.Format("2006-01-02 15:04:05")
}

// dateTimeNumber reports a number MySQL's number_to_time reads as a
// date-time: 10000000000 and above (YYMMDDhhmmss, YYYYMMDDhhmmss).
func dateTimeNumber(v interface{}) bool {
	switch x := v.(type) {
	case int64:
		return x >= 1e10
	case uint64:
		return x >= 1e10
	case float64:
		return x >= 1e10
	}
	return false
}

// padTimeFraction writes TIME text t with frac fractional digits
// (formatTimeValue drops trailing zeros); a longer fraction is kept.
func padTimeFraction(t string, frac int) string {
	if frac == 0 {
		return t
	}
	dot := strings.IndexByte(t, '.')
	if dot < 0 {
		return t + "." + strings.Repeat("0", frac)
	}
	if have := len(t) - dot - 1; have < frac {
		return t + strings.Repeat("0", frac-have)
	}
	return t
}

// mysqlInetAton is MySQL's INET_ATON: up to four dot-separated parts of
// 0-255, the last filling the remaining low bytes ('127.1' is 127.0.0.1,
// '0.1.255' is 0.1.0.255, '127' is 127); a trailing dot or anything else
// is NULL.
func mysqlInetAton(s string) (int64, bool) {
	if s == "" || strings.HasSuffix(s, ".") {
		return 0, false
	}
	var result, part int64
	dots := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= '0' && c <= '9':
			part = part*10 + int64(c-'0')
			if part > 255 {
				return 0, false
			}
		case c == '.':
			dots++
			if dots > 3 {
				return 0, false
			}
			result = result<<8 + part
			part = 0
		default:
			return 0, false
		}
	}
	switch dots {
	case 1:
		result <<= 16
	case 2:
		result <<= 8
	}
	return result<<8 + part, true
}

// extractTimeHandler is EXTRACT of a unit with time parts
// (query.ExtractTimeFunction): each part takes two digits, MICROSECOND six
// (EXTRACT(DAY_MICROSECOND FROM '2024-02-29 23:59:59.999') is
// 29235959999000); a TIME value contributes its full hours and no days,
// and a negative one makes the result negative, as in MySQL.
// extractTimeText reads text EXTRACT's time units take as a TIME the
// way HOUR() does: a date alone by its leading number ('2024-02-29' is
// 00:20:24) and digits past TIME's range clipped ('20240105' is
// 838:59:59).
func extractTimeText(v interface{}, text string) (time.Duration, bool) {
	if !arithmeticText(v) {
		return 0, false
	}
	if dateOnlyTimeRe.MatchString(text) {
		return parseTimeArg(v)
	}
	return pastRangeTimeDigits(text)
}

// timeValueReads reports a value parseTimeValue reads as a TIME.
func timeValueReads(v interface{}) bool {
	_, ok := parseTimeValue(v)
	return ok
}

func extractTimeHandler(args []interface{}) (interface{}, error) {
	if len(args) != 2 || args[1] == nil {
		return nil, nil
	}
	unit, _ := toString(args[0])
	parts := query.ExtractTimeParts(strings.ToUpper(unit))
	if parts == nil {
		return nil, fmt.Errorf("unknown EXTRACT unit %s", unit)
	}
	v := args[1]
	var day int64
	var dur time.Duration
	text := strings.TrimSpace(ValueToStringKey(v))
	if d, ok := extractTimeText(v, text); ok {
		dur = d // read as HOUR() reads text: EXTRACT(MINUTE FROM '2024-02-29') is 20
	} else if n, number := timeArgNumber(v); number && n > -1e10 && n < 1e10 && !timeValueReads(v) {
		return nil, nil // EXTRACT(HOUR FROM 20240105) is NULL, as HOUR(20240105)
	} else if t, ok := parseFlexibleTimeValue(v); ok && !isTimeOnlyValue(v) {
		day = int64(t.Day())
		dur = time.Duration(t.Hour())*time.Hour + time.Duration(t.Minute())*time.Minute +
			time.Duration(t.Second())*time.Second + time.Duration(t.Nanosecond())
	} else if d, ok := parseTimeValue(v); ok {
		dur = d
	} else if z, zero := parseZeroDate(v); zero {
		// A zero date's day and clock: EXTRACT(HOUR FROM '0000-00-00
		// 10:00:00') is 10.
		day = int64(z.day)
		dur = time.Duration(z.hour)*time.Hour + time.Duration(z.minute)*time.Minute + time.Duration(z.second)*time.Second
		if z.frac != "" {
			f, _ := strconv.ParseFloat("0."+z.frac, 64)
			dur += time.Duration(math.Round(f*1e6)) * time.Microsecond
		}
	} else if arithmeticText(v) {
		d, ok := parseTimeArg(v) // a time before junk: EXTRACT(HOUR FROM '1:2:3abc') is 1
		if !ok {
			return nil, nil
		}
		dur = d
	} else {
		return nil, nil
	}
	neg := dur < 0
	if neg {
		dur = -dur
	}
	if day == 0 && dur > maxTimeValue {
		dur = maxTimeValue // a TIME is clipped: EXTRACT(HOUR FROM '839:00:00') is 838
	}
	hasDay := parts[0] == "DAY"
	var result int64
	for _, p := range parts {
		var n int64
		switch p {
		case "DAY":
			n = day
		case "HOUR":
			n = int64(dur / time.Hour)
			if hasDay && day > 0 {
				n %= 24
			}
		case "MINUTE":
			n = int64(dur/time.Minute) % 60
		case "SECOND":
			n = int64(dur/time.Second) % 60
		case "MICROSECOND":
			n = int64(dur%time.Second) / 1000
			result = result*1000000 + n
			continue
		}
		result = result*100 + n
	}
	if neg {
		result = -result
	}
	return result, nil
}

// isTimeOnlyValue reports whether v is a TIME rather than a date-time: a
// text without a date part ('12:30', '-1:00:00.5', '838:59:59') or a
// number short of a date number.
func isTimeOnlyValue(v interface{}) bool {
	switch n := v.(type) {
	case int64:
		return n < 1000000 && n > -1000000
	case float64:
		return n < 1000000 && n > -1000000
	}
	s := strings.TrimSpace(ValueToStringKey(v))
	return !strings.ContainsAny(s, "-/") || strings.HasPrefix(s, "-") && !strings.ContainsAny(s[1:], "-/")
}

// timediffKind classifies a TIMEDIFF argument: 2 a date-time, 1 a date
// without a time, 0 anything else (a time).
func timediffKind(s string) int {
	s = strings.TrimSpace(s)
	if len(s) < 8 {
		return 0
	}
	if _, ok := parseFlexibleTime(s); !ok {
		return 0
	}
	if !strings.ContainsAny(s[:8], "-/.") && len(s) < 14 {
		return 0 // '12:00:00', or a short number
	}
	if strings.ContainsAny(s, " T") || len(s) > 10 {
		return 2
	}
	return 1
}

// timeArgPrefixRe is the time at the start of a text: [-][D ]H[:M[:S]][.f].
var timeArgPrefixRe = regexp.MustCompile(`^-?(?:\d+ +)?\d+(?::\d+){0,2}(?:\.\d+)?`)

// parseTimeArg is parseTimeValue for function arguments: text with junk
// after a time is read up to the junk, as MySQL does with a warning
// (TIME('10:30x') is 10:30:00, HOUR('1:2:3abc') is 1). Writes keep
// parseTimeValue, whose strict refusal is the column's 1292.
func parseTimeArg(v interface{}) (time.Duration, bool) {
	d, _, ok := parseTimeArgText(v)
	return d, ok
}

// parseTimeArgText is parseTimeArg returning the text the time was read
// from (the prefix for junk-suffixed text).
func parseTimeArgText(v interface{}) (time.Duration, string, bool) {
	d, text, ok := parseTimeArgTextUnclipped(v)
	if ok && arithmeticText(v) {
		// str_to_time clips a text past TIME's range, so every function
		// reads 838:59:59: TIME_TO_SEC('900:00:00') is 3020399.
		if d > maxTimeValue {
			d = maxTimeValue
		} else if d < -maxTimeValue {
			d = -maxTimeValue
		}
	}
	return d, text, ok
}

func parseTimeArgTextUnclipped(v interface{}) (time.Duration, string, bool) {
	v = signedTimeNumber(v)
	text := strings.TrimSpace(ValueToStringKey(v))
	if arithmeticText(v) {
		if len(text) > 14 && strings.Trim(text, "0123456789") == "" {
			// More digits than a date-time has: str_to_time reads the
			// date-time of the first fourteen and drops the rest, as
			// junk (TIME('1111111111111111111') is 11:11:11).
			d, ok := parseTimeValue(text[:14])
			return d, text[:14], ok
		}
		if m := dateOnlyTimeRe.FindStringSubmatch(text); m != nil {
			// A date is read up to its first '-' as MySQL's str_to_time
			// reads it: TIME('2024-01-01') is 00:20:24 (it was 00:00:00).
			d, ok := parseTimeValue(m[1])
			return d, m[1], ok
		}
		if d, ok := pastRangeTimeDigits(text); ok {
			return d, text, true
		}
	}
	if d, ok := parseTimeValue(v); ok {
		return d, text, true
	}
	if !arithmeticText(v) {
		return 0, "", false
	}
	if d, ok := parseTimeValueMode(v, true); ok {
		return d, text, true
	}
	prefix := timeArgPrefixRe.FindString(text)
	if prefix == "" || prefix == text {
		return 0, "", false
	}
	if rest := strings.TrimLeft(text[len(prefix):], "eE"); len(rest) < len(text)-len(prefix) && rest != "" {
		// A number with an exponent is no time: MINUTE('-3.5e1') and
		// TIME('12e5') are NULL, while '12e' and '12ex' read 12.
		if c := strings.TrimLeft(rest, "+-"); c != "" && c[0] >= '0' && c[0] <= '9' {
			return 0, "", false
		}
	}
	d, ok := parseTimeValue(prefix)
	return d, prefix, ok
}

// dateOnlyTimeRe is a date without a time, read as a TIME by its
// leading number ('2024/02/29' and '2024-02-29x' too; a time after the
// date makes it a date-time).
var dateOnlyTimeRe = regexp.MustCompile(`^(-?\d+)[-/]\d{1,2}[-/]\d{1,2}(?:[^\d\s:.][^:]*|\s*)$`)

// pastRangeTimeDigits reads text of digits [H...]HHMMSS whose hours pass
// TIME's range and whose minutes and seconds are valid as MySQL does:
// clipped to 838:59:59 (TIME('20240101'); it was NULL).
func pastRangeTimeDigits(text string) (time.Duration, bool) {
	neg := strings.HasPrefix(text, "-")
	digits := strings.TrimPrefix(text, "-")
	whole := text
	if i := strings.IndexByte(digits, '.'); i >= 0 {
		// A fraction of the seconds: TIME('20240105.5') is 838:59:59.0.
		if strings.Trim(digits[i+1:], "0123456789") != "" {
			return 0, false
		}
		digits = digits[:i]
		whole = strings.SplitN(text, ".", 2)[0]
	}
	// From 12 characters str_to_time reads a date-time instead.
	if len(digits) < 7 || len(whole) >= 12 || strings.Trim(digits, "0123456789") != "" {
		return 0, false
	}
	h, err := strconv.ParseInt(digits[:len(digits)-4], 10, 64)
	m, s := digits[len(digits)-4:len(digits)-2], digits[len(digits)-2:]
	if err != nil || h <= 838 || m > "59" || s > "59" {
		return 0, false
	}
	if neg {
		return -maxTimeValue, true
	}
	return maxTimeValue, true
}

// signedTimeNumber is a BIGINT UNSIGNED value past BIGINT read as the
// signed integer MySQL's val_int gives a TIME argument:
// TIME(18446744073709551615) and CAST(18446744073709551615 AS TIME) are
// -00:00:01 (they were NULL). Other values are returned unchanged.
func signedTimeNumber(v interface{}) interface{} {
	if u, ok := v.(uint64); ok && u > math.MaxInt64 {
		return int64(u) // #nosec G115 -- MySQL's two's complement reading
	}
	return v
}

// convRange is CONV's 64-bit value of the digits n (negated when neg), as
// MySQL's my_strntoull/my_strntoll read it: a positive from_base is
// unsigned (past 2^64-1 it is 2^64-1, a negative value wraps), a negative
// one signed (clamped to BIGINT); a positive to_base prints the value
// unsigned (two's complement), a negative one signed.
// CONV('99999999999999999999', 10, 2) was the number's 67 bits.
func convRange(n *big.Int, neg, unsignedIn, unsignedOut bool) *big.Int {
	two64 := new(big.Int).Lsh(big.NewInt(1), 64)
	maxU := new(big.Int).Sub(two64, big.NewInt(1))
	minS := new(big.Int).Neg(new(big.Int).Lsh(big.NewInt(1), 63))
	maxS := new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 63), big.NewInt(1))
	if unsignedIn {
		switch {
		case n.Cmp(maxU) > 0:
			n = maxU
		case neg && n.Sign() != 0:
			n = new(big.Int).Sub(two64, n)
		}
		if !unsignedOut && n.Cmp(maxS) > 0 {
			n = new(big.Int).Sub(n, two64)
		}
		return n
	}
	if neg {
		n = new(big.Int).Neg(n)
	}
	if n.Cmp(maxS) > 0 {
		n = maxS
	} else if n.Cmp(minS) < 0 {
		n = minS
	}
	if unsignedOut && n.Sign() < 0 {
		n = new(big.Int).Add(n, two64)
	}
	return n
}

// addTimeDatetimeDelta reports an ADDTIME/SUBTIME second argument that is
// a date-time (text with a date and a time, or a date-time number), which
// MySQL refuses with NULL; a 'T'-separated text is read as a time by its
// leading number, as MySQL reads it.
func addTimeDatetimeDelta(v interface{}) bool {
	if isTextValue(v) {
		s := ValueToStringKey(v)
		return timediffKind(s) == 2 && !strings.ContainsRune(s, 'T')
	}
	return dateTimeNumber(signedTimeNumber(v)) // 18446744073709551614 is -2
}

// addTimeDeltaText is the part of a 'T'-separated date-time that MySQL
// reads as ADDTIME's interval: its leading number ('2024-02-29T01:00:00'
// adds 00:20:24).
func addTimeDeltaText(v interface{}) interface{} {
	if !isTextValue(v) {
		return v
	}
	s := ValueToStringKey(v)
	if i := strings.IndexByte(s, 'T'); i > 0 && timediffKind(s) == 2 {
		if j := strings.IndexByte(s, '-'); j > 0 {
			return s[:j]
		}
	}
	return v
}
