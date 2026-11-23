package catalog

import (
	"crypto/md5" // #nosec G501 -- MD5() is a MySQL SQL builtin, not used for security
	"crypto/rand"
	"crypto/sha1" // #nosec G505 -- SHA1() is a MySQL SQL builtin, not used for security
	"crypto/sha256"
	"crypto/sha512"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"hash/crc32"
	"math"
	"math/big"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// This file implements MySQL scalar functions that are commonly emitted by
// ORMs and MySQL clients but were missing from the main dispatch table.
// Registering them here via init keeps the large literal in catalog_eval.go
// unchanged; package-level map initialisation runs before init, so the map is
// always populated by the time these entries are added.
func init() {
	for name, handler := range mysqlCompatHandlers {
		scalarFunctionHandlers[name] = handler
	}
	// MySQL's IF(cond, then, else) is IIF under another name. The lazy path in
	// FunctionCall.Evaluate already treats them alike; this covers callers that
	// pre-evaluate arguments and dispatch through the scalar table.
	scalarFunctionHandlers["IF"] = scalarFunctionHandlers["IIF"]
}

// mysqlCompatDateArg resolves an optional date argument, defaulting to now.
// It reports false when an argument was supplied but is NULL or unparseable,
// which MySQL surfaces as a NULL result.
func mysqlCompatDateArg(args []interface{}) (time.Time, bool) {
	if len(args) == 0 || args[0] == nil {
		if len(args) > 0 {
			return time.Time{}, false
		}
		return clockNow(), true
	}
	t, ok := parseFlexibleTime(ValueToStringKey(args[0]))
	if !ok {
		return time.Time{}, false
	}
	return t, true
}

// maxUnixTimestamp is the last second UNIX_TIMESTAMP and FROM_UNIXTIME
// cover in MySQL 8.4 (3001-01-18 23:59:59 UTC); past it they give 0 and
// NULL.
const maxUnixTimestamp = 32536771199

var mysqlCompatHandlers = map[string]functionHandler{
	// ---- string length ----

	// CHAR_LENGTH counts characters, unlike LENGTH which counts bytes.
	"CHAR_LENGTH":      charLengthHandler,
	"CHARACTER_LENGTH": charLengthHandler,

	"BIT_LENGTH": func(args []interface{}) (interface{}, error) {
		if len(args) < 1 || args[0] == nil {
			return nil, nil
		}
		return int64(len(ValueToStringKey(args[0]))) * 8, nil
	},

	// ORD returns the numeric value of the leftmost character. For a
	// multi-byte character MySQL folds the bytes big-endian:
	// (b0<<16)+(b1<<8)+b2 for a 3-byte sequence.
	"ORD": func(args []interface{}) (interface{}, error) {
		if len(args) < 1 || args[0] == nil {
			return nil, nil
		}
		s := ValueToStringKey(args[0])
		if s == "" {
			return int64(0), nil
		}
		r, size := utf8.DecodeRuneInString(s)
		if r == utf8.RuneError && size <= 1 {
			return int64(s[0]), nil
		}
		var v int64
		for i := 0; i < size; i++ {
			v = v<<8 | int64(s[i])
		}
		return v, nil
	},

	"SPACE": func(args []interface{}) (interface{}, error) {
		if len(args) < 1 || args[0] == nil {
			return nil, nil
		}
		n, err := boundedStringSizeArg(args[0], "SPACE", maxStringResultLen)
		if err != nil {
			return nil, nil // past the size limit: NULL, as MySQL past max_allowed_packet
		}
		if n <= 0 {
			return "", nil
		}
		return strings.Repeat(" ", n), nil
	},

	// ELT(N, str1, str2, ...) returns the N-th string (1-based).
	// INSERT(str, pos, len, newstr): str with len characters from pos
	// replaced by newstr; str unchanged when pos is out of range.
	"INSERT": func(args []interface{}) (interface{}, error) {
		if len(args) != 4 {
			return nil, fmt.Errorf("INSERT requires 4 arguments")
		}
		for _, a := range args {
			if a == nil {
				return nil, nil
			}
		}
		str := []rune(ValueToStringKey(args[0]))
		pos, ok1 := toFloat64(args[1])
		n, ok2 := toFloat64(args[2])
		if !ok1 || !ok2 {
			return nil, nil
		}
		start := int64(pos)
		if start < 1 || start > int64(len(str)) {
			return string(str), nil
		}
		end := int64(len(str))
		if count := int64(n); count >= 0 && count < end-(start-1) {
			end = start - 1 + count
		}
		return string(str[:start-1]) + ValueToStringKey(args[3]) + string(str[end:]), nil
	},

	"ELT": func(args []interface{}) (interface{}, error) {
		if len(args) < 2 || args[0] == nil {
			return nil, nil
		}
		n, ok := toFloat64(args[0])
		if !ok {
			return nil, nil
		}
		idx := int(n)
		if idx < 1 || idx > len(args)-1 {
			return nil, nil
		}
		if args[idx] == nil {
			return nil, nil
		}
		return ValueToStringKey(args[idx]), nil
	},

	// FIELD(str, s1, s2, ...) returns the 1-based index of the first match,
	// or 0 when there is none.
	"FIELD": func(args []interface{}) (interface{}, error) {
		if len(args) < 2 || args[0] == nil {
			return int64(0), nil
		}
		needle := ValueToStringKey(args[0])
		for i := 1; i < len(args); i++ {
			if args[i] == nil {
				continue
			}
			if ValueToStringKey(args[i]) == needle {
				return int64(i), nil
			}
		}
		return int64(0), nil
	},

	// ---- encoding / radix ----

	"UNHEX": func(args []interface{}) (interface{}, error) {
		if len(args) < 1 || args[0] == nil {
			return nil, nil
		}
		h := ValueToStringKey(args[0])
		if len(h)%2 == 1 {
			h = "0" + h // MySQL: UNHEX('123') is 0x0123
		}
		b, err := hex.DecodeString(h)
		if err != nil {
			// MySQL returns NULL for non-hex input rather than erroring.
			return nil, nil
		}
		return string(b), nil
	},

	"BIN": func(args []interface{}) (interface{}, error) {
		return formatRadix(args, 2)
	},
	"OCT": func(args []interface{}) (interface{}, error) {
		return formatRadix(args, 8)
	},

	// TO_BASE64 follows MySQL: standard base-64 alphabet with a newline
	// embedded after every 76 characters of encoded output (FROM_BASE64
	// skips them again). NULL arguments yield NULL.
	"TO_BASE64": func(args []interface{}) (interface{}, error) {
		if len(args) < 1 || args[0] == nil {
			return nil, nil
		}
		return insertBase64Breaks(base64.StdEncoding.EncodeToString([]byte(ValueToStringKey(args[0])))), nil
	},
	// FROM_BASE64 follows MySQL: whitespace (including the newlines
	// TO_BASE64 embeds) is ignored while decoding, and an invalid base-64
	// string yields NULL rather than an error.
	"FROM_BASE64": func(args []interface{}) (interface{}, error) {
		if len(args) < 1 || args[0] == nil {
			return nil, nil
		}
		b, err := base64.StdEncoding.DecodeString(stripBase64Whitespace(ValueToStringKey(args[0])))
		if err != nil {
			return nil, nil
		}
		return string(b), nil
	},

	// ---- hashing ----

	"MD5": func(args []interface{}) (interface{}, error) {
		if len(args) < 1 || args[0] == nil {
			return nil, nil
		}
		sum := md5.Sum([]byte(ValueToStringKey(args[0]))) // #nosec G401 -- SQL builtin, not security
		return hex.EncodeToString(sum[:]), nil
	},
	"SHA1": sha1Handler,
	"SHA":  sha1Handler,
	"SHA2": func(args []interface{}) (interface{}, error) {
		if len(args) < 1 || args[0] == nil {
			return nil, nil
		}
		width := 256
		if len(args) >= 2 && args[1] == nil {
			return nil, nil // SHA2(x, NULL) is NULL, as in MySQL
		}
		if len(args) >= 2 && args[1] != nil {
			if f, ok := toFloat64(args[1]); ok && f != 0 {
				width = int(f)
			}
		}
		data := []byte(ValueToStringKey(args[0]))
		switch width {
		case 224:
			sum := sha256.Sum224(data)
			return hex.EncodeToString(sum[:]), nil
		case 256:
			sum := sha256.Sum256(data)
			return hex.EncodeToString(sum[:]), nil
		case 384:
			sum := sha512.Sum384(data)
			return hex.EncodeToString(sum[:]), nil
		case 512:
			sum := sha512.Sum512(data)
			return hex.EncodeToString(sum[:]), nil
		default:
			// MySQL returns NULL for unsupported widths.
			return nil, nil
		}
	},
	"CRC32": func(args []interface{}) (interface{}, error) {
		if len(args) < 1 || args[0] == nil {
			return nil, nil
		}
		return int64(crc32.ChecksumIEEE([]byte(ValueToStringKey(args[0])))), nil
	},

	// ---- random / identity ----

	// RAND returns a float in [0,1): crypto/rand without a seed, MySQL's
	// sequence for RAND(N) (catalog_rand_seeded.go).
	"RAND": func(args []interface{}) (interface{}, error) {
		if len(args) > 0 {
			return seededRand(0, randSeed(args[0])), nil
		}
		const precision = 1 << 53
		n, err := rand.Int(rand.Reader, big.NewInt(precision))
		if err != nil {
			return float64(0), nil
		}
		return float64(n.Int64()) / float64(precision), nil
	},

	// RAND_SEQ is RAND(N) at a call site (query's FunctionCall.Evaluate
	// passes the site): one sequence per site and statement.
	"RAND_SEQ": func(args []interface{}) (interface{}, error) {
		if len(args) != 2 {
			return nil, fmt.Errorf("RAND_SEQ requires 2 arguments")
		}
		site, _ := args[1].(int64)
		return seededRand(site, randSeed(args[0])), nil
	},

	// RAND_RESEED is RAND(col): seeded again on each row (query's
	// FunctionCall.Evaluate picks it for a seed that is not constant).
	"RAND_RESEED": func(args []interface{}) (interface{}, error) {
		if len(args) == 0 {
			return nil, fmt.Errorf("RAND_RESEED requires 1 argument")
		}
		return newMySQLRand(randSeed(args[0])).next(), nil
	},

	// FOUND_ROWS() is a session value the engine substitutes at parse time
	// (query.ParseWithVariables); this is its value before any SELECT ran.
	"FOUND_ROWS": func(args []interface{}) (interface{}, error) {
		return int64(0), nil
	},

	"UUID": func(args []interface{}) (interface{}, error) {
		var b [16]byte
		if _, err := rand.Read(b[:]); err != nil {
			return nil, fmt.Errorf("UUID: %w", err)
		}
		b[6] = (b[6] & 0x0f) | 0x40 // version 4
		b[8] = (b[8] & 0x3f) | 0x80 // RFC 4122 variant
		return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16]), nil
	},

	// ---- NULL handling ----

	// XOR(a, b) is the logical XOR operator (parseXor): NULL when either
	// side is NULL, else whether exactly one side is true.
	"XOR": func(args []interface{}) (interface{}, error) {
		if len(args) != 2 {
			return nil, fmt.Errorf("XOR requires 2 arguments")
		}
		if args[0] == nil || args[1] == nil {
			return nil, nil
		}
		if toBool(args[0]) != toBool(args[1]) {
			return int64(1), nil
		}
		return int64(0), nil
	},
	"ISNULL": func(args []interface{}) (interface{}, error) {
		if len(args) < 1 {
			return nil, fmt.Errorf("ISNULL requires 1 argument")
		}
		if args[0] == nil {
			return int64(1), nil
		}
		return int64(0), nil
	},

	// ---- date / time ----

	"CURDATE": func(args []interface{}) (interface{}, error) {
		return clockNow().Format("2006-01-02"), nil
	},
	"CURTIME": func(args []interface{}) (interface{}, error) {
		return clockNow().Format("15:04:05"), nil
	},

	// a DIV b: integer division, truncated toward zero. A zero divisor is
	// an error, like a / 0 (MySQL returns NULL; see CLAUDE.md).
	"INTDIV": func(args []interface{}) (interface{}, error) {
		if len(args) != 2 {
			return nil, fmt.Errorf("DIV requires two operands")
		}
		if args[0] == nil || args[1] == nil {
			return nil, nil
		}
		a, aInt := args[0].(int64)
		b, bInt := args[1].(int64)
		if aInt && bInt {
			if b == 0 {
				return divisionByZero()
			}
			if a == math.MinInt64 && b == -1 {
				return nil, fmt.Errorf("BIGINT value is out of range in DIV")
			}
			return a / b, nil
		}
		if q, ok, err := exactIntegerDiv(args[0], args[1]); ok || err != nil {
			return q, err
		}
		x, okX := toFloat64(leadingNumberOperand(args[0]))
		y, okY := toFloat64(leadingNumberOperand(args[1]))
		if !okX || !okY {
			return nil, fmt.Errorf("DIV requires numeric operands")
		}
		if y == 0 {
			return divisionByZero()
		}
		q := math.Trunc(x / y)
		if q >= 9.223372036854775807e18 || q < -9.223372036854775808e18 {
			return nil, fmt.Errorf("BIGINT value is out of range in DIV")
		}
		return int64(q), nil
	},

	"UTC_TIMESTAMP": func(args []interface{}) (interface{}, error) {
		return clockNow().UTC().Format("2006-01-02 15:04:05"), nil
	},
	"UTC_DATE": func(args []interface{}) (interface{}, error) {
		return clockNow().UTC().Format("2006-01-02"), nil
	},
	"UTC_TIME": func(args []interface{}) (interface{}, error) {
		return clockNow().UTC().Format("15:04:05"), nil
	},

	// TIMESTAMPDIFF(unit, a, b): b - a in whole units, truncated toward
	// zero; months (and quarters, years) count only completed months.
	"TIMESTAMPDIFF": func(args []interface{}) (interface{}, error) {
		if len(args) != 3 {
			return nil, fmt.Errorf("TIMESTAMPDIFF requires 3 arguments")
		}
		if args[0] == nil || args[1] == nil || args[2] == nil {
			return nil, nil
		}
		a, okA := parseFlexibleTime(ValueToStringKey(args[1]))
		b, okB := parseFlexibleTime(ValueToStringKey(args[2]))
		if !okA || !okB {
			return nil, nil
		}
		return mysqlTimestampDiff(strings.ToUpper(ValueToStringKey(args[0])), a, b)
	},

	// TIMESTAMPADD(unit, n, t) is DATE_ADD(t, INTERVAL n unit).
	"TIMESTAMPADD": func(args []interface{}) (interface{}, error) {
		if len(args) != 3 {
			return nil, fmt.Errorf("TIMESTAMPADD requires 3 arguments")
		}
		if args[0] == nil || args[1] == nil || args[2] == nil {
			return nil, nil
		}
		n, ok := toFloat64(args[1])
		if !ok {
			return nil, nil
		}
		unit := strings.ToUpper(ValueToStringKey(args[0]))
		if !mysqlIntervalUnits[unit] {
			return nil, fmt.Errorf("TIMESTAMPADD: unknown unit %s", unit)
		}
		// The amount rounds, or keeps a fraction of seconds, as INTERVAL
		// does (TIMESTAMPADD(SECOND, 1.5, d) adds 1.5 s).
		iv, err := (&query.IntervalExpr{Value: &query.NumberLiteral{Value: n}, Unit: unit}).Evaluate(nil)
		if err != nil || iv == nil {
			return nil, err
		}
		return dateAddDays(1)([]interface{}{args[2], iv})
	},

	"UNIX_TIMESTAMP": func(args []interface{}) (interface{}, error) {
		t, ok := mysqlCompatDateArg(args)
		if !ok {
			if len(args) > 0 {
				if _, isZero := parseZeroDate(args[0]); isZero {
					return int64(0), nil // UNIX_TIMESTAMP('0000-00-00') is 0
				}
			}
			return nil, nil
		}
		if len(args) > 0 {
			// A date-time is read in the session's time zone.
			t = time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), clockLocation())
			// A date-time written with fractional seconds keeps them:
			// UNIX_TIMESTAMP('2015-11-13 10:20:19.012') is 1447410019.012.
			// (Column values are StringBoxes: a DATETIME(3) column kept them
			// too only once read as text.)
			if s, isText := toString(args[0]); isText && t.Unix() >= 0 && t.Unix() <= maxUnixTimestamp {
				if i := strings.LastIndexByte(s, '.'); i > 0 && strings.Contains(s[:i], ":") {
					frac := strings.TrimSpace(s[i+1:])
					if f, err := strconv.ParseFloat("0."+frac, 64); err == nil && frac != "" && len(frac) <= 6 {
						v, _ := strconv.ParseFloat(strconv.FormatInt(t.Unix(), 10)+"."+frac, 64)
						if f >= 0 {
							return v, nil
						}
					}
				}
			}
		}
		if t.Unix() < 0 || t.Unix() > maxUnixTimestamp {
			return int64(0), nil // MySQL: 0 before the epoch and past its range
		}
		return t.Unix(), nil
	},

	"FROM_UNIXTIME": func(args []interface{}) (interface{}, error) {
		if len(args) < 1 || args[0] == nil {
			return nil, nil
		}
		secs, ok := toFloat64(args[0])
		if !ok || secs < 0 || secs >= maxUnixTimestamp+1 {
			return nil, nil // MySQL: NULL before the epoch and past its range
		}
		// In the session's time zone (UTC unless SET time_zone), like
		// UNIX_TIMESTAMP, so the two round-trip.
		// A fraction is kept with the argument's decimals (a string's:
		// six), as MySQL does: FROM_UNIXTIME(1718445600.5) ends in .5.
		decimals := 0
		switch a := args[0].(type) {
		case string:
			if strings.Contains(a, ".") {
				decimals = 6
			}
		case float64:
			if a != math.Trunc(a) {
				text := strconv.FormatFloat(a, 'f', -1, 64)
				decimals = len(text) - strings.IndexByte(text, '.') - 1
			}
		case query.Decimal: // more digits than a float64 holds
			if text := ValueToStringKey(a); strings.Contains(text, ".") {
				decimals = len(text) - strings.IndexByte(text, '.') - 1
			}
		}
		if decimals > 6 {
			decimals = 6
		}
		whole := math.Floor(secs)
		micros := int64(math.Round((secs - whole) * 1e6))
		if decimals == 0 {
			micros = 0
		}
		t := time.Unix(int64(whole), micros*1000).In(clockLocation())
		if len(args) >= 2 && args[1] != nil {
			return applyMySQLDateFormat(ValueToStringKey(args[1]), t), nil
		}
		if decimals > 0 {
			return t.Format("2006-01-02 15:04:05." + strings.Repeat("0", decimals)), nil
		}
		return t.Format("2006-01-02 15:04:05"), nil
	},

	"DATE_FORMAT": func(args []interface{}) (interface{}, error) {
		if len(args) < 2 || args[0] == nil || args[1] == nil {
			return nil, nil
		}
		t, ok := parseFlexibleTime(ValueToStringKey(args[0]))
		if !ok {
			if z, isZero := parseZeroDate(args[0]); isZero {
				return formatZeroDate(ValueToStringKey(args[1]), z), nil
			}
			return nil, nil
		}
		return applyMySQLDateFormat(ValueToStringKey(args[1]), t), nil
	},

	"STR_TO_DATE": func(args []interface{}) (interface{}, error) {
		if len(args) < 2 || args[0] == nil || args[1] == nil {
			return nil, nil
		}
		return mysqlStrToDate(ValueToStringKey(args[0]), ValueToStringKey(args[1])), nil
	},

	"LAST_DAY": func(args []interface{}) (interface{}, error) {
		t, ok := mysqlCompatDateArg(args)
		if !ok {
			return nil, nil
		}
		// Day 0 of the following month is the last day of this one.
		last := time.Date(t.Year(), t.Month()+1, 0, 0, 0, 0, 0, t.Location())
		return last.Format("2006-01-02"), nil
	},

	// WEEK returns the week number for a date under WEEK()'s 0..7 mode table
	// (default mode 0). Unlike YEARWEEK it does not roll the year: modes
	// 0/1/4/5 report week 00 for days before week 1, and modes 2/3/6/7 use
	// week-year numbering (range 1-53). NULL dates and NULL or out-of-range
	// modes yield NULL.
	"WEEK": func(args []interface{}) (interface{}, error) {
		t, mode, ok := mysqlDateAndMode(args)
		if !ok {
			return nil, nil
		}
		return int64(mysqlWeek(t, mode)), nil
	},

	// YEARWEEK returns year*100 + week with week-year semantics: the result
	// year may differ from the date's year for the first and last week of
	// the year, so WEEK()'s week 00 never appears. The optional mode uses
	// WEEK()'s 0..7 table (rounded like MySQL's numeric cast); modes outside
	// that range yield NULL.
	"YEARWEEK": func(args []interface{}) (interface{}, error) {
		t, mode, ok := mysqlDateAndMode(args)
		if !ok {
			return nil, nil
		}
		year, week := mysqlYearWeek(t, mode)
		return int64(year)*100 + int64(week), nil
	},
}

func charLengthHandler(args []interface{}) (interface{}, error) {
	if len(args) < 1 || args[0] == nil {
		return nil, nil
	}
	return int64(utf8.RuneCountInString(ValueToStringKey(args[0]))), nil
}

func sha1Handler(args []interface{}) (interface{}, error) {
	if len(args) < 1 || args[0] == nil {
		return nil, nil
	}
	sum := sha1.Sum([]byte(ValueToStringKey(args[0]))) // #nosec G401 -- SQL builtin, not security
	return hex.EncodeToString(sum[:]), nil
}

// formatRadix renders an integer argument in the given base, as BIN and OCT do.
func formatRadix(args []interface{}, base int) (interface{}, error) {
	if len(args) < 1 || args[0] == nil {
		return nil, nil
	}
	// MySQL reads the argument as a 64-bit unsigned number: a string by
	// its leading number (BIN('12abc') is 1100, BIN('bb') 0; '' is NULL),
	// a negative value in two's complement (BIN(-1) is 64 ones).
	v := args[0]
	if s, isText := toString(v); isText {
		if s == "" {
			return nil, nil
		}
		v = arithmeticOperand(s)
	}
	if u, isUnsigned := v.(uint64); isUnsigned {
		return strconv.FormatUint(u, base), nil
	}
	if i, isInt := v.(int64); isInt {
		return strconv.FormatUint(uint64(i), base), nil
	}
	n, ok := toFloat64(v)
	if !ok {
		return nil, nil
	}
	if n >= 18446744073709551615.0 {
		return strconv.FormatUint(math.MaxUint64, base), nil
	}
	if n >= 9223372036854775808.0 {
		return strconv.FormatUint(uint64(n), base), nil
	}
	return strconv.FormatUint(uint64(int64(n)), base), nil
}

// applyMySQLDateFormat implements MySQL's DATE_FORMAT specifiers. These differ
// from strftime (handled by applyStrftime): MySQL uses %i for minutes and %M
// for the month name, where strftime uses %M for minutes.
func applyMySQLDateFormat(format string, t time.Time) string {
	var b strings.Builder
	for i := 0; i < len(format); i++ {
		if format[i] != '%' || i+1 >= len(format) {
			b.WriteByte(format[i])
			continue
		}
		i++
		switch format[i] {
		case 'Y':
			fmt.Fprintf(&b, "%04d", t.Year())
		case 'y':
			fmt.Fprintf(&b, "%02d", t.Year()%100)
		case 'm':
			fmt.Fprintf(&b, "%02d", int(t.Month()))
		case 'c':
			fmt.Fprintf(&b, "%d", int(t.Month()))
		case 'D':
			fmt.Fprintf(&b, "%d%s", t.Day(), mysqlDayOrdinal(t.Day()))
		case 'd':
			fmt.Fprintf(&b, "%02d", t.Day())
		case 'e':
			fmt.Fprintf(&b, "%d", t.Day())
		case 'H':
			fmt.Fprintf(&b, "%02d", t.Hour())
		case 'k':
			fmt.Fprintf(&b, "%d", t.Hour())
		case 'h', 'I':
			fmt.Fprintf(&b, "%02d", hour12(t))
		case 'l':
			fmt.Fprintf(&b, "%d", hour12(t))
		case 'i':
			fmt.Fprintf(&b, "%02d", t.Minute())
		case 'S', 's':
			fmt.Fprintf(&b, "%02d", t.Second())
		case 'f':
			fmt.Fprintf(&b, "%06d", t.Nanosecond()/1000)
		case 'p':
			b.WriteString(t.Format("PM"))
		case 'M':
			b.WriteString(t.Month().String())
		case 'b':
			b.WriteString(t.Format("Jan"))
		case 'W':
			b.WriteString(t.Weekday().String())
		case 'a':
			b.WriteString(t.Format("Mon"))
		case 'j':
			fmt.Fprintf(&b, "%03d", t.YearDay())
		case 'T':
			fmt.Fprintf(&b, "%02d:%02d:%02d", t.Hour(), t.Minute(), t.Second())
		case 'r':
			fmt.Fprintf(&b, "%02d:%02d:%02d %s", hour12(t), t.Minute(), t.Second(), t.Format("PM"))
		case 'U':
			fmt.Fprintf(&b, "%02d", mysqlWeekMode0(t))
		case 'u':
			fmt.Fprintf(&b, "%02d", mysqlWeekMode1(t))
		case 'V':
			wk, _ := mysqlWeekMode2(t)
			fmt.Fprintf(&b, "%02d", wk)
		case 'v':
			_, wk := t.ISOWeek()
			fmt.Fprintf(&b, "%02d", wk)
		case 'X':
			_, yr := mysqlWeekMode2(t)
			fmt.Fprintf(&b, "%04d", yr)
		case 'x':
			yr, _ := t.ISOWeek()
			fmt.Fprintf(&b, "%04d", yr)
		case 'w':
			fmt.Fprintf(&b, "%d", int(t.Weekday()))
		case '%':
			b.WriteByte('%')
		default:
			b.WriteByte(format[i])
		}
	}
	return b.String()
}

// hour12 converts to a 12-hour clock value (12 for midnight and noon).
func hour12(t time.Time) int {
	h := t.Hour() % 12
	if h == 0 {
		h = 12
	}
	return h
}

// mysqlWeekMode0 implements DATE_FORMAT %U (MySQL WEEK() mode 0): weeks start
// on Sunday and week 01 begins at the first Sunday of the year; the days
// before it report week 00. ISOWeek() must not be used here: ISO numbering is
// Monday-first with a 4-day rule and rolls across year boundaries.
func mysqlWeekMode0(t time.Time) int {
	jan1 := time.Date(t.Year(), 1, 1, 0, 0, 0, 0, t.Location())
	firstSunday := 1 + ((7 - int(jan1.Weekday())) % 7) // YearDay of the first Sunday
	yd := t.YearDay()
	if yd < firstSunday {
		return 0
	}
	return (yd-firstSunday)/7 + 1
}

// mysqlWeekMode1 implements DATE_FORMAT %u (MySQL WEEK() mode 1): weeks start
// on Monday and week 01 is the first week with four or more days in the year.
// Years beginning Friday–Sunday contribute only 1–3 days to their opening
// Monday-week, so those leading days report week 00; years beginning
// Monday–Thursday keep the week containing Jan 1 as week 01.
func mysqlWeekMode1(t time.Time) int {
	jan1 := time.Date(t.Year(), 1, 1, 0, 0, 0, 0, t.Location())
	mondayIndex := (int(jan1.Weekday()) + 6) % 7 // Monday = 0 .. Sunday = 6
	yd := t.YearDay()
	if mondayIndex >= 4 {
		if yd <= 7-mondayIndex {
			return 0
		}
		return (yd-8+mondayIndex)/7 + 1
	}
	return (yd-1+mondayIndex)/7 + 1
}

// mysqlWeekMode2 reports DATE_FORMAT %V/%X (MySQL WEEK() mode 2): %U numbering
// with week-year semantics. Days in week 00 belong to the previous year's
// final week (%V = that week number, %X = that year); the year end never rolls
// forward because week 01 always starts at the first Sunday of the year.
func mysqlWeekMode2(t time.Time) (week, year int) {
	year = t.Year()
	week = mysqlWeekMode0(t)
	if week != 0 {
		return week, year
	}
	// Week 00: the week opened in the previous year, so report that year's
	// final mode-0 week (Dec 31 is always past the first Sunday, so the
	// recursion terminates after one step).
	prevDec31 := time.Date(year-1, 12, 31, 0, 0, 0, 0, t.Location())
	return mysqlWeekMode0(prevDec31), year - 1
}

// mysqlDayOrdinal renders DATE_FORMAT %D's English ordinal suffix
// ("1st".."31st"). The 11th-13th take "th" despite ending in 1-3.
func mysqlDayOrdinal(day int) string {
	if d := day % 100; d == 11 || d == 12 || d == 13 {
		return "th"
	}
	switch day % 10 {
	case 1:
		return "st"
	case 2:
		return "nd"
	case 3:
		return "rd"
	default:
		return "th"
	}
}

// mysqlYearWeek reports MySQL YEARWEEK(date, mode): the week-year variant of
// WEEK()'s mode table, in which the result year rolls for the first and last
// week of the year. Because YEARWEEK never reports week 00, WEEK()'s
// "leading days are week 0" cases collapse into the neighbouring year and
// the eight modes reduce to four week-year algorithms: {0,2} Sunday-first
// week 1 at the first Sunday, {1,3} ISO-8601, {4,6} Sunday-first week 1 at
// the first 4-day week, {5,7} Monday-first week 1 at the first Monday.
func mysqlYearWeek(t time.Time, mode int) (int, int) {
	switch {
	case mode == 1 || mode == 3:
		return t.ISOWeek()
	case mode == 4 || mode == 6:
		return mysqlYearWeekMajority(t, time.Sunday)
	case mode == 5 || mode == 7:
		return mysqlYearWeekFirstAnchor(t, time.Monday)
	default: // modes 0 and 2
		w, y := mysqlWeekMode2(t)
		return y, w
	}
}

// mysqlWeekStart returns the start of t's week, whose days run from
// anchorWeekday. Calendar arithmetic is done in UTC so day boundaries are
// exact regardless of the location attached to t.
func mysqlWeekStart(t time.Time, anchorWeekday time.Weekday) time.Time {
	utc := t.UTC()
	return utc.AddDate(0, 0, -((int(utc.Weekday()) - int(anchorWeekday) + 7) % 7))
}

// mysqlFirstWeekdayOnOrAfter returns the first anchorWeekday of the year.
func mysqlFirstWeekdayOnOrAfter(year int, anchorWeekday time.Weekday) time.Time {
	jan1 := time.Date(year, 1, 1, 0, 0, 0, 0, time.UTC)
	return jan1.AddDate(0, 0, (int(anchorWeekday)-int(jan1.Weekday())+7)%7)
}

// mysqlYearWeekFirstAnchor implements YEARWEEK modes {0,2} (Sunday) and
// {5,7} (Monday): week 1 starts at the first anchorWeekday on or after
// Jan 1. Days before week 1 roll back to the previous year's final week;
// there is no forward roll, because week 1 always starts inside its own
// year (consecutive years' first anchors are exact multiples of 7 days
// apart).
func mysqlYearWeekFirstAnchor(t time.Time, anchorWeekday time.Weekday) (year, week int) {
	year = t.Year()
	weekStart := mysqlWeekStart(t, anchorWeekday)
	start1 := mysqlWeekStart(mysqlFirstWeekdayOnOrAfter(year, anchorWeekday), anchorWeekday)
	if weekStart.Before(start1) {
		year--
		start1 = mysqlWeekStart(mysqlFirstWeekdayOnOrAfter(year, anchorWeekday), anchorWeekday)
	}
	week = int(weekStart.Sub(start1).Round(24*time.Hour)/(7*24*time.Hour)) + 1
	return year, week
}

// mysqlYearWeekMajority implements YEARWEEK modes {4,6}: weeks start on
// Sunday and week 1 is the first week with four or more days in the year —
// equivalently the first week whose mid-week day (Wednesday) falls in that
// year. Days of a late-December week whose majority year is the next year
// roll forward; days of an opening week with fewer than four days in the
// new year roll back to the previous year.
func mysqlYearWeekMajority(t time.Time, anchorWeekday time.Weekday) (year, week int) {
	weekStart := mysqlWeekStart(t, anchorWeekday)
	year = weekStart.AddDate(0, 0, 3).Year()
	start1 := mysqlWeekStart(time.Date(year, 1, 1, 0, 0, 0, 0, time.UTC), anchorWeekday)
	if start1.AddDate(0, 0, 3).Year() != year {
		start1 = start1.AddDate(0, 0, 7)
	}
	week = int(weekStart.Sub(start1).Round(24*time.Hour)/(7*24*time.Hour)) + 1
	return year, week
}

// mysqlDateAndMode parses the (date[, mode]) argument shape shared by the
// YEARWEEK and WEEK builtins. A NULL or unparseable date, a NULL mode, a
// non-numeric mode, or a mode outside 0..7 (after MySQL-style rounding)
// reports ok=false, which the callers surface as a NULL result.
func mysqlDateAndMode(args []interface{}) (time.Time, int, bool) {
	if len(args) < 1 || args[0] == nil {
		return time.Time{}, 0, false
	}
	t, ok := parseFlexibleTime(ValueToStringKey(args[0]))
	if !ok {
		return time.Time{}, 0, false
	}
	mode := 0
	if len(args) >= 2 {
		if args[1] == nil {
			return time.Time{}, 0, false
		}
		f, ok := toFloat64(args[1])
		if !ok {
			return time.Time{}, 0, false
		}
		mode = int(math.Round(f))
	}
	if mode < 0 || mode > 7 {
		return time.Time{}, 0, false
	}
	return t, mode, true
}

// mysqlWeek reports MySQL WEEK(date, mode): the week number under the 0..7
// mode table WITHOUT week-year rolling. Modes 0/1/4/5 report week 00 for the
// days before week 1; modes 2/3/6/7 use their week-year variants (the
// range 1-53 rows of the manual's mode table).
func mysqlWeek(t time.Time, mode int) int {
	switch {
	case mode == 1:
		return mysqlWeekMode1(t)
	case mode == 2:
		w, _ := mysqlWeekMode2(t)
		return w
	case mode == 3:
		_, w := t.ISOWeek()
		return w
	case mode == 4:
		return mysqlWeekMajorityNoRoll(t, time.Sunday)
	case mode == 5:
		return mysqlWeekFirstAnchorNoRoll(t, time.Monday)
	case mode == 6:
		_, w := mysqlYearWeekMajority(t, time.Sunday)
		return w
	case mode == 7:
		_, w := mysqlYearWeekFirstAnchor(t, time.Monday)
		return w
	default: // mode 0
		return mysqlWeekMode0(t)
	}
}

// mysqlWeekMajorityNoRoll implements WEEK() mode 4: weeks start on Sunday and
// week 1 is the first week with four or more days in the year. Days of an
// opening sub-4-day week report week 00, and days of the final straddling
// week stay in the current year's numbering (mode 6 is the rolling variant).
func mysqlWeekMajorityNoRoll(t time.Time, anchorWeekday time.Weekday) int {
	weekStart := mysqlWeekStart(t, anchorWeekday)
	start1 := mysqlWeekStart(time.Date(t.Year(), 1, 1, 0, 0, 0, 0, time.UTC), anchorWeekday)
	if start1.AddDate(0, 0, 3).Year() != t.Year() {
		start1 = start1.AddDate(0, 0, 7)
	}
	if weekStart.Before(start1) {
		return 0
	}
	return int(weekStart.Sub(start1).Round(24*time.Hour)/(7*24*time.Hour)) + 1
}

// mysqlWeekFirstAnchorNoRoll implements WEEK() mode 5: weeks start on Monday
// and week 1 begins at the first Monday of the year; earlier days report
// week 00 (mode 7 is the rolling variant).
func mysqlWeekFirstAnchorNoRoll(t time.Time, anchorWeekday time.Weekday) int {
	weekStart := mysqlWeekStart(t, anchorWeekday)
	start1 := mysqlWeekStart(mysqlFirstWeekdayOnOrAfter(t.Year(), anchorWeekday), anchorWeekday)
	if weekStart.Before(start1) {
		return 0
	}
	return int(weekStart.Sub(start1).Round(24*time.Hour)/(7*24*time.Hour)) + 1
}

// base64LineLength is MySQL's TO_BASE64 wrap width: the encoded output
// embeds a newline after every 76 characters.
const base64LineLength = 76

// insertBase64Breaks embeds a newline after every 76 characters of an
// already-encoded base-64 string (MySQL TO_BASE64 semantics); output whose
// length is an exact multiple of 76 gets no trailing newline.
func insertBase64Breaks(encoded string) string {
	if len(encoded) <= base64LineLength {
		return encoded
	}
	var b strings.Builder
	b.Grow(len(encoded) + len(encoded)/base64LineLength)
	for i := 0; i < len(encoded); i += base64LineLength {
		if i > 0 {
			b.WriteByte('\n')
		}
		end := i + base64LineLength
		if end > len(encoded) {
			end = len(encoded)
		}
		b.WriteString(encoded[i:end])
	}
	return b.String()
}

// stripBase64Whitespace removes the whitespace MySQL's FROM_BASE64 ignores:
// the newlines TO_BASE64 embeds plus spaces, tabs, carriage returns, form
// and vertical feeds.
func stripBase64Whitespace(s string) string {
	if !strings.ContainsAny(s, " \t\r\n\f\v") {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case ' ', '\t', '\r', '\n', '\f', '\v':
		default:
			b.WriteByte(s[i])
		}
	}
	return b.String()
}

// mysqlStrToDate parses s with a DATE_FORMAT format, as MySQL's
// STR_TO_DATE: the result is a date, a time or a datetime depending on
// which parts the format has, and NULL when s does not match or names an
// invalid date.
func mysqlStrToDate(s, format string) interface{} {
	// A month or day the format does not give is 0, as MySQL fills it
	// without NO_ZERO_IN_DATE (STR_TO_DATE('2024-05', '%Y-%m') is
	// 2024-05-00).
	year, month, day := 0, 0, 0
	hour, minute, second, micro := 0, 0, 0, 0
	pm, hasPM, hasDate, hasTime := false, false, false, false
	pos := 0
	num := func(maxDigits int) (int, bool) {
		start := pos
		for pos < len(s) && pos-start < maxDigits && s[pos] >= '0' && s[pos] <= '9' {
			pos++
		}
		if pos == start {
			return 0, false
		}
		n, err := strconv.Atoi(s[start:pos])
		return n, err == nil
	}
	name := func(names []string, prefixLen int) (int, bool) {
		for i, full := range names {
			for _, cand := range []string{full, full[:prefixLen]} {
				if len(s)-pos >= len(cand) && strings.EqualFold(s[pos:pos+len(cand)], cand) {
					pos += len(cand)
					return i, true
				}
			}
		}
		return 0, false
	}
	months := []string{"January", "February", "March", "April", "May", "June", "July",
		"August", "September", "October", "November", "December"}
	weekdays := []string{"Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"}
	for i := 0; i < len(format); i++ {
		if format[i] != '%' || i+1 >= len(format) {
			if pos >= len(s) || s[pos] != format[i] {
				// MySQL lets any separator match a separator.
				if pos < len(s) && !isASCIIAlnum(s[pos]) && !isASCIIAlnum(format[i]) {
					pos++
					continue
				}
				return nil
			}
			pos++
			continue
		}
		i++
		var ok bool
		switch format[i] {
		case 'Y':
			year, ok = num(4)
			hasDate = true
		case 'y':
			year, ok = num(2)
			if year < 70 {
				year += 2000
			} else {
				year += 1900
			}
			hasDate = true
		case 'm', 'c':
			month, ok = num(2)
			hasDate = true
		case 'd', 'e':
			day, ok = num(2)
			hasDate = true
		case 'D':
			day, ok = num(2)
			for pos < len(s) && s[pos] >= 'a' && s[pos] <= 'z' {
				pos++
			}
			hasDate = true
		case 'M', 'b':
			var m int
			m, ok = name(months, 3)
			month = m + 1
			hasDate = true
		case 'W', 'a':
			_, ok = name(weekdays, 3)
		case 'j':
			var yd int
			yd, ok = num(3)
			month, day = 1, yd
			hasDate = true
		case 'H', 'k', 'h', 'I', 'l':
			hour, ok = num(2)
			hasTime = true
		case 'i':
			minute, ok = num(2)
			hasTime = true
		case 'S', 's':
			second, ok = num(2)
			hasTime = true
		case 'f':
			start := pos
			micro, ok = num(6)
			for d := pos - start; ok && d < 6; d++ {
				micro *= 10
			}
			hasTime = true
		case 'p':
			switch {
			case len(s)-pos >= 2 && strings.EqualFold(s[pos:pos+2], "PM"):
				pm, hasPM, ok = true, true, true
			case len(s)-pos >= 2 && strings.EqualFold(s[pos:pos+2], "AM"):
				hasPM, ok = true, true
			}
			pos += 2
		case 'r': // hh:mm:ss AM|PM
			hour, ok = num(2)
			for _, dst := range []*int{&minute, &second} {
				if ok && pos < len(s) && s[pos] == ':' {
					pos++
					*dst, ok = num(2)
				}
			}
			for pos < len(s) && s[pos] == ' ' {
				pos++
			}
			switch {
			case !ok:
			case len(s)-pos >= 2 && strings.EqualFold(s[pos:pos+2], "PM"):
				pm, hasPM = true, true
				pos += 2
			case len(s)-pos >= 2 && strings.EqualFold(s[pos:pos+2], "AM"):
				hasPM = true
				pos += 2
			}
			hasTime = true
		case 'T':
			hour, ok = num(2)
			if ok && pos < len(s) && s[pos] == ':' {
				pos++
				minute, ok = num(2)
			}
			if ok && pos < len(s) && s[pos] == ':' {
				pos++
				second, ok = num(2)
			}
			hasTime = true
		case '%':
			ok = pos < len(s) && s[pos] == '%'
			pos++
		default:
			return nil
		}
		if !ok {
			return nil
		}
	}
	if hasPM {
		if hour < 1 || hour > 12 {
			return nil
		}
		hour %= 12
		if pm {
			hour += 12
		}
	}
	if hour > 23 || minute > 59 || second > 59 {
		return nil
	}
	if !hasDate {
		if !hasTime {
			return nil
		}
		return fmt.Sprintf("%02d:%02d:%02d", hour, minute, second)
	}
	if (month == 0 || day == 0) && !strings.Contains(format, "%j") {
		// A zero part: no calendar check beyond the fields' ranges.
		if month > 12 || day > 31 {
			return nil
		}
		out := fmt.Sprintf("%04d-%02d-%02d", year, month, day)
		if !hasTime {
			return out
		}
		out += fmt.Sprintf(" %02d:%02d:%02d", hour, minute, second)
		if micro > 0 {
			out += fmt.Sprintf(".%06d", micro)
		}
		return out
	}
	t := time.Date(year, time.Month(month), day, hour, minute, second, micro*1000, time.UTC)
	// An invalid date (February 30) is NULL; with %j the day counts from
	// January 1 and normalizes on purpose.
	if !strings.Contains(format, "%j") && (t.Year() != year || int(t.Month()) != month || t.Day() != day) {
		return nil
	}
	if !hasTime {
		return t.Format("2006-01-02")
	}
	if micro > 0 {
		return t.Format("2006-01-02 15:04:05.000000")
	}
	return t.Format("2006-01-02 15:04:05")
}

func isASCIIAlnum(c byte) bool {
	return c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z'
}

var mysqlIntervalUnits = map[string]bool{
	"MICROSECOND": true, "SECOND": true, "MINUTE": true, "HOUR": true, "DAY": true,
	"WEEK": true, "MONTH": true, "QUARTER": true, "YEAR": true,
}

// mysqlTimestampDiff returns b - a in unit, truncated toward zero.
func mysqlTimestampDiff(unit string, a, b time.Time) (interface{}, error) {
	// Microseconds from Unix seconds, not b.Sub(a): a time.Duration
	// saturates past 292 years, and MySQL's dates span 10,000.
	micros := (b.Unix()-a.Unix())*1_000_000 + int64(b.Nanosecond()/1000-a.Nanosecond()/1000)
	switch unit {
	case "MICROSECOND":
		return micros, nil
	case "SECOND":
		return micros / 1_000_000, nil
	case "MINUTE":
		return micros / 60_000_000, nil
	case "HOUR":
		return micros / 3_600_000_000, nil
	case "DAY":
		return micros / 86_400_000_000, nil
	case "WEEK":
		return micros / 604_800_000_000, nil
	case "MONTH", "QUARTER", "YEAR":
		months := int64(b.Year()-a.Year())*12 + int64(b.Month()) - int64(a.Month())
		// A month counts once b reaches a's day and time of day in it.
		rest := func(t time.Time) time.Duration {
			h, m, sec := t.Clock()
			return time.Duration(t.Day())*24*time.Hour + time.Duration(h)*time.Hour +
				time.Duration(m)*time.Minute + time.Duration(sec)*time.Second + time.Duration(t.Nanosecond())
		}
		if months > 0 && rest(b) < rest(a) {
			months--
		} else if months < 0 && rest(b) > rest(a) {
			months++
		}
		switch unit {
		case "QUARTER":
			return months / 3, nil
		case "YEAR":
			return months / 12, nil
		}
		return months, nil
	}
	return nil, fmt.Errorf("TIMESTAMPDIFF: unknown unit %s", unit)
}

// exactIntegerDiv is a DIV b computed exactly when an operand is a uint64
// past BIGINT or an exact DECIMAL (18446744073709551615 DIV 2 is
// 9223372036854775807; through float64 it failed as out of range). The
// quotient is truncated toward zero and must fit BIGINT UNSIGNED when
// positive, BIGINT when negative. ok is false for other operands.
func exactIntegerDiv(a, b interface{}) (interface{}, bool, error) {
	exact := func(v interface{}) (*big.Rat, bool) {
		switch x := v.(type) {
		case uint64:
			return integerRat(x)
		case query.Decimal:
			return x.Rat(), x.Rat() != nil
		}
		return nil, false
	}
	ra, aExact := exact(a)
	rb, bExact := exact(b)
	if !aExact && !bExact {
		return nil, false, nil
	}
	if !aExact {
		if ra, aExact = integerRat(a); !aExact {
			return nil, false, nil
		}
	}
	if !bExact {
		if rb, bExact = integerRat(b); !bExact {
			return nil, false, nil
		}
	}
	if rb.Sign() == 0 {
		v, err := divisionByZero()
		return v, true, err
	}
	// Truncated quotient of the two rationals: (an*bd) / (ad*bn).
	num := new(big.Int).Mul(ra.Num(), rb.Denom())
	den := new(big.Int).Mul(ra.Denom(), rb.Num())
	q := new(big.Int).Quo(num, den)
	switch {
	case q.IsInt64():
		return q.Int64(), true, nil
	case q.Sign() > 0 && q.IsUint64():
		return q.Uint64(), true, nil
	}
	return nil, true, fmt.Errorf("BIGINT value is out of range in DIV")
}
