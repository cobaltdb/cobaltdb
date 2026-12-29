package catalog

import (
	"fmt"
	"math"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Non-strict writes. Without STRICT_TRANS_TABLES/STRICT_ALL_TABLES in
// sql_mode (PrestaShop and WordPress clear it, `SET sql_mode = ''`), and
// for INSERT/UPDATE IGNORE, MySQL stores the "best possible value" for a
// value its column cannot hold, with a warning, instead of failing the
// statement:
//   - a NOT NULL column without a default that an INSERT leaves out gets
//     the type's implicit default (0, '', a zero date) instead of 1364;
//   - a non-numeric string bound for a number column is its leading number
//     ('' and 'abc' are 0), a value out of range is clipped to the range,
//     too long a string is cut, an impossible date is the zero date and a
//     value outside an ENUM is '';
//   - NULL written to a NOT NULL column by UPDATE, a multi-row INSERT or
//     INSERT ... SELECT is the implicit default (a single-row INSERT still
//     fails with 1048, as in MySQL).
// The engine binds the mode per statement (BindLenientWrites); unbound
// writes are strict.

type lenientMode struct {
	nullsToDefault bool
	// zeroInDate keeps dates with a zero month or day ('2012-00-00') as
	// written, as MySQL does in a session without strict mode (they are
	// otherwise an error, or the zero date for INSERT IGNORE).
	zeroInDate bool
}

var lenientWrites sync.Map // goroutine id -> lenientMode

// BindLenientWrites makes the calling goroutine's writes non-strict until
// the returned function runs. nullsToDefault also turns NULL written to a
// NOT NULL column into the column's implicit default.
func BindLenientWrites(nullsToDefault bool) func() {
	return BindLenientWritesMode(nullsToDefault, false)
}

// BindLenientWritesMode is BindLenientWrites; zeroInDate also keeps dates
// with a zero month or day as written (a non-strict session's sql_mode).
func BindLenientWritesMode(nullsToDefault, zeroInDate bool) func() {
	gid := goroutineID()
	prev, had := lenientWrites.Load(gid)
	lenientWrites.Store(gid, lenientMode{nullsToDefault: nullsToDefault, zeroInDate: zeroInDate})
	return func() {
		if had {
			lenientWrites.Store(gid, prev)
			return
		}
		lenientWrites.Delete(gid)
	}
}

// strictWrites runs fn with the calling goroutine's writes strict (DDL
// validates DEFAULT values strictly whatever the session's sql_mode).
func strictWrites(fn func()) {
	gid := goroutineID()
	prev, had := lenientWrites.Load(gid)
	lenientWrites.Delete(gid)
	defer func() {
		if had {
			lenientWrites.Store(gid, prev)
		}
	}()
	fn()
}

// lenientWrite reports whether the calling goroutine's writes are
// non-strict, and whether NULLs in NOT NULL columns become defaults.
func lenientWrite() (lenient, nullsToDefault bool) {
	v, ok := lenientWrites.Load(goroutineID())
	if !ok {
		return false, false
	}
	return true, v.(lenientMode).nullsToDefault
}

// nullToImplicitDefault gives row[i] (a NULL in NOT NULL column i) the
// column's implicit default when the statement turns such NULLs into
// defaults, reporting whether it did; otherwise the NULL is an error.
func nullToImplicitDefault(table *TableDef, row []interface{}, i int) bool {
	if _, toDefault := lenientWrite(); !toDefault {
		return false
	}
	row[i] = lenientImplicitDefault(&table.Columns[i])
	noteWarning(fmt.Errorf("Column '%s' cannot be null", table.Columns[i].Name)) //nolint:staticcheck // MySQL's message (1048)
	return true
}

// insertNullToImplicitDefault is nullToImplicitDefault for an INSERT's
// rows: MySQL warns once per column and statement there (its field keeps
// the warning pushed), while UPDATE warns per row.
func insertNullToImplicitDefault(table *TableDef, row []interface{}, i int) bool {
	if _, toDefault := lenientWrite(); !toDefault {
		return false
	}
	row[i] = lenientImplicitDefault(&table.Columns[i])
	noteWarningOnce("1048:"+table.Name+"."+table.Columns[i].Name, fmt.Errorf("Column '%s' cannot be null", table.Columns[i].Name)) //nolint:staticcheck // MySQL's message (1048)
	return true
}

// lenientImplicitDefault is implicitColumnDefault, with an ENUM's first
// member (MySQL's implicit default of a NOT NULL ENUM).
// EnumImplicitDefault is the default MySQL gives a NOT NULL ENUM column
// declared without one: its first member (strict mode too).
func EnumImplicitDefault(col *ColumnDef) (string, bool) {
	if !col.NotNull || col.NoDefault || col.PrimaryKey {
		return "", false
	}
	if values := enumValues(col.SQLType); len(values) > 0 {
		return values[0], true
	}
	return "", false
}

func lenientImplicitDefault(col *ColumnDef) interface{} {
	if values := enumValues(col.SQLType); len(values) > 0 {
		return values[0]
	}
	return implicitColumnDefault(col)
}

// lenientNumber is the number MySQL takes from v for a number column: v
// itself when it is one, else the number a string starts with (0 when it
// starts with none).
func lenientNumber(v interface{}) float64 {
	if f, ok := toFloat64(v); ok {
		return f
	}
	s, _ := toString(v)
	prefix := numericPrefixRe.FindString(strings.TrimLeft(s, " \t\n\r"))
	f, _ := strconv.ParseFloat(prefix, 64)
	return f
}

// clipInt64 rounds f half away from zero into the int64 range.
func clipInt64(f float64) int64 {
	switch {
	case math.IsNaN(f):
		return 0
	case f <= minInt64Float:
		return math.MinInt64
	case f >= maxInt64Bound:
		return math.MaxInt64
	}
	return int64(math.Round(f))
}

// lenientColumnValue is the value a non-strict write stores in col for v,
// which failed the column's type check; ok is false when MySQL fails
// even then (invalid JSON).
func lenientColumnValue(col *ColumnDef, v interface{}) (interface{}, bool) {
	switch col.Type {
	case "INTEGER", "BOOLEAN":
		if col.SQLType != "" && declaredLimitsFor(col.SQLType).isBit && updateSetSequential() && isTextValue(v) {
			// Text too long for a BIT column sets every bit, as MySQL
			// clips it ('abc' into BIT(8) is b'11111111').
			return declaredLimitsFor(col.SQLType).bitAllOnes(), true
		}
		if b, clipped := v.(bitOutOfRange); clipped {
			return b.stored, true // a negative DECIMAL into BIT is 0
		}
		v = clipInt64(lenientNumber(v))
	case "REAL":
		f := lenientNumber(v)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			f = 0
		}
		v = f
	case "JSON":
		return nil, false
	case "TEXT":
		if columnStoresText(col) {
			// A number is its text first, so a short column keeps its
			// first characters (INSERT IGNORE of 123456 into VARCHAR(4)
			// stores '1234'; the number was stored whole).
			v = numberAsColumnText(v)
		}
		if enumValues(col.SQLType) != nil && isNumberValue(v) {
			v = "" // a number that is no position: the error value '', as in MySQL
		}
		if members := setValues(col.SQLType); members != nil && isNumberValue(v) {
			// Bits past the members are dropped.
			n := clipInt64(lenientNumber(v)) & (int64(1)<<uint(len(members)) - 1)
			v, _ = setValueForNumber(members, n)
		} else if text, isText := toString(v); isText && members != nil {
			v, _ = normalizeSetText(members, text) // unknown parts dropped
		}
	}
	if col.SQLType == "" {
		return v, true
	}
	out, err := declaredLimitsFor(col.SQLType).apply(v)
	if err == nil {
		return out, true
	}
	return declaredLimitsFor(col.SQLType).lenient(v), true
}

// lenient is the value nearest to v that the limits accept: the range's
// end, the DECIMAL's largest value, the first maxChars characters, or a
// zero date.
func (l *declaredLimits) lenient(v interface{}) interface{} {
	if n, ok := dateNumberWithFraction(v); ok && l.temporal != temporalNone {
		if out, err := normalizeTemporalValue(n, l.temporal, l.datetimeFSP); err == nil {
			return out // 20000103.5: the date, its fraction dropped
		}
	}
	switch {
	case l.temporal == temporalDate:
		return "0000-00-00"
	case l.temporal != temporalNone:
		return zeroPartsDatetimeText(temporalParts{}, l.datetimeFSP)
	case l.isTime:
		return lenientTimeValue(v, l.timeFSP)
	case l.binaryLen > 0:
		// Truncated to n bytes, as MySQL does outside strict mode.
		x := fmt.Sprint(v)
		if b, ok := v.([]byte); ok {
			x = string(b)
		}
		if len(x) > l.binaryLen {
			x = x[:l.binaryLen]
		}
		padded, _ := l.padBinary(x)
		return padded
	case l.isYear:
		// MySQL 8.4 stores every out-of-range YEAR as 0000 (3000 too;
		// it was clamped to 2155).
		return int64(0)
	case l.isBit:
		// Every bit set: MySQL reads a negative number as its 64-bit
		// two's complement, which does not fit either (-1 into BIT(8) is
		// b'11111111'; it was 0).
		return l.bitAllOnes()
	case l.hasRange:
		n := clipInt64(lenientNumber(v))
		if n < l.minInt {
			n = l.minInt
		} else if n > l.maxInt {
			n = l.maxInt
		}
		return n
	case l.floatFixed || l.floatSingle:
		// The type's largest value of the sign (FLOAT(5,2): 999.99,
		// FLOAT: 3.40282e38), as MySQL stores outside strict mode.
		f := lenientNumber(v)
		limit := math.MaxFloat64
		if l.floatFixed {
			limit = l.floatMaxAbs - math.Pow(10, -float64(l.floatScale))
		}
		if l.floatSingle && limit > math.MaxFloat32 {
			limit = math.MaxFloat32
		}
		if f > limit {
			f = limit
		} else if f < -limit {
			f = -limit
		}
		if out, err := l.applyFloat(f); err == nil {
			return out
		}
		return float64(0)
	case l.isDecimal:
		limit := l.maxAbs - math.Pow(10, -float64(l.scale))
		f := lenientNumber(v)
		if f > limit {
			return l.decimalLimit(false)
		}
		if f < -limit {
			return l.decimalLimit(true)
		}
		r, err := roundDecimal(f, l.scale)
		if err != nil {
			return float64(0)
		}
		return r
	case l.maxChars > 0:
		if s, ok := v.(string); ok && utf8.RuneCountInString(s) > l.maxChars {
			return string([]rune(s)[:l.maxChars])
		}
	case l.maxBytes > 0:
		// Cut to the type's bytes; a text type keeps whole characters.
		if b, ok := v.([]byte); ok && len(b) > l.maxBytes {
			return b[:l.maxBytes]
		}
		if s, ok := v.(string); ok && len(s) > l.maxBytes {
			cut := l.maxBytes
			for !l.bytesBinary && cut > 0 && !utf8.RuneStart(s[cut]) {
				cut--
			}
			return s[:cut]
		}
	}
	return v
}

// lenientImpliedCheck repairs a value that fails only the check its type
// implies (outside an ENUM: ”; below an UNSIGNED column's 0: 0) when
// writes are non-strict, reporting whether it did.
func lenientImpliedCheck(table *TableDef, row []interface{}, col ColumnDef, written bool) bool {
	if lenient, _ := lenientWrite(); !lenient || DeclaredCheck(col) != "" {
		return false
	}
	i := table.GetColumnIndex(col.Name)
	if i < 0 || i >= len(row) {
		return false
	}
	upper := strings.ToUpper(col.SQLType)
	var repaired interface{}
	switch {
	case strings.HasPrefix(upper, "ENUM"):
		repaired = ""
	case strings.Contains(upper, "UNSIGNED"):
		repaired = int64(0)
	default:
		return false
	}
	if !valuesIdentical(row[i], repaired) {
		// MySQL's 1265/1264; a row already holding the error value (an
		// UPDATE of another column) is not reported again.
		noteWarning(columnCheckError(col, false))
	} else if written {
		// A written '' (no member of the ENUM) is 1265 too; a number that
		// is no position was repaired to '' and warned already.
		noteRowWarningOnce(columnCheckError(col, false))
	}
	row[i] = repaired
	return true
}

// columnDefault is the DEFAULT a column definition gets: MySQL ignores a
// literal DEFAULT of a TEXT or BLOB column without strict mode (with a
// warning; strict mode refuses it, 1101), so `longtext NOT NULL DEFAULT
// ”` from a non-strict session (BookStack's migrations) has no default,
// as in MySQL. In MySQL sessions only an empty string is dropped so (of
// JSON and spatial columns too); validateColumnDefault refuses others.
// DEFAULT (expr) is kept. Call it once per column: it records the
// warning.
func columnDefault(col *query.ColumnDef) query.Expression {
	if col.Default == nil || col.DefaultParenthesized {
		return col.Default
	}
	if _, isNull := col.Default.(*query.NullLiteral); isNull {
		return col.Default
	}
	lenient, _ := lenientWrite()
	if !lenient {
		return col.Default
	}
	if !updateSetSequential() {
		if textOrBlobType(col.SQLType) {
			return nil
		}
		return col.Default
	}
	if lit, ok := col.Default.(*query.StringLiteral); ok && lit.Value == "" && !lit.Hex && lobDefaultType(col.SQLType) {
		noteWarning(lobDefaultError(col.Name))
		return nil
	}
	return col.Default
}

// textOrBlobType reports whether a declared type is a TEXT or BLOB type.
func textOrBlobType(sqlType string) bool {
	base := strings.ToUpper(strings.TrimSpace(sqlType))
	if i := strings.IndexAny(base, "( "); i >= 0 {
		base = base[:i]
	}
	switch base {
	case "TEXT", "TINYTEXT", "MEDIUMTEXT", "LONGTEXT", "BLOB", "TINYBLOB", "MEDIUMBLOB", "LONGBLOB":
		return true
	}
	return false
}

// zeroInDateKept reports whether the calling goroutine's writes keep
// dates with a zero month or day.
func zeroInDateKept() bool {
	if m, bound := zeroDateModes.Load(goroutineID()); bound {
		// A session's sql_mode decides: without NO_ZERO_IN_DATE MySQL
		// keeps '2024-00-10' as written, strict or not; with it, strict
		// writes fail and others store the zero date (1264).
		return !m.(zeroDateMode).noZeroInDate
	}
	v, ok := lenientWrites.Load(goroutineID())
	return ok && v.(lenientMode).zeroInDate
}

// datelikeRe matches a date or date-time written in MySQL's delimited
// form, whose impossible values (2024-02-30) a non-strict write reports
// as out of range rather than truncated.
// dateFieldsInRange reports whether a datelikeRe text's month, day, hour,
// minute and second are within 12, 31, 23, 59 and 59.
func dateFieldsInRange(s string) bool {
	fields := strings.FieldsFunc(s, func(r rune) bool {
		return r == '-' || r == '/' || r == '.' || r == ' ' || r == 'T' || r == ':'
	})
	limits := []int{-1, 12, 31, 23, 59, 59}
	for i, f := range fields {
		if i == 0 || i >= len(limits) {
			continue
		}
		n, err := strconv.Atoi(f)
		if err != nil || n > limits[i] {
			return false
		}
	}
	return true
}

var datelikeRe = regexp.MustCompile(`^\d{1,4}[-/.]\d{1,2}[-/.]\d{1,2}([ T]\d{1,2}(:\d{1,2}(:\d{1,2}(\.\d*)?)?)?)?$`)

// lenientConversionWarning is the warning MySQL gives for a string a
// non-strict write converted (err is the strict mode error): a number
// followed by other text in an integer column ('12abc') and any text a
// FLOAT/DOUBLE column could not read are 1265 "Data truncated" (they were
// 1366 "Incorrect ... value"), and an impossible date (2024-02-30) is
// 1264 "Out of range value" while text that is no date is 1265 (both were
// 1292). Other conversions keep the strict error's wording.
// timeShapeRe is a TIME value written in one of MySQL's full forms.
var timeShapeRe = regexp.MustCompile(`^-?(\d+ )?\d+(:\d+(:\d+(\.\d*)?)?)?$`)

func lenientConversionWarning(col *ColumnDef, original interface{}, err error) error {
	truncated := fmt.Errorf("Data truncated for column '%s'", col.Name)      //nolint:staticcheck // MySQL's message
	outOfRange := fmt.Errorf("Out of range value for column '%s'", col.Name) //nolint:staticcheck // MySQL's message
	if col.SQLType != "" && declaredLimitsFor(col.SQLType).isBit {
		return outOfRange // too many bits for BIT(n), as MySQL words it (1264)
	}
	if err.Error() == truncated.Error() {
		return truncated // '' into an ENUM, worded already
	}
	if col.SQLType != "" && declaredLimitsFor(col.SQLType).isTime {
		switch original.(type) {
		case int64, float64, uint64, query.Decimal:
			// A number TIME cannot take, past its range (clipped to
			// 838:59:59) or with invalid parts (7999 is 00:00:00), is
			// 1264 in MySQL's non-strict writes.
			return outOfRange
		}
	}
	if _, ok := dateNumberWithFraction(original); ok && col.SQLType != "" && declaredLimitsFor(col.SQLType).temporal != temporalNone {
		return truncated // 20000103.5 stores the date
	}
	if col.SQLType != "" && declaredLimitsFor(col.SQLType).temporal != temporalNone {
		// A zero date NO_ZERO_DATE refuses is out of range (1264), as is a
		// date with a zero month or day NO_ZERO_IN_DATE refuses, except
		// written as a number (20240005: 1265).
		text := temporalInputText(original)
		if isNumberValue(original) && (len(text) == 8 || len(text) == 14) && strings.Trim(text, "0123456789") == "" {
			text = text[:4] + "-" + text[4:6] + "-" + text[6:8] // YYYYMMDD[hhmmss]: its date
		}
		if p, ok := parseMySQLTemporal(text); ok {
			switch {
			case p.zero():
				return outOfRange
			case p.zeroInDate():
				if isNumberValue(original) {
					return truncated
				}
				return outOfRange
			}
		}
		if isNumberValue(original) {
			return truncated // 20240230, 1: a number naming no date is 1265
		}
	}
	if s, isText := original.(string); isText {
		trimmed := strings.TrimSpace(s)
		limits := declaredLimitsFor(col.SQLType)
		switch {
		case col.SQLType != "" && limits.isTime:
			// A time written in full but out of range ('-900:00:00',
			// '25:61:00') is 1264; anything else ('xx', '12abc') 1265.
			if timeShapeRe.MatchString(trimmed) {
				return outOfRange
			}
			return truncated
		case col.SQLType != "" && limits.temporal != temporalNone:
			if datelikeRe.MatchString(trimmed) && dateFieldsInRange(trimmed) {
				// A date whose fields are in range but which does not
				// exist ('2024-02-30') is out of range; a field past its
				// range ('2024-13-01', hour 25) is truncated, as in MySQL.
				return fmt.Errorf("Out of range value for column '%s'", col.Name) //nolint:staticcheck // MySQL's message
			}
			return truncated
		case col.Type == "INTEGER" || col.Type == "BOOLEAN":
			if prefix := numericPrefixRe.FindString(trimmed); prefix != "" && prefix != trimmed {
				// A leading number past the type's range is out of range
				// first, as in MySQL: '2024-02-29' into TINYINT is 1264.
				if f, perr := strconv.ParseFloat(prefix, 64); perr == nil {
					if limits.hasRange && (math.Round(f) < float64(limits.minInt) || math.Round(f) > float64(limits.maxInt)) {
						return outOfRange
					}
					if r := math.Round(f); limits.isYear && !(r >= 0 && r <= 99) && !(r >= 1901 && r <= 2155) {
						return outOfRange // '838:59:59' into YEAR: 838 is no year (1264)
					}
					if math.Round(f) < 0 && strings.Contains(strings.ToUpper(col.SQLType), "UNSIGNED") {
						return outOfRange
					}
				}
				return truncated
			}
		case col.Type == "REAL" && !limits.isDecimal:
			if _, perr := query.ParseDouble(trimmed); perr != nil {
				return truncated
			}
		}
	}
	return fmt.Errorf("column '%s': %w", col.Name, err)
}

// lenientDecimalText records MySQL's conditions for a non-strict write of
// a number followed by other text into a DECIMAL column ('2.25abc', which
// was warning 1366): note 1265 for the cut text, then warning 1264 when
// the number is past the type's range, or note 1265 when stored lost
// digits of it. It reports false (nothing recorded) for other values.
func lenientDecimalText(col *ColumnDef, original, stored interface{}) bool {
	s, isText := toString(original)
	if !isText || col.SQLType == "" {
		return false
	}
	limits := declaredLimitsFor(col.SQLType)
	if !limits.isDecimal {
		return false
	}
	trimmed := strings.TrimSpace(s)
	prefix := numericPrefixRe.FindString(trimmed)
	if prefix == "" || prefix == trimmed {
		return false
	}
	noteNote(fmt.Errorf("Data truncated for column '%s'", col.Name)) //nolint:staticcheck // MySQL's note (1265)
	if r, ok := exactRat(prefix); ok {
		limit := new(big.Rat).SetInt(new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(limits.intDigits)), nil))
		if new(big.Rat).Abs(query.RoundRat(r, limits.scale)).Cmp(limit) >= 0 {
			noteWarning(fmt.Errorf("Out of range value for column '%s'", col.Name)) //nolint:staticcheck // MySQL's message (1264)
			return true
		}
	}
	if decimalRounded(prefix, stored) {
		noteNote(fmt.Errorf("Data truncated for column '%s'", col.Name)) //nolint:staticcheck // MySQL's note (1265)
	}
	return true
}

// decimalLimit is the DECIMAL(p,s) type's largest value (its negative when
// negative), which a non-strict write of an out-of-range value stores: a
// Decimal past 15 digits (999999999.999999999 for DECIMAL(18,9) was the
// float 1e9, itself out of range).
func (l *declaredLimits) decimalLimit(negative bool) interface{} {
	text := strings.Repeat("9", l.intDigits)
	if text == "" {
		text = "0"
	}
	if l.scale > 0 {
		text += "." + strings.Repeat("9", l.scale)
	}
	if negative {
		text = "-" + text
	}
	if n, ok := query.SignificantDigits(text); ok && n > 15 {
		return query.Decimal(text)
	}
	f, _ := strconv.ParseFloat(text, 64)
	return f
}

// ColumnWriteValue is the value a write of v to col stores in this
// statement: its type conversion, or the nearest value when lenient writes
// are bound; ok is false when the write fails.
func ColumnWriteValue(col *ColumnDef, v interface{}) (interface{}, bool) {
	out, err := ColumnStoredValue(col, v)
	if err == nil {
		return out, true
	}
	if lenient, _ := lenientWrite(); lenient {
		return lenientColumnValue(col, v)
	}
	return nil, false
}

// StrictWriteRefuses reports whether writing v to col fails its type
// check in this statement (not when lenient writes are bound): MySQL
// reports such an error before a view's CHECK OPTION.
func StrictWriteRefuses(col *ColumnDef, v interface{}) bool {
	if lenient, _ := lenientWrite(); lenient || v == nil {
		return false
	}
	_, err := ColumnStoredValue(col, v)
	return err != nil
}
