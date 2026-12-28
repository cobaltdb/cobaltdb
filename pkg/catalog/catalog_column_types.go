package catalog

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Declared-type enforcement for numeric columns.
//
// Values used to be stored exactly as produced: an INTEGER column accepted
// 'notanumber', kept 3.9 as 3.9, and stored the float 9.223372036854776e18
// after an UPDATE overflowed BIGINT. Writes now coerce INTEGER and REAL
// columns the way MySQL's strict mode does: numeric values (and numeric
// strings) are converted, a fractional value bound for an INTEGER column is
// rounded half away from zero, and anything non-numeric, NaN/Inf or outside
// the int64 range is an error. Other column types are stored unchanged.

// ColumnStoredValue returns v as a write to col stores it (INTEGER
// rounding, declared sizes, ...), or the error such a write fails with.
func ColumnStoredValue(col *ColumnDef, v interface{}) (interface{}, error) {
	one := []interface{}{v}
	if err := enforceColumnTypes(&TableDef{Columns: []ColumnDef{*col}}, one); err != nil {
		return nil, err
	}
	return one[0], nil
}

// enforceColumnTypes coerces row values in place to their columns' declared
// numeric types, returning an error for values that cannot be represented.
func enforceColumnTypes(table *TableDef, row []interface{}) error {
	for i, col := range table.Columns {
		if i >= len(row) || row[i] == nil {
			continue
		}
		var (
			v   interface{}
			err error
		)
		if kind, spatial := spatialColumnKind(col.SQLType); spatial {
			if v, err = checkGeometryColumnValue(&table.Columns[i], kind, row[i]); err != nil {
				return err
			}
			row[i] = v
			continue
		}
		switch col.Type {
		case "INTEGER":
			if col.SQLType != "" && declaredLimitsFor(col.SQLType).isBit && updateSetSequential() && isTextValue(row[i]) {
				// A MySQL session: text written to a BIT column is its
				// bytes, also when it reads as a number ('7' stores
				// b'00110111', as MySQL's Field_bit::store of a string);
				// past 8 bytes it is too long.
				if n, ok := bitBytesValue(row[i]); ok {
					v = n
				} else {
					err = fmt.Errorf("data too long for %s", col.SQLType)
				}
				break
			}
			if b, clipped := row[i].(bitOutOfRange); clipped {
				err = fmt.Errorf("value %s is out of range for %s", b.text, col.SQLType)
				break
			}
			if negativeFraction(row[i]) && col.SQLType != "" && declaredLimitsFor(col.SQLType).isYear {
				// A negative number is out of range for YEAR before it is
				// rounded (-0.3 is 1264 in MySQL, not the year 0000).
				err = fmt.Errorf("value %v is out of range for YEAR", row[i])
				break
			}
			v, err = coerceIntegerColumnValue(row[i])
			if err != nil && col.SQLType != "" && declaredLimitsFor(col.SQLType).isBit {
				// A binary string written to a BIT column is its bytes,
				// big-endian, as in MySQL: Connector/J and prepared
				// statements send BIT values as bytes (0xff was refused
				// as an incorrect integer).
				if n, ok := bitBytesValue(row[i]); ok {
					v, err = n, nil
				}
			}
			if u, isU := row[i].(uint64); isU && err != nil && col.SQLType != "" && declaredLimitsFor(col.SQLType).bitWidth == 64 {
				v, err = u, nil // BIT(64) holds 2^63 .. 2^64-1 too
			}
			if _, isU := row[i].(uint64); isU && err != nil && col.SQLType != "" && declaredLimitsFor(col.SQLType).isBit {
				err = fmt.Errorf("data too long for %s", col.SQLType) // too many bits: 1406, as MySQL says
			}
			if err != nil && unsignedBigintType(col.SQLType) {
				// BIGINT UNSIGNED holds 2^63 .. 2^64-1 too
				// (catalog_decimal_exact.go).
				if u, ok := unsignedBigintValue(row[i]); ok {
					v, err = u, nil
				}
			}
		case "BOOLEAN":
			// MySQL's BOOLEAN is TINYINT(1): TRUE is stored as 1, so that
			// TRUE and 1 are one value to GROUP BY, DISTINCT and indexes.
			v, err = coerceIntegerColumnValue(row[i])
		case "REAL":
			if l := declaredLimitsFor(col.SQLType); col.SQLType != "" && l.isDecimal {
				// DECIMAL is exact (catalog_decimal_exact.go).
				v, err = exactDecimalColumnValue(row[i], l)
			} else {
				v, err = coerceRealColumnValue(row[i])
			}
		case "JSON":
			v, err = checkJSONColumnValue(row[i])
		case "TEXT":
			v = row[i]
			if b, ok := v.(bool); ok { // MySQL's TRUE is 1, stored like an inserted 1
				v = boolInt(b)
			}
			switch v.(type) {
			case []interface{}, map[string]interface{}:
				// A JSON array or object (INSERT ... SELECT of j->'$.a'):
				// its JSON text, never the Go form [1 map[x:2]].
				if text, ok := query.MySQLJSONText(v); ok {
					v = text
				}
			}
			if columnStoresText(&table.Columns[i]) {
				v = numberAsColumnText(v)
				// Text columns hold UTF-8: other bytes are MySQL's 1366
				// (a binary parameter of 0xFF was stored as given); a
				// non-strict write keeps the text before them.
				if s, ok := toString(v); ok {
					if at, shown, bad := invalidUTF8(s); bad {
						if lenient, _ := lenientWrite(); lenient {
							v = s[:at]
							noteWarning(fmt.Errorf("Incorrect string value: '%s' for column '%s'", shown, col.Name)) //nolint:staticcheck // MySQL's message (1366)
						} else {
							err = fmt.Errorf("Incorrect string value: '%s' for column '%s'", shown, col.Name) //nolint:staticcheck // MySQL's message (1366)
						}
					} else if collationCharset(col.Collation) == "utf8mb3" {
						// utf8mb3 holds characters of up to three bytes: an
						// emoji is 1366, or '?' in a non-strict write.
						if replaced, shown, bad := beyondUTF8MB3(s); bad {
							if lenient, _ := lenientWrite(); lenient {
								v = replaced
								noteWarning(fmt.Errorf("Incorrect string value: '%s' for column '%s'", shown, col.Name)) //nolint:staticcheck // MySQL's message (1366)
							} else {
								err = fmt.Errorf("Incorrect string value: '%s' for column '%s'", shown, col.Name) //nolint:staticcheck // MySQL's message (1366)
							}
						}
					}
				}
			}
			if values := enumValues(col.SQLType); values != nil {
				// A number written to an ENUM column is a position; one
				// that is no position (0 included) is MySQL's 1265 (the
				// implied check let it through: 0 = 'a' is true).
				var named bool
				if v, named = enumValueForNumber(values, v); !named && isNumberValue(v) {
					err = fmt.Errorf("Data truncated for column '%s'", col.Name) //nolint:staticcheck // MySQL's message
				} else if s, ok := toString(v); ok && !enumMember(values, strings.TrimRight(s, " ")) {
					// A string that names no member but is a whole number
					// is a position, as in MySQL: '2' stores the second
					// value (PDO and other drivers send numbers as text).
					if n, aerr := strconv.Atoi(strings.TrimSpace(s)); aerr == nil && n >= 1 && n <= len(values) {
						v = values[n-1]
					} else if enumZeroText(s) {
						// '0' is the index of the error value '', which
						// MySQL stores without a warning
						// (catalog_enum_zero.go).
						v = ""
						noteEnumZero(&row[i])
					}
				} else if s, ok := toString(v); ok {
					// The member is stored as declared, as in MySQL: 'A'
					// into ENUM('a','b') is 'a' (it kept 'A'); trailing
					// spaces do not count, as the members have none.
					if m, isMember := enumDeclaredMember(values, strings.TrimRight(s, " ")); isMember {
						v = m
					}
				}
			} else if members := setValues(col.SQLType); members != nil {
				// A number written to a SET column names members by bits;
				// one with bits past the members is MySQL's 1265.
				var named bool
				if v, named = setValueForNumber(members, v); !named && isNumberValue(v) {
					err = fmt.Errorf("Data truncated for column '%s'", col.Name) //nolint:staticcheck // MySQL's message
				} else if text, isText := toString(v); isText && !named {
					// A text names members: stored in declaration order,
					// once each; an unknown or empty part is 1265.
					var valid bool
					if v, valid = normalizeSetText(members, text); !valid {
						err = fmt.Errorf("Data truncated for column '%s'", col.Name) //nolint:staticcheck // MySQL's message
					}
				}
			}
		default:
			v = row[i]
			if binaryStringColumn(&table.Columns[i]) {
				// A number written to a BINARY/VARBINARY/BLOB column is
				// stored as its text, as in MySQL (VARBINARY(4) of 12 is
				// '12'; it kept the int64), so the size checks and BINARY
				// padding see it.
				if b, ok := v.(bool); ok {
					v = boolInt(b)
				}
				v = numberAsColumnText(v)
			}
		}
		if err == nil && col.SQLType != "" {
			if yearStringZero(col.SQLType, row[i]) {
				v = int64(2000)
			}
			limits := declaredLimitsFor(col.SQLType)
			v, err = limits.apply(v)
			v = bitColumnValue(limits, v)
			if err == nil && limits.isDecimal && decimalRounded(row[i], v) {
				// 123.456 stored as 123.46: MySQL notes the lost digits,
				// strict or not.
				noteNote(fmt.Errorf("Data truncated for column '%s'", col.Name)) //nolint:staticcheck // MySQL's note (1265)
			}
			if err == nil && limits.temporal == temporalDate {
				if text, dropped := dateTimeDropped(row[i]); dropped {
					// A DATE keeps the date of a date-time: MySQL notes it.
					noteNote(temporalWriteNote("date", text, col.Name))
				}
			}
			if err == nil && limits.isTime {
				if text, dropped := timeDateDropped(row[i]); dropped {
					// A TIME keeps the time of a date-time: MySQL notes it.
					noteNote(temporalWriteNote("time", text, col.Name))
				}
			}
		}
		if err != nil {
			err = decimalValueError(&col, err)
			// A non-strict write stores the nearest value instead
			// (catalog_sql_mode.go).
			if lenient, _ := lenientWrite(); lenient {
				if fixed, ok := lenientColumnValue(&table.Columns[i], row[i]); ok {
					original := row[i]
					row[i] = fixed
					if strings.Contains(err.Error(), "too long") && !declaredLimitsFor(col.SQLType).isBit {
						// Cut in a non-strict write: MySQL's 1265.
						noteWarning(fmt.Errorf("Data truncated for column '%s'", col.Name)) //nolint:staticcheck // MySQL's message
					} else if enumValues(col.SQLType) != nil && fixed == "" {
						// A number that is no position: the error value '',
						// which the implied check sees again (once per row).
						noteRowWarningOnce(lenientConversionWarning(&col, original, err))
					} else if !lenientDecimalText(&col, original, fixed) { // '2.25abc' into a DECIMAL: notes
						noteWarning(lenientConversionWarning(&col, original, err))
					}
					continue
				}
			}
			var jsonErr *jsonColumnTextError
			if errors.As(err, &jsonErr) && table.Name != "" {
				if msg := jsonErr.mysqlMessage(table.Name, col.Name); msg != nil {
					return msg
				}
			}
			if strings.Contains(err.Error(), "too long") && table.Name != "" && isFieldCopy(table.Name, col.Name) {
				// A column copied field to field: MySQL's 1265
				// (catalog_field_copy.go).
				return fmt.Errorf("Data truncated for column '%s'%s", col.Name, rowSuffix()) //nolint:staticcheck // MySQL's message
			}
			if truncated := strictConversionError(&col, row[i], err); truncated != nil {
				// MySQL's 1265 for a number followed by other text in an
				// integer column and any text a DOUBLE column cannot read
				// (they were 1366 "Incorrect ... value").
				return fmt.Errorf("%w%s", truncated, rowSuffix())
			}
			if strings.Contains(err.Error(), "is out of range for INT") {
				return fmt.Errorf("Out of range value for column '%s'%s", col.Name, rowSuffix()) //nolint:staticcheck // MySQL's message (1264)
			}
			if suffix := rowSuffix(); suffix != "" && !strings.Contains(err.Error(), " at row ") {
				return fmt.Errorf("column '%s': %w%s", col.Name, err, suffix)
			}
			return fmt.Errorf("column '%s': %w", col.Name, err)
		}
		row[i] = v
	}
	return nil
}

// strictConversionError is MySQL's strict error for a string an INTEGER,
// BOOLEAN or DOUBLE column could not read, when that is 1265 "Data
// truncated" rather than 1366 (lenientConversionWarning's classes); nil
// otherwise.
func strictConversionError(col *ColumnDef, original interface{}, err error) error {
	if !strings.Contains(err.Error(), "invalid integer value") && !strings.Contains(err.Error(), "invalid real value") {
		return nil
	}
	if col.SQLType != "" && declaredLimitsFor(col.SQLType).temporal != temporalNone {
		return nil
	}
	if s, ok := toString(original); ok {
		original = s
	}
	w := lenientConversionWarning(col, original, err)
	if strings.HasPrefix(w.Error(), "Data truncated for column") {
		return w
	}
	if (col.Type == "INTEGER" || col.Type == "BOOLEAN") && !declaredLimitsFor(col.SQLType).isBit && strings.HasPrefix(w.Error(), "Out of range value for column") {
		return w // a leading number past the range: 1264
	}
	return nil
}

// A number written to a CHAR, VARCHAR or TEXT column is stored as its
// text, as MySQL converts it: the column held the number itself, so
// `s = '01'` matched a stored 1 (numbers and numeric strings compare as
// numbers) and ORDER BY s sorted such rows numerically. Rows written
// before this keep their stored numbers.

// columnStoresText reports whether col holds character strings (CHAR,
// VARCHAR, TEXT; not ENUM/SET, where a number is a position, nor
// temporal or JSON types).
func columnStoresText(col *ColumnDef) bool {
	// Every write asks it for every column: the answer depends on the
	// declared type only, so it is cached by type text (parsing the type
	// was a few percent of an INSERT).
	key := col.Type + "\x00" + col.SQLType
	if v, ok := columnStoresTextCache.Load(key); ok {
		return v.(bool)
	}
	stores := false
	if columnTakesCollation(col) {
		t := strings.ToUpper(strings.TrimSpace(col.SQLType))
		stores = !strings.HasPrefix(t, "ENUM") && !strings.HasPrefix(t, "SET")
	}
	columnStoresTextCache.Store(key, stores)
	return stores
}

var columnStoresTextCache sync.Map // Type + "\x00" + SQLType -> bool

// numberAsColumnText is v as text when it is a number, else v.
func numberAsColumnText(v interface{}) interface{} {
	switch x := v.(type) {
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64:
		return ValueToStringKey(v)
	case query.Decimal:
		// Past BIGINT (-9223372036854775809): its digits, so VARCHAR(4)
		// refuses it as MySQL does (it was stored whole).
		return string(x)
	}
	return v
}

// invalidUTF8 reports text that is not UTF-8: the offset of its first bad
// byte and the part from there as MySQL's 1366 shows it (up to six
// characters, bad bytes as \xHH, then "...").
func invalidUTF8(s string) (int, string, bool) {
	if utf8.ValidString(s) {
		return 0, "", false
	}
	at := 0
	for at < len(s) {
		r, size := utf8.DecodeRuneInString(s[at:])
		if r == utf8.RuneError && size <= 1 {
			break
		}
		at += size
	}
	var b strings.Builder
	shown, i := 0, at
	for i < len(s) && shown < 6 {
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size <= 1 {
			fmt.Fprintf(&b, "\\x%02X", s[i])
			size = 1
		} else {
			b.WriteString(s[i : i+size])
		}
		i += size
		shown++
	}
	if i < len(s) {
		b.WriteString("...")
	}
	return at, b.String(), true
}

// beyondUTF8MB3 finds characters a utf8mb3 column cannot hold (four-byte
// UTF-8, U+10000 and up) in valid UTF-8 s: s with each replaced by '?',
// and MySQL's text for 1366 (from the first one, its bytes as \xNN, six
// bytes or characters, "..." when more follow).
func beyondUTF8MB3(s string) (string, string, bool) {
	at := -1
	for i, r := range s {
		if r > 0xFFFF {
			at = i
			break
		}
	}
	if at < 0 {
		return s, "", false
	}
	var shown strings.Builder
	n, i := 0, at
	for i < len(s) && n < 6 {
		r, size := utf8.DecodeRuneInString(s[i:])
		if r > 0xFFFF {
			for k := 0; k < size && n < 6; k++ {
				fmt.Fprintf(&shown, "\\x%02X", s[i+k])
				n++
			}
		} else {
			shown.WriteString(s[i : i+size])
			n++
		}
		i += size
	}
	if i < len(s) {
		shown.WriteString("...")
	}
	var b strings.Builder
	for _, r := range s {
		if r > 0xFFFF {
			b.WriteByte('?')
		} else {
			b.WriteRune(r)
		}
	}
	return b.String(), shown.String(), true
}

// binaryStringColumn reports a BINARY, VARBINARY or BLOB column.
func binaryStringColumn(col *ColumnDef) bool {
	if col.SQLType == "" {
		return false
	}
	key := "bin\x00" + col.SQLType
	if v, ok := columnStoresTextCache.Load(key); ok {
		return v.(bool)
	}
	d, ok := mysqlDeclaredColumnType(col.SQLType)
	binary := ok && binaryDataType(d.dataType)
	columnStoresTextCache.Store(key, binary)
	return binary
}

// checkJSONColumnValue refuses text that is not a JSON document, as MySQL
// does (error 3140): JSON columns stored any string, so a typo ('{bad')
// was kept and JSON functions failed on every later read. Numbers and
// booleans are JSON scalars already.
func checkJSONColumnValue(v interface{}) (interface{}, error) {
	var text string
	switch x := v.(type) {
	case refusedJSONNumber:
		if x.kind == refusedBinary {
			return nil, &jsonColumnTextError{preview: x.text, binary: true}
		}
		return nil, &jsonColumnTextError{preview: x.text, reason: "not a JSON text, may need CAST"}
	case string:
		text = x
	case []byte:
		text = string(x)
	default:
		return v, nil
	}
	if jsonTextTooDeep(text) {
		return nil, errJSONTooDeep
	}
	if !json.Valid([]byte(text)) {
		preview := text
		if len(preview) > 40 {
			preview = preview[:40] + "..."
		}
		reason, pos, _ := jsonSyntaxError(text)
		return nil, &jsonColumnTextError{preview: preview, reason: reason, pos: pos}
	}
	return canonicalJSONText(text), nil
}

// jsonColumnTextError is text a JSON column refused; enforceColumnTypes
// words it as MySQL's 3140 with RapidJSON's reason and position.
type jsonColumnTextError struct {
	preview, reason string
	pos             int
	binary          bool // a binary string: MySQL's 3144
}

func (e *jsonColumnTextError) Error() string {
	if e.binary {
		return errJSONFromBinary.Error()
	}
	return fmt.Sprintf("invalid JSON text: %q", e.preview)
}

// errJSONFromBinary is MySQL's 3144 for a binary string written to a JSON
// column.
// errJSONNullMemberName is MySQL's 3158 (JSON_OBJECTAGG of a NULL key).
var errJSONNullMemberName = errors.New("JSON documents may not contain NULL member names.") //nolint:staticcheck // MySQL's message (3158)

var errJSONFromBinary = errors.New("Cannot create a JSON value from a string with CHARACTER SET 'binary'.") //nolint:staticcheck // MySQL's message (3144)

// mysqlMessage is MySQL's 3140 text for column col of table.
func (e *jsonColumnTextError) mysqlMessage(table, col string) error {
	if e.binary {
		return errJSONFromBinary
	}
	if e.reason == "" {
		return nil
	}
	return fmt.Errorf("Invalid JSON text: \"%s\" at position %d in value for column '%s.%s'.", e.reason, e.pos, table, col) //nolint:staticcheck // MySQL's message (3140)
}

// canonicalJSONText is a JSON document as MySQL stores and prints it:
// ", " and ": " separators, object keys ordered by length then bytes, the
// last of duplicate keys kept, escapes decoded. MySQL normalizes JSON on
// write, so equal documents written differently ({"b":1,"a":2} and
// {"a": 2, "b": 1}) read, group and compare alike; CobaltDB kept the text
// as written.
func canonicalJSONText(text string) string {
	dec := json.NewDecoder(strings.NewReader(text))
	dec.UseNumber()
	var doc interface{}
	if err := dec.Decode(&doc); err != nil {
		return text
	}
	if out, ok := query.MySQLJSONText(normalizeJSONNumbers(doc)); ok {
		return out
	}
	return text
}

// normalizeJSONNumbers rewrites the numbers of a decoded document as
// MySQL stores them: integers as integers (-0 is 0), others as doubles
// printed shortest with a ".0" when integral (1e2 is 100.0, 1.50 is 1.5).
func normalizeJSONNumbers(v interface{}) interface{} {
	switch x := v.(type) {
	case json.Number:
		s := string(x)
		if !strings.ContainsAny(s, ".eE") {
			if n, err := strconv.ParseInt(s, 10, 64); err == nil {
				return json.Number(strconv.FormatInt(n, 10))
			}
			// MySQL keeps integers up to 2^64-1 (UNSIGNED INTEGER); they
			// were stored as doubles (1.2345678901234567e19).
			if u, err := strconv.ParseUint(s, 10, 64); err == nil {
				return json.Number(strconv.FormatUint(u, 10))
			}
		}
		f, err := strconv.ParseFloat(s, 64)
		if err != nil || math.IsInf(f, 0) {
			return x
		}
		return json.Number(query.MySQLJSONDoubleText(f))
	case []interface{}:
		for i := range x {
			x[i] = normalizeJSONNumbers(x[i])
		}
	case map[string]interface{}:
		for k, e := range x {
			x[k] = normalizeJSONNumbers(e)
		}
	}
	return v
}

// Declared sizes. A column created with its declared type recorded
// (ColumnDef.SQLType) also gets the limits MySQL's strict mode applies to
// it: CHAR(n)/VARCHAR(n) take at most n characters, TINYINT, SMALLINT and
// MEDIUMINT (signed or UNSIGNED) their ranges, and DECIMAL(p,s)
// values are rounded to s decimals (half away from zero, on the value's
// shortest decimal form, so 1.005 becomes 1.01) and may have at most p-s
// integer digits. Values that do not fit are errors ("Data too long",
// "out of range"); they used to be stored as given.

type declaredLimits struct {
	maxChars       int   // CHAR/VARCHAR length; 0 = none
	isChar         bool  // CHAR: trailing spaces are not kept (MySQL strips them on retrieval)
	minInt, maxInt int64 // integer range when hasRange
	hasRange       bool
	scale          int     // DECIMAL scale when isDecimal
	intDigits      int     // DECIMAL integer digits (precision - scale)
	maxAbs         float64 // DECIMAL: |value| < maxAbs
	isDecimal      bool
	typeName       string
	datetimeFSP    int // DATETIME/TIMESTAMP fractional digits when isDatetime
	isDatetime     bool
	temporal       temporalKind // DATE/DATETIME/TIMESTAMP: values checked and normalized (catalog_temporal_write.go)
	isYear         bool
	binaryLen      int // BINARY(n): values are padded with 0x00 to n bytes
	maxBytes       int // TINY/MEDIUM TEXT and BLOB, TEXT, VARBINARY(n): byte length; 0 = none
	bytesBinary    bool
	isTime         bool // TIME(fsp): values checked and stored as [-]HH:MM:SS[.frac]
	timeFSP        int
	isBit          bool // BIT(n): 0 .. 2^n-1 (hasRange below 64 bits), "Data too long" past it
	bitWidth       int  // BIT(n)'s n
	// FLOAT (single precision: FLOAT, FLOAT(p<=24), FLOAT(M,D)) values are
	// rounded to a float32 and must fit one; FLOAT(M,D)/DOUBLE(M,D) values
	// are rounded to D decimals and must be below floatMaxAbs.
	floatSingle bool
	floatFixed  bool
	floatScale  int
	floatMaxAbs float64
}

// textTypeBytes is the byte capacity of MySQL's TEXT and BLOB types; a
// TEXT(n)/BLOB(n) takes the smallest type holding n bytes. LONGTEXT and
// LONGBLOB (4 GiB) are bounded by the row size limit instead.
func textTypeBytes(base string, n int, sized bool) int {
	switch base {
	case "TINYTEXT", "TINYBLOB":
		return 1<<8 - 1
	case "MEDIUMTEXT", "MEDIUMBLOB":
		return 1<<24 - 1
	case "TEXT", "BLOB":
		switch {
		case !sized:
			return 1<<16 - 1
		case n < 1<<8:
			return 1<<8 - 1
		case n < 1<<16:
			return 1<<16 - 1
		case n < 1<<24:
			return 1<<24 - 1
		}
	}
	return 0
}

var declaredLimitsCache sync.Map // SQLType -> *declaredLimits

func declaredLimitsFor(sqlType string) *declaredLimits {
	if l, ok := declaredLimitsCache.Load(sqlType); ok {
		return l.(*declaredLimits)
	}
	l := parseDeclaredLimits(sqlType)
	declaredLimitsCache.Store(sqlType, l)
	return l
}

func parseDeclaredLimits(sqlType string) *declaredLimits {
	upper := strings.ToUpper(strings.TrimSpace(sqlType))
	unsigned := strings.Contains(upper, "UNSIGNED")
	base, args := upper, ""
	if i := strings.IndexByte(upper, '('); i >= 0 {
		base = strings.TrimSpace(upper[:i])
		if j := strings.IndexByte(upper[i:], ')'); j > 0 {
			args = upper[i+1 : i+j]
		}
	} else if i := strings.IndexByte(upper, ' '); i >= 0 {
		base = upper[:i]
	}
	l := &declaredLimits{typeName: base}
	argInt := func(k int) (int, bool) {
		parts := strings.Split(args, ",")
		if k >= len(parts) {
			return 0, false
		}
		n, err := strconv.Atoi(strings.TrimSpace(parts[k]))
		return n, err == nil
	}
	intRange := func(bits uint) {
		l.hasRange = true
		if unsigned {
			l.minInt, l.maxInt = 0, int64(1)<<bits-1
		} else {
			l.minInt, l.maxInt = -(int64(1) << (bits - 1)), int64(1)<<(bits-1)-1
		}
	}
	switch base {
	case "CHAR", "VARCHAR", "NCHAR", "NVARCHAR", "CHARACTER", "VARCHAR2":
		if n, ok := argInt(0); ok && n > 0 {
			l.maxChars = n
		} else if base == "CHAR" || base == "NCHAR" || base == "CHARACTER" {
			l.maxChars = 1
		}
		l.isChar = base == "CHAR" || base == "NCHAR" || base == "CHARACTER"
	case "TINYTEXT", "TEXT", "MEDIUMTEXT":
		n, sized := argInt(0)
		l.maxBytes = textTypeBytes(base, n, sized)
	case "TINYBLOB", "BLOB", "MEDIUMBLOB":
		n, sized := argInt(0)
		l.maxBytes = textTypeBytes(base, n, sized)
		l.bytesBinary = true
	case "VARBINARY":
		if n, ok := argInt(0); ok && n > 0 {
			l.maxBytes = n
			l.bytesBinary = true
		}
	case "BINARY":
		// MySQL pads BINARY(n) values with 0x00 bytes to n (OpenEMR finds
		// rows without a uuid by `uuid = '<16 NULs>'`).
		l.binaryLen = 1
		if n, ok := argInt(0); ok && n > 0 {
			l.binaryLen = n
		}
	case "TINYINT", "BOOL", "BOOLEAN":
		intRange(8)
	case "SMALLINT":
		intRange(16)
	case "MEDIUMINT":
		intRange(24)
	case "INT", "INTEGER":
		// MySQL 8.4 32-bit signed (-2147483648..2147483647) / unsigned
		// (0..4294967295) range (#12). Use BIGINT for 64-bit integers.
		intRange(32)
	case "BIT":
		// BIT(n) holds n bits: MySQL refuses 16 for a BIT(4) (1406).
		n, ok := argInt(0)
		if !ok {
			n = 1
		}
		if n >= 1 && n < 64 {
			l.isBit, l.hasRange, l.bitWidth = true, true, n
			l.minInt, l.maxInt = 0, int64(1)<<uint(n)-1
		} else if n == 64 {
			// Every 64-bit value fits; the column is BIT all the same
			// (text is its bytes, DOUBLEs are truncated).
			l.isBit, l.bitWidth = true, 64
		}
	case "DATETIME", "TIMESTAMP":
		l.isDatetime = true
		if n, ok := argInt(0); ok && n >= 0 && n <= 6 {
			l.datetimeFSP = n
		}
		l.temporal = temporalDatetime
		if base == "TIMESTAMP" {
			l.temporal = temporalTimestamp
		}
	case "DATE":
		l.temporal = temporalDate
	case "TIME":
		l.isTime = true
		if n, ok := argInt(0); ok && n >= 0 && n <= 6 {
			l.timeFSP = n
		}
	case "YEAR":
		l.isYear = true
	case "FLOAT", "DOUBLE", "REAL":
		// MySQL's FLOAT is single precision (FLOAT(p) up to 24 bits of
		// precision, FLOAT(M,D)), so FLOAT columns hold float32 values:
		// 0.1 reads back as 0.10000000149011612 in arithmetic and does not
		// equal 0.1, and 3.5e38 is out of range (1264). They held the
		// double as written.
		m, hasM := argInt(0)
		d, hasD := argInt(1)
		l.floatSingle = base == "FLOAT" && (!hasM || hasD || m <= 24)
		if hasM && hasD && d >= 0 && d <= 30 && m >= d && m <= 255 {
			l.floatFixed, l.floatScale = true, d
			l.floatMaxAbs = math.Pow(10, float64(m-d))
		}
	case "DECIMAL", "NUMERIC", "DEC", "FIXED":
		precision, scale := 10, 0
		if p, ok := argInt(0); ok {
			precision = p
			if sc, ok := argInt(1); ok {
				scale = sc
			}
		}
		if precision > 0 && precision <= 65 && scale >= 0 && scale <= 30 && scale <= precision {
			l.isDecimal, l.scale = true, scale
			l.maxAbs = math.Pow(10, float64(precision-scale))
			l.intDigits = precision - scale
		}
	}
	return l
}

// applyFloat rounds a FLOAT/DOUBLE column value as MySQL stores it: to
// the type's decimals (M,D), then to single precision for FLOAT.
func (l *declaredLimits) applyFloat(x float64) (interface{}, error) {
	if l.floatFixed {
		p := math.Pow(10, float64(l.floatScale))
		r := math.Round(x*p) / p
		if math.IsInf(r, 0) || math.IsNaN(r) {
			r = x
		}
		if math.Abs(r) >= l.floatMaxAbs {
			return nil, fmt.Errorf("value %v is out of range for %s", x, l.typeName)
		}
		x = r
	}
	if l.floatSingle {
		if math.Abs(x) > math.MaxFloat32 {
			return nil, fmt.Errorf("value %v is out of range for %s", x, l.typeName)
		}
		x = float64(float32(x))
	}
	return x, nil
}

// apply checks v against the limits and returns the value to store.
func (l *declaredLimits) apply(v interface{}) (interface{}, error) {
	if l.temporal != temporalNone {
		if z, refused := v.(refusedZeroDate); refused {
			return nil, incorrectTemporal(l.temporal, z.text)
		}
		return normalizeTemporalValue(v, l.temporal, l.datetimeFSP)
	}
	if l.isTime {
		return normalizeTimeColumnValue(v, l.timeFSP)
	}
	switch x := v.(type) {
	case int64:
		if l.isYear {
			return yearColumnValue(x)
		}
		if l.hasRange && (x < l.minInt || x > l.maxInt) {
			if l.isBit {
				return nil, fmt.Errorf("data too long: value %d for %s", x, l.typeName)
			}
			return nil, fmt.Errorf("value %d is out of range for %s", x, l.typeName)
		}
	case float64:
		if l.floatFixed || l.floatSingle {
			return l.applyFloat(x)
		}
		if l.isDecimal {
			r, err := roundDecimal(x, l.scale)
			if err != nil {
				return nil, err
			}
			if math.Abs(r) >= l.maxAbs {
				return nil, fmt.Errorf("value %v is out of range for DECIMAL", x)
			}
			return r, nil
		}
	case []byte:
		if l.maxBytes > 0 && len(x) > l.maxBytes {
			return nil, fmt.Errorf("data too long: %d bytes for %s", len(x), l.typeName)
		}
		if l.binaryLen > 0 {
			padded, err := l.padBinary(string(x))
			if err != nil {
				return nil, err
			}
			return []byte(padded), nil
		}
	case string:
		if l.binaryLen > 0 {
			return l.padBinary(x)
		}
		if l.isDatetime {
			return normalizeDatetimeText(x, l.datetimeFSP), nil
		}
		if l.isChar {
			// MySQL pads CHAR values to their length and strips trailing
			// spaces when reading them, so 'ab  ' reads as 'ab' (length 2,
			// equal to 'ab'), and spaces past the length are no error.
			x = strings.TrimRight(x, " ")
			v = x
		}
		if l.maxBytes > 0 && len(x) > l.maxBytes {
			return nil, fmt.Errorf("data too long: %d bytes for %s", len(x), l.typeName)
		}
		if l.maxChars > 0 && len(x) > l.maxChars && utf8.RuneCountInString(x) > l.maxChars {
			// Trailing spaces past the length are cut, as MySQL does
			// (a note, not an error).
			if trimmed := strings.TrimRight(x, " "); utf8.RuneCountInString(trimmed) <= l.maxChars {
				return string([]rune(x)[:l.maxChars]), nil
			}
			return nil, fmt.Errorf("data too long: %d characters for %s(%d)", utf8.RuneCountInString(x), l.typeName, l.maxChars)
		}
	}
	return v, nil
}

// padBinary pads a BINARY(n) value with 0x00 bytes to n bytes.
func (l *declaredLimits) padBinary(x string) (string, error) {
	if len(x) > l.binaryLen {
		return "", fmt.Errorf("data too long: %d bytes for BINARY(%d)", len(x), l.binaryLen)
	}
	if len(x) < l.binaryLen {
		x += strings.Repeat("\x00", l.binaryLen-len(x))
	}
	return x, nil
}

// roundDecimal rounds f to scale decimals, half away from zero, using the
// shortest decimal form of f (1.005 is "1.005", not 1.00499999...).
func roundDecimal(f float64, scale int) (float64, error) {
	r, ok := new(big.Rat).SetString(strconv.FormatFloat(f, 'f', -1, 64))
	if !ok {
		return 0, fmt.Errorf("invalid DECIMAL value %v", f)
	}
	pow := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(scale)), nil)
	r.Mul(r, new(big.Rat).SetInt(pow))
	num, den := r.Num(), r.Denom()
	q, m := new(big.Int).QuoRem(num, den, new(big.Int))
	// Round half away from zero: compare 2*|remainder| with the divisor.
	if m.Sign() != 0 && new(big.Int).Mul(new(big.Int).Abs(m), big.NewInt(2)).Cmp(den) >= 0 {
		if num.Sign() < 0 {
			q.Sub(q, big.NewInt(1))
		} else {
			q.Add(q, big.NewInt(1))
		}
	}
	out, _ := new(big.Rat).SetFrac(q, pow).Float64()
	return out, nil
}

// int64 bounds as float64: 2^63 is exactly representable, so a float f is in
// range iff -2^63 <= f < 2^63.
const (
	minInt64Float = -9223372036854775808.0
	maxInt64Bound = 9223372036854775808.0
)

func coerceIntegerColumnValue(v interface{}) (interface{}, error) {
	switch x := v.(type) {
	case int64:
		return x, nil
	case int:
		return int64(x), nil
	case int32:
		return int64(x), nil
	case int16:
		return int64(x), nil
	case int8:
		return int64(x), nil
	case uint8:
		return int64(x), nil
	case uint16:
		return int64(x), nil
	case uint32:
		return int64(x), nil
	case uint64:
		if x > math.MaxInt64 {
			return nil, fmt.Errorf("value %d is out of range for INTEGER", x)
		}
		return int64(x), nil
	case uint:
		if uint64(x) > math.MaxInt64 {
			return nil, fmt.Errorf("value %d is out of range for INTEGER", x)
		}
		return int64(x), nil
	case bool:
		if x {
			return int64(1), nil
		}
		return int64(0), nil
	case float64:
		return roundToInt64(x)
	case float32:
		return roundToInt64(float64(x))
	case json.Number:
		return coerceIntegerColumnValue(string(x))
	case query.Decimal:
		// Rounded half away from zero, like a float.
		r := query.RoundRat(x.Rat(), 0)
		if r.Num().IsInt64() {
			return r.Num().Int64(), nil
		}
		return nil, fmt.Errorf("value %s is out of range for INTEGER", x)
	case []byte:
		return coerceIntegerColumnValue(string(x))
	case string:
		s := strings.TrimSpace(x)
		if i, err := strconv.ParseInt(s, 10, 64); err == nil {
			return i, nil
		}
		if f, err := query.ParseDouble(s); err == nil {
			return roundToInt64(f) // '1e400' is out of range, not invalid
		}
		return nil, fmt.Errorf("invalid integer value %q", x)
	}
	return nil, fmt.Errorf("invalid integer value of type %T", v)
}

func roundToInt64(f float64) (interface{}, error) {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return nil, fmt.Errorf("non-finite value %v cannot be stored", f)
	}
	r := math.Round(f)
	if r < minInt64Float || r >= maxInt64Bound {
		return nil, fmt.Errorf("value %v is out of range for INTEGER", f)
	}
	return int64(r), nil
}

func coerceRealColumnValue(v interface{}) (interface{}, error) {
	switch x := v.(type) {
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return nil, fmt.Errorf("non-finite value %v cannot be stored", x)
		}
		return x, nil
	case float32:
		return coerceRealColumnValue(float64(x))
	case bool:
		if x {
			return 1.0, nil
		}
		return 0.0, nil
	case json.Number:
		return coerceRealColumnValue(string(x))
	case query.Decimal:
		return x.Float64(), nil // a DOUBLE column: the nearest float
	case uint64:
		return float64(x), nil
	case []byte:
		return coerceRealColumnValue(string(x))
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(x), 64)
		if err != nil {
			if errors.Is(err, strconv.ErrRange) && math.IsInf(f, 0) {
				// '1e400' is MySQL's 1264; non-strict writes keep the
				// largest double (lenientColumnValue).
				return nil, fmt.Errorf("value %s is out of range for REAL", strings.TrimSpace(x))
			}
			if errors.Is(err, strconv.ErrRange) {
				return f, nil // '1e-400' is 0
			}
			return nil, fmt.Errorf("invalid real value %q", x)
		}
		return coerceRealColumnValue(f)
	}
	if i, ok := wholeInt64(v); ok {
		return float64(i), nil
	}
	return nil, fmt.Errorf("invalid real value of type %T", v)
}

// jsonBitColumnValue is a JSON value written to a BIT column: its JSON
// text, whose bytes MySQL stores (j->'$[1]' of 2 is b'00110010', of 2.5
// too long, 1406); the number was stored. ok is false for other values.
func jsonBitColumnValue(expr query.Expression, col *ColumnDef, val interface{}) (interface{}, bool) {
	if val == nil || col == nil || col.SQLType == "" || !declaredLimitsFor(col.SQLType).isBit || query.JSONOperandKind(expr) == 0 {
		return nil, false
	}
	switch n := query.JSONExtractionText(expr, val).(type) {
	case int64:
		return strconv.FormatInt(n, 10), true
	case int:
		return strconv.Itoa(n), true
	case uint64:
		return strconv.FormatUint(n, 10), true
	case query.Decimal:
		return string(n), true
	default:
		return n, true
	}
}

// jsonYearColumnValue is a JSON value written to a YEAR column: a number
// rounded half away from zero, as MySQL's JSON val_int reads it
// (JSON_EXTRACT('[2.5]', '$[0]') is 2003; the DOUBLE was truncated to
// 2002), anything else its JSON text, which the YEAR refuses (1366 for
// '"5"' and 'true'). ok is false for other values.
func jsonYearColumnValue(expr query.Expression, col *ColumnDef, val interface{}) (interface{}, bool) {
	if val == nil || col == nil || col.SQLType == "" || !declaredLimitsFor(col.SQLType).isYear {
		return nil, false
	}
	kind := query.JSONOperandKind(expr)
	if kind == 0 {
		return nil, false
	}
	v, ok := decodedJSONValue(kind, val)
	if !ok {
		return nil, false
	}
	switch x := v.(type) {
	case float64:
		return int64(math.Round(x)), true
	case int64, int, uint64, query.Decimal:
		return x, true
	}
	text := query.JSONExtractionText(expr, val)
	if _, isText := text.(string); !isText {
		if t, ok := query.MySQLJSONText(v); ok {
			text = t
		}
	}
	return text, true
}

// hexForColumn gives a numeric column the number of a hex literal (0x10,
// x'10'), which MySQL stores as 16 there; other columns keep its bytes.
func hexForColumn(expr query.Expression, col *ColumnDef, val interface{}) interface{} {
	if h, ok := query.IsHexLiteral(expr); ok && (col.Type == "INTEGER" || col.Type == "REAL" || col.Type == "BOOLEAN") {
		return h.HexNumber()
	}
	if v, ok := jsonTemporalColumnValue(expr, col, val, 0); ok {
		return v
	}
	if v, ok := jsonNumericColumnValue(expr, col, val, 0); ok {
		return v
	}
	if v, ok := jsonBitColumnValue(expr, col, val); ok {
		return v
	}
	if v, ok := jsonYearColumnValue(expr, col, val); ok {
		return v
	}
	if col.Type == "JSON" {
		return jsonExtractionForJSONColumn(expr, val)
	}
	if col.Type == "TEXT" {
		// A JSON value written to a text column is its JSON text, as in
		// MySQL: j->'$.k' of "v" stores '"v"', an array '[1, 2]' (the Go
		// form [1 2] was stored).
		return query.JSONExtractionText(expr, val)
	}
	return val
}

// jsonExtractionForJSONColumn is val, the value of expr, as a JSON
// column stores it: an extracted JSON string (j->'$.k', JSON_EXTRACT,
// also as a scalar subquery's item) is that string, so its JSON text
// ("v") is what the column parses; the bare text v was refused (3140).
func jsonExtractionForJSONColumn(expr query.Expression, val interface{}) interface{} {
	if query.JSONOperandKind(scalarSubqueryItem(expr)) != 2 {
		return val
	}
	return jsonStringForJSONColumn(val)
}

// scalarSubqueryItem is the item of a one-column subquery (nested ones
// too), else expr.
func scalarSubqueryItem(expr query.Expression) query.Expression {
	for {
		sub, ok := expr.(*query.SubqueryExpr)
		if !ok || sub.Query == nil || len(sub.Query.Columns) != 1 {
			return expr
		}
		expr = unaliased(sub.Query.Columns[0])
	}
}

// jsonStringForJSONColumn is an extracted JSON string's JSON text ("v")
// and a JSON double's ("2.0", which stays a DOUBLE); other values are
// returned unchanged.
func jsonStringForJSONColumn(val interface{}) interface{} {
	var str string
	switch x := val.(type) {
	case string:
		str = x
	case StringBox:
		str = x.String()
	case float64:
		if math.IsInf(x, 0) || math.IsNaN(x) {
			return val
		}
		return query.MySQLJSONDoubleText(x)
	default:
		return val
	}
	if text, ok := query.MySQLJSONText(str); ok {
		return text
	}
	return val
}

// jsonTemporalColumnValue is an extracted JSON value (j->'$.k',
// JSON_EXTRACT) written to a DATE, DATETIME, TIMESTAMP or TIME column (row:
// the INSERT ... SELECT row, 0 for the statement's current one), as
// MySQL converts it: a JSON string is its text ("2024-01-02 10:00:00"
// stores 2024-01-02 10:00:00; its quoted JSON text was refused with 1292),
// and a number, boolean, null, array or object is 3156
// "Invalid JSON value for CAST to DATE/TIME/DATETIME/TIMESTAMP" (the
// error of a strict data change, else a warning and NULL).
func jsonTemporalColumnValue(expr query.Expression, col *ColumnDef, val interface{}, row int) (interface{}, bool) {
	kind := query.JSONOperandKind(expr)
	if val == nil || kind == 0 || !temporalColumn(col) {
		return nil, false
	}
	v, ok := decodedJSONValue(kind, val)
	if !ok {
		return nil, false
	}
	switch v.(type) {
	case string, StringBox:
		return v, true
	}
	if row == 0 {
		row = warningRowNumber()
	}
	noteConversion(fmt.Errorf("Invalid JSON value for CAST to DATE/TIME/DATETIME/TIMESTAMP from column %s at row %d", jsonSourceName(expr), row)) //nolint:staticcheck // MySQL's message (3156)
	return nil, true
}

// jsonNumericColumnValue is a JSON value (an extraction, CAST AS JSON, a
// JSON function) written to an integer, DOUBLE or DECIMAL column, as
// MySQL converts it: numbers as they are, true/false 1/0, a string by its
// number when it is one, and anything else (a string with other text,
// null, an array or object) 3156 "Invalid JSON value for CAST to INTEGER"
// (DOUBLE, DECIMAL; the error of a strict data change, else a warning and
// NULL). CAST('false' AS JSON) into an INT failed with 1366, and arrays
// with an error naming Go types.
func jsonNumericColumnValue(expr query.Expression, col *ColumnDef, val interface{}, row int) (interface{}, bool) {
	kind := query.JSONOperandKind(expr)
	if val == nil || kind == 0 || !numericTargetColumn(col) {
		return nil, false
	}
	v, ok := decodedJSONValue(kind, val)
	if !ok {
		return nil, false
	}
	switch x := v.(type) {
	case bool:
		return boolInt(x), true
	case int64, int, uint64, query.Decimal:
		return x, true
	case float64:
		if kind == 1 && col.Type == "INTEGER" && x == math.Trunc(x) && math.Abs(x) < 9e15 {
			return int64(x), true
		}
		return x, true
	case string:
		if x != "" && numericPrefixRe.FindString(x) == x {
			return x, true // " 7 " is no number here
		}
	case StringBox:
		if t := x.String(); t != "" && numericPrefixRe.FindString(t) == t {
			return x, true
		}
	}
	target := "DOUBLE"
	switch {
	case declaredLimitsFor(col.SQLType).isDecimal:
		target = "DECIMAL"
	case col.Type == "INTEGER" || col.Type == "BOOLEAN":
		target = "INTEGER"
	}
	if row == 0 {
		row = warningRowNumber()
	}
	noteConversion(fmt.Errorf("Invalid JSON value for CAST to %s from column %s at row %d", target, jsonSourceName(expr), row)) //nolint:staticcheck // MySQL's message (3156)
	return nil, true
}

// jsonSourceName is the name MySQL's 3156 gives a JSON expression: the
// function's (json_extract for ->), cast_as_json for CAST AS JSON.
func jsonSourceName(e query.Expression) string {
	if a, ok := e.(*query.AliasExpr); ok {
		e = a.Expr
	}
	switch x := e.(type) {
	case *query.FunctionCall:
		return strings.ToLower(x.Name)
	case *query.CastExpr:
		return "cast_as_json"
	}
	return "json_extract"
}

// decodedJSONValue is the JSON value v of a JSON expression of the given
// kind (query.JSONOperandKind): an extraction's value as given, JSON text
// (kind 1, or an extracted array, object or null) decoded, JSON null as
// the JSONText "null".
func decodedJSONValue(kind int, v interface{}) (interface{}, bool) {
	b, isText := v.(query.JSONText)
	if kind != 1 && !isText {
		return v, true
	}
	text := ValueToStringKey(v)
	if isText {
		text = string(b)
	}
	var decoded interface{}
	if err := json.Unmarshal([]byte(text), &decoded); err != nil {
		return nil, false
	}
	if decoded == nil {
		return query.JSONText("null"), true
	}
	return decoded, true
}

// temporalColumn reports a declared DATE, DATETIME, TIMESTAMP or TIME
// column.
func temporalColumn(col *ColumnDef) bool {
	if col == nil || col.SQLType == "" {
		return false
	}
	l := declaredLimitsFor(col.SQLType)
	return l.temporal != temporalNone || l.isTime
}

// doubleToIntegerColumn rounds a DOUBLE value written to an integer
// column half to even (a BIT column truncates it), as MySQL converts a
// double (rint): 2.5e0 stores 2
// and 3.5e0 4, while the DECIMAL 2.5 stores 3 (the integer coercion
// rounds half away from zero, right for DECIMALs). A value is a DOUBLE
// when its expression is (query.ApproximateExpr: exponent literals,
// FLOAT/DOUBLE columns, DOUBLE functions) or it is a placeholder bound to
// a float64 (a DOUBLE parameter of the binary protocol).
func (c *Catalog) doubleToIntegerColumn(expr query.Expression, col *ColumnDef, val interface{}, columns []ColumnDef, row []interface{}, args []interface{}) interface{} {
	f, ok := val.(float64)
	if ok && (f >= 9223372036854775807 || f < -9223372036854775808) && col.SQLType != "" && declaredLimitsFor(col.SQLType).isBit {
		// Past BIGINT a DOUBLE written to a BIT column saturates (1e20
		// into BIT(64) is 0x7FFFFFFFFFFFFFFF, -1e19 0x8000000000000000; a
		// narrower BIT is then too long, 1406), as MySQL converts it.
		if f > 0 {
			return int64(math.MaxInt64)
		}
		return int64(math.MinInt64)
	}
	if !ok || (col.Type != "INTEGER" && col.Type != "BOOLEAN") || f == math.Trunc(f) {
		return val
	}
	// A BIT column truncates a double (Field_bit::store(double) casts it:
	// 1.5e0 stores 1), and an integer column rounds it half to even.
	// A YEAR column truncates one too (Field_year::store(double): 99.9e0
	// is 1999; rounding it to 100 was out of range).
	if col.SQLType != "" && declaredLimitsFor(col.SQLType).isYear && query.JSONOperandKind(expr) != 0 {
		return val // a JSON number rounds (jsonYearColumnValue)
	}
	if f < 0 && col.SQLType != "" && declaredLimitsFor(col.SQLType).isYear {
		return val // out of range (-0.3e0 is 1264, not the year 0000)
	}
	bit := col.SQLType != "" && (declaredLimitsFor(col.SQLType).isBit || declaredLimitsFor(col.SQLType).isYear)
	if !bit && math.Abs(f-math.Trunc(f)) != 0.5 {
		return val
	}
	double := false
	if p, isParam := expr.(*query.PlaceholderExpr); isParam {
		if p.Index >= 0 && p.Index < len(args) {
			_, double = args[p.Index].(float64)
		}
	} else {
		double = query.ApproximateExpr(expr, NewEvalContext(c, row, columns, args))
	}
	if double && bit {
		return math.Trunc(f)
	}
	if double {
		return math.RoundToEven(f)
	}
	return val
}

// temporalToNumberColumn is a DATE, DATETIME or TIME value written to a
// numeric column as its number, as MySQL converts it (CURDATE() into an
// INT is 20261126, a DATETIME column 20240229123045, a TIME 103000); the
// text was refused with 1265. A DATE column copied into an integer column
// is its YYYYMMDD000000 date-time number, MySQL's field conversion.
func (c *Catalog) temporalToNumberColumn(expr query.Expression, col *ColumnDef, val interface{}, ctx *EvalContext) interface{} {
	if refused, ok := refuseJSONNumber(expr, col, val, ctx); ok {
		return refused
	}
	if f, isFloat := val.(float64); isFloat && col != nil && declaredLimitsFor(col.SQLType).temporal != temporalNone {
		// A DECIMAL written to a date column is read, and named in its
		// 1292, at its scale: '3.0', '0.00', as MySQL words them; a
		// quotient at its internal nine-digit words ('0.333333333').
		text, ok := query.StoredDecimalText(expr, f, ctx)
		if !ok {
			text, ok = query.DecimalText(expr, f, ctx).(string)
		}
		if ok && strings.Contains(text, ".") {
			val = query.Decimal(text)
		}
	}
	return markRefusedZeroDate(col, c.statementValueForColumn(expr, col, val, ctx))
}

func (c *Catalog) statementValueForColumn(expr query.Expression, col *ColumnDef, val interface{}, ctx *EvalContext) interface{} {
	if val != nil && col != nil && col.SQLType != "" && declaredLimitsFor(col.SQLType).isBit {
		if v, ok := decimalBitValue(expr, val, ctx); ok {
			return v
		}
	}
	if v, ok := negativeDecimalUnsigned(expr, col, val, ctx); ok {
		return v
	}
	if val != nil && ctx != nil && (numericTargetColumn(col) || (col != nil && col.SQLType != "" && (declaredLimitsFor(col.SQLType).isYear || declaredLimitsFor(col.SQLType).isBit))) {
		// An ENUM column copied into a numeric or BIT column is its
		// position, a SET column its bit mask, as MySQL converts them
		// (INSERT ... SELECT e into an INT failed with 1366 on the
		// member's text, and a BIT column took its bytes); a YEAR column
		// takes that number as a year (1 is 2001).
		if _, isText := val.(string); isText || isStringBox(val) {
			if n, ok := ctx.EnumOrdinal(expr, val); ok {
				return n
			}
		}
	}
	if v, ok := temporalToYearColumn(expr, col, val, ctx); ok {
		return v
	}
	if v, ok := temporalToTemporalColumn(expr, col, val, ctx); ok {
		return v
	}
	if !numericTargetColumn(col) || !isTemporalText(val) {
		return val
	}
	if col.Type == "INTEGER" {
		val = roundTemporalToSecond(val, ctx.TemporalType(expr, val))
	}
	n, ok := ctx.TemporalNumber(expr, val)
	if !ok {
		return val
	}
	if i, isInt := n.(int64); isInt && col.Type == "INTEGER" && plainColumnRef(expr) && ctx.TemporalType(expr, val) == "DATE" {
		return i * 1000000
	}
	return n
}

// roundTemporalToSecond rounds a DATETIME/TIMESTAMP/TIME text with a
// fraction to the second, carrying into the larger parts, as MySQL does
// before writing a temporal value to an integer column: DATETIME(3)
// '1999-12-31 23:59:59.999' is 20000101000000 and TIME(3) '23:59:59.999'
// 240000 (the number's fraction rounded alone gave 19991231235960).
func roundTemporalToSecond(val interface{}, typ string) interface{} {
	var text string
	switch x := val.(type) {
	case string:
		text = x
	case StringBox:
		text = x.String()
	default:
		return val
	}
	if !strings.Contains(text, ".") {
		return val
	}
	switch typ {
	case "DATETIME", "TIMESTAMP":
		if r := normalizeDatetimeText(text, 0); r != text {
			return r
		}
	case "TIME":
		if r, err := normalizeTimeColumnValue(text, 0); err == nil {
			return r
		}
	}
	return val
}

// decimalTextColumn is a DECIMAL-typed number written to a text column as
// MySQL writes it, with its scale: a DECIMAL(8,3) 1.5 stores '1.500' and
// the literal 1.50 '1.50' (they stored '1.5'); an AVG keeps its internal
// nine-digit fraction ('-0.375000000'), as in MySQL.
func (c *Catalog) decimalTextColumn(expr query.Expression, col *ColumnDef, val interface{}, ctx *EvalContext) interface{} {
	if expr != nil && query.JSONOperandKind(expr) == 2 {
		// An extracted JSON value is written as its JSON text
		// (hexForColumn): made text here first, an extracted 1 was
		// stored as '"1"'.
		return val
	}
	if text, ok := doubleCharColumnText(expr, col, val, ctx); ok {
		return text
	}
	switch val.(type) {
	case float64, int64, query.Decimal:
	default:
		return val
	}
	if col == nil || col.Type != "TEXT" || !columnStoresText(col) || expr == nil {
		return val
	}
	if text, ok := query.StoredDecimalText(expr, val, ctx); ok {
		return text
	}
	return val
}

// isTemporalText reports a text value (a temporal value is a string).
func isTemporalText(v interface{}) bool {
	switch v.(type) {
	case string, StringBox:
		return true
	}
	return false
}

// numericTargetColumn reports an integer, floating or DECIMAL column (not
// YEAR, BIT, ENUM or SET, which read text their own way).
func numericTargetColumn(col *ColumnDef) bool {
	if col == nil || col.SQLType == "" {
		return false
	}
	switch col.Type {
	case "INTEGER", "REAL":
	default:
		if !declaredLimitsFor(col.SQLType).isDecimal {
			return false
		}
	}
	l := declaredLimitsFor(col.SQLType)
	return !l.isYear && !l.isBit && enumValues(col.SQLType) == nil && setValues(col.SQLType) == nil
}

var datetimeTextPattern = regexp.MustCompile(`^(\d{4}-\d{2}-\d{2})[ T](\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?$`)

// normalizeDatetimeText stores a DATETIME(fsp)/TIMESTAMP(fsp) value as
// MySQL does: 'YYYY-MM-DD hh:mm:ss' with exactly fsp fractional digits,
// rounded ('...00.5' in a DATETIME(3) is '...00.500', in a DATETIME
// '...01'). Text in another form is kept as given.
func normalizeDatetimeText(text string, fsp int) string {
	// A date alone, or loose parts ('2024-1-2 5:6:7'), is a DATETIME too:
	// MySQL stores '2024-01-31' as '2024-01-31 00:00:00'.
	trimmed := padLooseDatetime(strings.TrimSpace(text))
	if len(trimmed) == 10 && isDateText(trimmed) {
		trimmed += " 00:00:00"
	}
	m := datetimeTextPattern.FindStringSubmatch(trimmed)
	if m == nil {
		return text
	}
	t, err := time.Parse("2006-01-02 15:04:05", m[1]+" "+m[2])
	if err != nil {
		return text
	}
	if m[3] != "" {
		frac := (m[3] + "000000000")[:9]
		ns, _ := strconv.Atoi(frac)
		t = t.Add(time.Duration(ns))
	}
	if boundSQLModeFlags().TimeTruncateFractional {
		t = t.Truncate(time.Duration(math.Pow10(9 - fsp))) // TIME_TRUNCATE_FRACTIONAL
	} else {
		t = t.Round(time.Duration(math.Pow10(9 - fsp)))
	}
	if fsp == 0 {
		return t.Format("2006-01-02 15:04:05")
	}
	return t.Format("2006-01-02 15:04:05." + strings.Repeat("0", fsp))
}

// decimalValueError words a number a DECIMAL column refuses as MySQL
// does ("Incorrect decimal value"); the REAL coercion says "real".
func decimalValueError(col *ColumnDef, err error) error {
	msg := err.Error()
	if !strings.HasPrefix(msg, "invalid real value \"") {
		return err
	}
	if d := declaredLimitsFor(col.SQLType); d == nil || !d.isDecimal {
		return err
	}
	return fmt.Errorf("invalid decimal value %s", strings.TrimPrefix(msg, "invalid real value "))
}

// bitBytesValue reads a binary string as the big-endian number its bytes
// spell (at most 8 bytes), as MySQL stores a string in a BIT column.
func bitBytesValue(v interface{}) (int64, bool) {
	var b []byte
	switch x := v.(type) {
	case []byte:
		b = x
	case string:
		b = []byte(x)
	case StringBox:
		b = []byte(x.String())
	default:
		return 0, false
	}
	if len(b) > 8 {
		return 0, false
	}
	var n uint64 // '' has no bits set: 0, as MySQL stores it
	for _, c := range b {
		n = n<<8 | uint64(c)
	}
	if n > math.MaxInt64 {
		return 0, false
	}
	return int64(n), true // #nosec G115 -- checked above
}

// isTextValue reports a text or binary string value.
func isTextValue(v interface{}) bool {
	switch v.(type) {
	case string, []byte, StringBox:
		return true
	}
	return false
}

// isStringBox reports a scanned text value (StringBox).
func isStringBox(v interface{}) bool {
	_, ok := v.(StringBox)
	return ok
}

// temporalToYearColumn is a DATE/DATETIME/TIMESTAMP/TIME value written to
// a YEAR column as MySQL stores it: a temporal expression (CURDATE(),
// DATE(t), CAST(... AS DATE), TIME()) gives its year, a TIME the current
// year; a plain temporal column copied there is its number
// (20240229, out of YEAR's range: 1264). Both failed with 1265.
func temporalToYearColumn(expr query.Expression, col *ColumnDef, val interface{}, ctx *EvalContext) (interface{}, bool) {
	if val == nil || ctx == nil || col == nil || col.SQLType == "" || !declaredLimitsFor(col.SQLType).isYear {
		return nil, false
	}
	typ := ctx.TemporalType(expr, val)
	if typ == "" {
		return nil, false
	}
	if plainColumnRef(expr) {
		if n, ok := ctx.TemporalNumber(expr, roundTemporalToSecond(val, typ)); ok {
			return n, true
		}
		return nil, false
	}
	var s string
	switch x := val.(type) {
	case string:
		s = x
	case StringBox:
		s = x.String()
	default:
		return nil, false
	}
	s = strings.TrimSpace(s)
	switch typ {
	case "DATE", "DATETIME", "TIMESTAMP":
		if len(s) >= 4 {
			if y, err := strconv.Atoi(s[:4]); err == nil {
				return int64(y), true
			}
		}
	case "TIME":
		return int64(clockNow().Year()), true // a TIME is today's date-time
	}
	return nil, false
}

// temporalTargetColumn reports a YEAR, DATE, DATETIME, TIMESTAMP or TIME
// column: INSERT ... SELECT converts values written to them by their
// source's type (temporalToYearColumn, temporalToTemporalColumn).
func temporalTargetColumn(col *ColumnDef) bool {
	if col == nil || col.SQLType == "" {
		return false
	}
	l := declaredLimitsFor(col.SQLType)
	return l.isYear || l.isTime || l.temporal != temporalNone
}

// temporalToTemporalColumn converts a temporal value to another temporal
// column type as MySQL does: a DATE-typed value written to a TIME column
// is 00:00:00, and a TIME-typed one written to a DATE/DATETIME/TIMESTAMP
// column is that time on the statement's day. Their texts were refused
// (1292) or stored as the zero date.
func temporalToTemporalColumn(expr query.Expression, col *ColumnDef, val interface{}, ctx *EvalContext) (interface{}, bool) {
	if val == nil || ctx == nil || col == nil || col.SQLType == "" {
		return nil, false
	}
	l := declaredLimitsFor(col.SQLType)
	if !l.isTime && l.temporal == temporalNone {
		return nil, false
	}
	switch src := ctx.TemporalType(expr, val); {
	case l.isTime && src == "DATE":
		return "00:00:00", true
	case l.isTime && (src == "DATETIME" || src == "TIMESTAMP"):
		// A date-time value's time, without the note a date-time text
		// gets (timeDateDropped), as MySQL converts typed values.
		if s, ok := toString(val); ok {
			if _, t, found := strings.Cut(strings.TrimSpace(s), " "); found {
				return t, true
			}
		}
		return nil, false
	case l.temporal != temporalNone && src == "TIME":
		t, ok := timeOnStatementDay(val)
		if !ok {
			return nil, false
		}
		if l.temporal == temporalDate {
			// The TIME is rounded to the second first (23:59:59.6 is the
			// next day); a time left is dropped, and MySQL notes it.
			rounded := t.Round(time.Second)
			if rounded.Hour() != 0 || rounded.Minute() != 0 || rounded.Second() != 0 {
				text := temporalInputText(val)
				if d, ok := parseTimeValue(text); ok {
					// Named by its whole seconds (-00:00:00.6 is -00:00:00).
					text = formatTimeColumn(d.Truncate(time.Second), 0)
					if d < 0 && !strings.HasPrefix(text, "-") {
						text = "-" + text
					}
				}
				noteNote(temporalWriteNote("date", text, col.Name))
			}
			return rounded.Format("2006-01-02"), true
		}
		return t.Format("2006-01-02 15:04:05.999999"), true
	}
	return nil, false
}

// negativeFraction reports a number below zero that rounds to zero or
// above it as an integer would: a negative DOUBLE or DECIMAL.
func negativeFraction(v interface{}) bool {
	switch x := v.(type) {
	case float64:
		return x < 0
	case query.Decimal:
		return strings.HasPrefix(string(x), "-") && strings.Trim(string(x), "-0.") != ""
	}
	return false
}
