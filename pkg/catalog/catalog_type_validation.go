package catalog

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// validateDeclaredType refuses the column types MySQL refuses at CREATE
// or ALTER TABLE, with MySQL's errors: CHAR/BINARY longer than 255 and
// VARCHAR/VARBINARY longer than their character set allows (1074),
// DECIMAL precision above 65 (1426), a scale above 30 (1425), a scale
// larger than the precision (1427), FLOAT(p) above 53 (1063), a
// fractional-second precision above 6 (1426), BIT(0) (3013), BIT above
// 64 and display widths above 255 (1439), and duplicate ENUM/SET members
// (1291). They were accepted and stored. tableCollation is the CREATE
// TABLE's default collation as written ("" for none), or
// unknownTableCollation for ALTER TABLE: tables keep their collation
// normalized (latin1 is stored as utf8mb4), so the character set limit
// applies only to a column that names its own. listCollation is the
// collation an ENUM or SET column without its own (and without a known
// table collation) compares its members under: the table's stored one, or
// the catalog's default.
func validateDeclaredTypeIn(col *query.ColumnDef, tableCollation, listCollation string) error {
	if col == nil || col.SQLType == "" {
		return nil
	}
	t := strings.ToUpper(strings.TrimSpace(col.SQLType))
	if col.AutoIncrement && (strings.HasPrefix(t, "ENUM") || strings.HasPrefix(t, "SET")) {
		return fmt.Errorf("Incorrect column specifier for column '%s'", col.Name) //nolint:staticcheck // MySQL's message (1063)
	}
	if strings.HasPrefix(t, "ENUM") || strings.HasPrefix(t, "SET") {
		return validateListMembers(col, tableCollation, listCollation)
	}
	base, args := t, ""
	if i := strings.IndexByte(t, '('); i >= 0 {
		base = strings.TrimSpace(t[:i])
		if j := strings.IndexByte(t[i:], ')'); j > 0 {
			args = t[i+1 : i+j]
		}
	}
	if col.AutoIncrement {
		// Only integer columns number rows (MySQL 8.4 dropped FLOAT and
		// DOUBLE; VARCHAR, DECIMAL, DATE, ... AUTO_INCREMENT were taken).
		first := base
		if f := strings.Fields(base); len(f) > 0 {
			first = f[0]
		}
		switch first {
		case "TINYINT", "SMALLINT", "MEDIUMINT", "MIDDLEINT", "INT", "INTEGER", "BIGINT", "BOOL", "BOOLEAN", "SERIAL",
			"INT1", "INT2", "INT3", "INT4", "INT8":
		default:
			return fmt.Errorf("Incorrect column specifier for column '%s'", col.Name) //nolint:staticcheck // MySQL's message (1063)
		}
	}
	if args == "" {
		return nil
	}
	parts := strings.Split(args, ",")
	num := func(i int) (int64, bool) {
		if i >= len(parts) {
			return 0, false
		}
		n, err := strconv.ParseInt(strings.TrimSpace(parts[i]), 10, 64)
		return n, err == nil
	}
	tooLong := func(max int64) error {
		return fmt.Errorf("Column length too big for column '%s' (max = %d); use BLOB or TEXT instead", col.Name, max) //nolint:staticcheck // MySQL's message (1074)
	}
	widthError := func(max int) error {
		return fmt.Errorf("Display width out of range for column '%s' (max = %d)", col.Name, max) //nolint:staticcheck // MySQL's message (1439)
	}
	switch base {
	case "CHAR", "BINARY", "NCHAR", "CHARACTER":
		if n, ok := num(0); ok && n > 255 {
			return tooLong(255)
		}
	case "VARCHAR", "NVARCHAR", "CHARACTER VARYING", "VARBINARY":
		max := int64(65535)
		if base != "VARBINARY" {
			max = varcharLimit(col.Collation, tableCollation)
		}
		if n, ok := num(0); ok && n > max {
			return tooLong(max)
		}
	case "DECIMAL", "NUMERIC", "DEC", "FIXED", "FLOAT", "DOUBLE", "REAL", "DOUBLE PRECISION":
		m, okM := num(0)
		d, okD := num(1)
		decimal := base == "DECIMAL" || base == "NUMERIC" || base == "DEC" || base == "FIXED"
		if decimal && okM && m > 65 {
			return fmt.Errorf("Too-big precision %d specified for '%s'. Maximum is 65.", m, col.Name) //nolint:staticcheck // MySQL's message (1426)
		}
		if !decimal && okM && !okD && base == "FLOAT" && m > 53 {
			return fmt.Errorf("Incorrect column specifier for column '%s'", col.Name) //nolint:staticcheck // MySQL's message (1063)
		}
		if !decimal && okM && okD && m > 255 {
			return widthError(255)
		}
		if okD && d > 30 {
			return fmt.Errorf("Too big scale %d specified for column '%s'. Maximum is 30.", d, col.Name) //nolint:staticcheck // MySQL's message (1425)
		}
		if okM && okD && m < d {
			return fmt.Errorf("For float(M,D), double(M,D) or decimal(M,D), M must be >= D (column '%s').", col.Name) //nolint:staticcheck // MySQL's message (1427)
		}
	case "YEAR":
		if n, ok := num(0); ok && n != 4 {
			return fmt.Errorf("Invalid display width. Use YEAR instead.") //nolint:staticcheck // MySQL's message (1818)
		}
	case "TEXT", "BLOB":
		if n, ok := num(0); ok && n > 4294967295 {
			return widthError(4294967295)
		} else if !ok && strings.TrimSpace(parts[0]) != "" {
			return widthError(4294967295) // past int64
		}
	case "DATETIME", "TIMESTAMP", "TIME":
		if p, ok := num(0); ok && p > 6 {
			return fmt.Errorf("Too-big precision %d specified for '%s'. Maximum is 6.", p, col.Name) //nolint:staticcheck // MySQL's message (1426)
		}
	case "BIT":
		if n, ok := num(0); ok {
			if n == 0 {
				return fmt.Errorf("Invalid size for column '%s'.", col.Name) //nolint:staticcheck // MySQL's message (3013)
			}
			if n > 64 {
				return widthError(64)
			}
		}
	case "TINYINT", "SMALLINT", "MEDIUMINT", "INT", "INTEGER", "BIGINT":
		if n, ok := num(0); ok && n > 255 {
			return widthError(255)
		}
	}
	return nil
}

// unknownTableCollation stands for a table whose declared character set
// is not known (validateDeclaredType).
const unknownTableCollation = "\x00unknown"

// varcharLimit is the longest VARCHAR the column's character set allows
// (MySQL's 65,535-byte row limit): utf8mb4 16383 characters, utf8mb3
// 21845, single-byte character sets 65535. The column's collation as
// written decides, else the table's; without either the column is
// utf8mb4.
func varcharLimit(collation, tableCollation string) int64 {
	c := strings.ToLower(collation)
	if c == "" {
		if tableCollation == unknownTableCollation {
			return 65535
		}
		c = strings.ToLower(tableCollation)
	}
	switch {
	case c == "", strings.HasPrefix(c, "utf8mb4"):
		return 16383
	case strings.HasPrefix(c, "utf8"):
		return 21845
	}
	return 65535 // latin1, ascii, binary, NOCASE, ...
}

// validateListMembers refuses an ENUM or SET member past 255 characters
// (3505), a SET of more than 64 members (1097) or with a comma in a member
// (1367), and a member listed twice (1291): without trailing spaces
// (enumValues drops them, as MySQL does) and with ASCII letters folded
// under a _ci collation, as MySQL compares them ('Ä' and 'ä' stay apart).
func validateListMembers(col *query.ColumnDef, tableCollation, listCollation string) error {
	kind, members := "ENUM", enumValues(col.SQLType)
	if members == nil {
		kind, members = "SET", setValues(col.SQLType)
	}
	for _, m := range members {
		if utf8.RuneCountInString(m) > 255 {
			return fmt.Errorf("Too long enumeration/set value for column %s.", col.Name) //nolint:staticcheck // MySQL's message (3505)
		}
	}
	if kind == "SET" {
		if len(members) > 64 {
			return fmt.Errorf("Too many strings for column %s and SET", col.Name) //nolint:staticcheck // MySQL's message (1097)
		}
		for _, m := range members {
			if strings.Contains(m, ",") {
				return fmt.Errorf("Illegal set '%s' value found during parsing", m) //nolint:staticcheck // MySQL's message (1367)
			}
		}
	}
	collation := strings.ToLower(col.Collation)
	if collation == "" && tableCollation != unknownTableCollation {
		collation = strings.ToLower(tableCollation)
	}
	if collation == "" {
		collation = strings.ToLower(listCollation)
	}
	fold := strings.HasSuffix(collation, "_ci")
	seen := make(map[string]string, len(members))
	for _, m := range members {
		key := m
		if fold {
			key = asciiLower(key)
		}
		if first, ok := seen[key]; ok {
			// Named as first listed: ENUM('a', 'A') repeats 'a'.
			return fmt.Errorf("Column '%s' has duplicated value '%s' in %s", col.Name, first, kind) //nolint:staticcheck // MySQL's message (1291)
		}
		seen[key] = m
	}
	return nil
}

// validateColumnDefault refuses a literal DEFAULT the column cannot hold,
// as MySQL does (1067 "Invalid default value"): DATE
// DEFAULT '1962-03-32', INT DEFAULT 'abc', VARCHAR(3) DEFAULT 'abcd', an
// ENUM default outside its members. Expression defaults are evaluated per
// row; zero dates are refused only in sessions whose sql_mode has
// NO_ZERO_DATE (zeroDateRefused), as WordPress-era schemas declare them.
// MySQL refuses the others in non-strict sessions too.
func validateColumnDefault(col *ColumnDef) error {
	if col == nil || col.defaultExpr == nil {
		return nil
	}
	if col.Generated != "" {
		return errGeneratedColumnDefault // c INT AS (a) DEFAULT 1
	}
	if _, null := col.defaultExpr.(*query.NullLiteral); null && col.NotNull && !col.AutoIncrement {
		// DEFAULT NULL on a NOT NULL column (MySQL's 1067).
		return fmt.Errorf("Invalid default value for '%s'", col.Name) //nolint:staticcheck // MySQL's message (1067)
	}
	if col.AutoIncrement {
		if _, null := col.defaultExpr.(*query.NullLiteral); !null {
			// An AUTO_INCREMENT column takes no DEFAULT (MySQL's 1067).
			return fmt.Errorf("Invalid default value for '%s'", col.Name) //nolint:staticcheck // MySQL's message (1067)
		}
	}
	if col.DefaultIsExpr {
		return nil
	}
	switch x := col.defaultExpr.(type) {
	case *query.StringLiteral:
		if setValues(col.SQLType) != nil && !x.Hex {
			if _, err := strconv.Atoi(strings.TrimSpace(x.Value)); err == nil {
				// SET DEFAULT '1': MySQL takes members only (an INSERT of
				// '1' names them by bits).
				return fmt.Errorf("Invalid default value for '%s'", col.Name) //nolint:staticcheck // MySQL's message (1067)
			}
		}
	case *query.NumberLiteral:
	case *query.BooleanLiteral:
		// TRUE/FALSE are 1/0: no date (FALSE the zero date) and no
		// ENUM/SET member, as MySQL refuses them.
		if l := declaredLimitsFor(col.SQLType); l != nil && l.temporal != temporalNone {
			if !x.Value {
				return zeroDateDefault(col)
			}
			return fmt.Errorf("Invalid default value for '%s'", col.Name) //nolint:staticcheck // MySQL's message (1067)
		}
		if enumValues(col.SQLType) != nil || setValues(col.SQLType) != nil {
			return fmt.Errorf("Invalid default value for '%s'", col.Name) //nolint:staticcheck // MySQL's message (1067)
		}
		return nil
	default:
		return nil
	}
	if updateSetSequential() && lobDefaultType(col.SQLType) {
		// A MySQL session: a literal DEFAULT of a TEXT, BLOB, JSON or
		// spatial column is 1101 (columnDefault drops an empty string
		// with a warning outside strict mode).
		return lobDefaultError(col.Name)
	}
	v, err := EvalExpression(col.defaultExpr, nil)
	if err != nil || v == nil {
		return nil
	}
	if s, ok := v.(string); ok {
		// Only a date column's zero date: VARCHAR DEFAULT '0000-00-00'
		// and TIME DEFAULT '10:00:00' (read as 2010-00-00) are values.
		if l := declaredLimitsFor(col.SQLType); l != nil && l.temporal != temporalNone {
			if _, zero := parseZeroDate(s); zero {
				return zeroDateDefault(col)
			}
		}
	}
	invalid := fmt.Errorf("Invalid default value for '%s'", col.Name) //nolint:staticcheck // MySQL's message (1067)
	if limits := declaredLimitsFor(col.SQLType); limits != nil {
		if limits.isTime {
			if s, ok := v.(string); ok && strings.TrimSpace(s) == "" {
				return invalid // TIME DEFAULT '' (MySQL's 1067 in every mode)
			}
		}
		if limits.temporal != temporalNone {
			if _, isNumber := col.defaultExpr.(*query.NumberLiteral); isNumber {
				if _, zero := parseZeroDate(v); zero {
					return zeroDateDefault(col) // DATE DEFAULT 0
				}
			}
		}
		if limits.isDecimal {
			// DECIMAL DEFAULT '12abc': MySQL's 1366 when strict; otherwise
			// the leading number is kept with a note (1265).
			if s, ok := v.(string); ok {
				trimmed := strings.TrimSpace(s)
				if prefix := numericPrefixRe.FindString(trimmed); prefix != "" && prefix != trimmed {
					if lenient, _ := lenientWrite(); !lenient {
						return fmt.Errorf("column '%s': invalid decimal value \"%s\"", col.Name, s)
					}
					noteNote(fmt.Errorf("Data truncated for column '%s'", col.Name)) //nolint:staticcheck // MySQL's note (1265)
					col.defaultExpr = &query.NumberLiteral{Value: mustParseFloat(prefix), Raw: prefix}
					col.Default = prefix
					v = col.defaultExpr.(*query.NumberLiteral).Value
				}
			}
		}
		if strings.Contains(strings.ToUpper(col.SQLType), "UNSIGNED") && negativeNumber(v) {
			return invalid // INT UNSIGNED DEFAULT -1 (MySQL's 1067 in every mode)
		}
	}
	if lit, isNumber := col.defaultExpr.(*query.NumberLiteral); isNumber {
		if member, ok, listType := numericListDefault(col, lit, v); listType {
			if !ok {
				return invalid
			}
			col.Default = "'" + strings.ReplaceAll(member, "'", "''") + "'"
			col.defaultExpr = &query.StringLiteral{Value: member}
			return nil
		}
		if text, ok := numberDefaultText(col, lit, v); ok {
			col.Default = "'" + text + "'"
			col.defaultExpr = &query.StringLiteral{Value: text}
		}
	}
	if values := enumValues(col.SQLType); values != nil {
		if s, ok := v.(string); ok {
			found := false
			for _, m := range values {
				if strings.EqualFold(m, s) {
					found = true
					break
				}
			}
			if !found {
				return invalid
			}
		}
		return nil
	}
	tmp := &TableDef{Columns: []ColumnDef{*col}}
	row := []interface{}{hexForColumn(col.defaultExpr, col, v)}
	var verr error
	strictWrites(func() {
		verr = enforceColumnTypes(tmp, row)
	})
	if verr != nil {
		return invalid
	}
	if l := declaredLimitsFor(col.SQLType); l != nil && l.temporal != temporalNone {
		if _, zero := parseZeroDate(row[0]); zero {
			return zeroDateDefault(col) // DATE DEFAULT '0' stores the zero date
		}
	}
	return nil
}

// numberDefaultText is the text a character column stores for a number
// literal DEFAULT, as MySQL stores it when the column is created: a
// decimal keeps its scale ('1.50'), a double is MySQL's text of it
// (1.5e3 is '1500', 2.5E-3 '0.0025') and a negative zero is '0.0'; the
// literal as written went into SHOW CREATE TABLE and the default stored
// the float's text ('1.5').
func numberDefaultText(col *ColumnDef, lit *query.NumberLiteral, v interface{}) (string, bool) {
	if !columnStoresText(col) {
		return "", false
	}
	var text string
	switch x := v.(type) {
	case float64:
		if strings.ContainsAny(lit.Raw, "eE") {
			text = query.MySQLDoubleText(x)
		} else if t, ok := query.DecimalText(lit, v, nil).(string); ok {
			text = t
		} else {
			return "", false
		}
	case int64, query.Decimal:
		t, ok := query.DecimalText(lit, v, nil).(string)
		if !ok {
			return "", false
		}
		text = t
	default:
		return "", false
	}
	if strings.HasPrefix(text, "-") && strings.Trim(text, "-0.") == "" {
		text = text[1:]
	}
	return text, true
}

// zeroDateDefault checks a zero date DEFAULT: refused in sessions whose
// sql_mode has NO_ZERO_DATE (MySQL's default), 1067 when strict, else a
// 1264 warning.
func zeroDateDefault(col *ColumnDef) error {
	if zeroDateRefused("0000-00-00") {
		if lenient, _ := lenientWrite(); !lenient {
			return fmt.Errorf("Invalid default value for '%s'", col.Name) //nolint:staticcheck // MySQL's message (1067)
		}
		noteWarning(fmt.Errorf("Out of range value for column '%s'", col.Name)) //nolint:staticcheck // MySQL's message (1264)
	}
	return nil
}

// negativeNumber reports whether v is a number (or numeric text) below 0.
func negativeNumber(v interface{}) bool {
	switch x := v.(type) {
	case int64:
		return x < 0
	case float64:
		return x < 0
	case query.Decimal:
		return strings.HasPrefix(string(x), "-") && strings.Trim(string(x), "-0.") != ""
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(x), 64)
		return err == nil && f < 0
	}
	return false
}

// mustParseFloat reads a numeric prefix (numericPrefixRe's match).
func mustParseFloat(s string) float64 {
	f, _ := strconv.ParseFloat(s, 64)
	return f
}

// lobDefaultType reports a declared type that takes no literal DEFAULT
// in MySQL: TEXT/BLOB types, JSON and spatial types.
func lobDefaultType(sqlType string) bool {
	if textOrBlobType(sqlType) {
		return true
	}
	base := strings.ToUpper(strings.TrimSpace(sqlType))
	if i := strings.IndexAny(base, "( "); i >= 0 {
		base = base[:i]
	}
	switch base {
	case "JSON", "GEOMETRY", "POINT", "LINESTRING", "POLYGON", "MULTIPOINT", "MULTILINESTRING", "MULTIPOLYGON", "GEOMETRYCOLLECTION", "GEOMCOLLECTION":
		return true
	}
	return false
}

// lobDefaultError is MySQL's 1101 for a DEFAULT of a TEXT, BLOB, JSON or
// spatial column.
func lobDefaultError(name string) error {
	return fmt.Errorf("BLOB, TEXT, GEOMETRY or JSON column '%s' can't have a default value", name) //nolint:staticcheck // MySQL's message (1101)
}

// errGeneratedColumnDefault is MySQL's 1221 for a DEFAULT of a generated
// column (CREATE, ADD, MODIFY or ALTER COLUMN SET DEFAULT).
var errGeneratedColumnDefault = errors.New("Incorrect usage of DEFAULT and generated column") //nolint:staticcheck // MySQL's message (1221)

// numericListDefault is MySQL's reading of a number as an ENUM or SET
// column's DEFAULT: the number's text must name a member (ENUM('a','b')
// DEFAULT 2 is 1067), and the default is then the member at that position
// or the members of that bit mask (ENUM('2','1') DEFAULT 1 is '2', SET('x',
// '3') DEFAULT 3 is 'x,3'). listType is false for other columns.
func numericListDefault(col *ColumnDef, lit *query.NumberLiteral, v interface{}) (member string, ok, listType bool) {
	enum, set := enumValues(col.SQLType), setValues(col.SQLType)
	if enum == nil && set == nil {
		return "", false, false
	}
	members := enum
	if members == nil {
		members = set
	}
	named := false
	for _, m := range members {
		if strings.EqualFold(m, lit.Raw) {
			named = true
			break
		}
	}
	if !named {
		return "", false, true
	}
	var stored interface{}
	if enum != nil {
		stored, ok = enumValueForNumber(enum, v)
	} else {
		stored, ok = setValueForNumber(set, v)
	}
	s, isString := stored.(string)
	if !ok || !isString {
		return "", false, true
	}
	return s, true, true
}

// asciiLower lowercases s's ASCII letters only.
func asciiLower(s string) string {
	b := []byte(s)
	for i, c := range b {
		if 'A' <= c && c <= 'Z' {
			b[i] = c + 'a' - 'A'
		}
	}
	return string(b)
}

// lenientLOBType is the TEXT or BLOB type a CREATE TABLE without strict
// mode gives a VARCHAR or VARBINARY column longer than its character set
// allows, as MySQL converts it (note 1246): MEDIUM or LONG by the bytes
// it may hold. A column with a DEFAULT is not converted (1074 stays).
func lenientLOBType(col *query.ColumnDef, tableCollation string) (string, bool) {
	if col == nil || col.Default != nil {
		return "", false
	}
	if lenient, _ := lenientWrite(); !lenient {
		return "", false
	}
	t := strings.ToUpper(strings.TrimSpace(col.SQLType))
	i := strings.IndexByte(t, '(')
	j := strings.IndexByte(t, ')')
	if i < 0 || j < i {
		return "", false
	}
	base := strings.TrimSpace(t[:i])
	n, err := strconv.ParseInt(strings.TrimSpace(t[i+1:j]), 10, 64)
	if err != nil {
		return "", false
	}
	binary := base == "VARBINARY"
	if !binary && base != "VARCHAR" && base != "NVARCHAR" && base != "CHARACTER VARYING" {
		return "", false
	}
	limit, width := int64(65535), int64(1)
	if !binary {
		limit = varcharLimit(col.Collation, tableCollation)
		width = 65535 / limit // 4, 3 or 1 bytes a character
	}
	if n <= limit {
		return "", false
	}
	from, to := "VARCHAR", "TEXT"
	if binary {
		from, to = "VARBINARY", "BLOB"
	}
	noteNote(fmt.Errorf("Converting column '%s' from %s to %s", col.Name, from, to)) //nolint:staticcheck // MySQL's message (1246)
	if n*width <= 16777215 {
		return "MEDIUM" + to, true
	}
	return "LONG" + to, true
}

// lobTypeOr is col's declared type, as lenientLOBType converted it.
func lobTypeOr(converted map[string]string, col *query.ColumnDef) string {
	if t, ok := converted[strings.ToLower(col.Name)]; ok {
		return t
	}
	return col.SQLType
}
