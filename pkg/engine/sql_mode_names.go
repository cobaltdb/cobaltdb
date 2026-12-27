package engine

import (
	"fmt"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// MySQL stores sql_mode as bits and shows them in its own order, with the
// combination modes ANSI and TRADITIONAL expanded to what they set, and
// refuses an unknown name (1231). The session kept the text as written,
// so SET sql_mode = 'TRADITIONAL' read back as TRADITIONAL, a leading
// comma (CONCAT(@@sql_mode, ',X') of an empty mode) stayed, and a typo
// such as NO_AUTO_CREATE_USER (removed in 8.0) was accepted.

// sqlModeOrder is MySQL 8.4's sql_mode names in bit order.
var sqlModeOrder = []string{
	"REAL_AS_FLOAT", "PIPES_AS_CONCAT", "ANSI_QUOTES", "IGNORE_SPACE", "NOT_USED",
	"ONLY_FULL_GROUP_BY", "NO_UNSIGNED_SUBTRACTION", "NO_DIR_IN_CREATE", "ANSI",
	"NO_AUTO_VALUE_ON_ZERO", "NO_BACKSLASH_ESCAPES", "STRICT_TRANS_TABLES",
	"STRICT_ALL_TABLES", "NO_ZERO_IN_DATE", "NO_ZERO_DATE", "ALLOW_INVALID_DATES",
	"ERROR_FOR_DIVISION_BY_ZERO", "TRADITIONAL", "HIGH_NOT_PRECEDENCE",
	"NO_ENGINE_SUBSTITUTION", "PAD_CHAR_TO_FULL_LENGTH", "TIME_TRUNCATE_FRACTIONAL",
}

// sqlModeCombinations are the modes ANSI and TRADITIONAL set besides
// themselves.
var sqlModeCombinations = map[string][]string{
	"ANSI":        {"REAL_AS_FLOAT", "PIPES_AS_CONCAT", "ANSI_QUOTES", "IGNORE_SPACE", "ONLY_FULL_GROUP_BY"},
	"TRADITIONAL": {"STRICT_TRANS_TABLES", "STRICT_ALL_TABLES", "NO_ZERO_IN_DATE", "NO_ZERO_DATE", "ERROR_FOR_DIVISION_BY_ZERO", "NO_ENGINE_SUBSTITUTION"},
}

// sqlModeBitNames are the sql_mode bits MySQL 8.4 accepts as a number
// (mysqlbinlog writes SET @@session.sql_mode=1168113696); the bits of
// modes MySQL removed (0x100 to 0x20000, 0x10000000) are 3899.
var sqlModeBitNames = []struct {
	bit  uint64
	name string
}{
	{1, "REAL_AS_FLOAT"}, {2, "PIPES_AS_CONCAT"}, {4, "ANSI_QUOTES"}, {8, "IGNORE_SPACE"},
	{16, "NOT_USED"}, {32, "ONLY_FULL_GROUP_BY"}, {64, "NO_UNSIGNED_SUBTRACTION"},
	{128, "NO_DIR_IN_CREATE"}, {1 << 18, "ANSI"}, {1 << 19, "NO_AUTO_VALUE_ON_ZERO"},
	{1 << 20, "NO_BACKSLASH_ESCAPES"}, {1 << 21, "STRICT_TRANS_TABLES"},
	{1 << 22, "STRICT_ALL_TABLES"}, {1 << 23, "NO_ZERO_IN_DATE"}, {1 << 24, "NO_ZERO_DATE"},
	{1 << 25, "ALLOW_INVALID_DATES"}, {1 << 26, "ERROR_FOR_DIVISION_BY_ZERO"},
	{1 << 27, "TRADITIONAL"}, {1 << 29, "HIGH_NOT_PRECEDENCE"},
	{1 << 30, "NO_ENGINE_SUBSTITUTION"}, {1 << 31, "PAD_CHAR_TO_FULL_LENGTH"},
	{1 << 32, "TIME_TRUNCATE_FRACTIONAL"},
}

// sqlModeValue is a SET sql_mode value as mode names: an integer is a bit
// mask (1231 from 2^33, 3899 for removed modes' bits), a DOUBLE or
// DECIMAL 1232, anything else its text.
func sqlModeValue(v interface{}) (string, error) {
	var bits uint64
	switch x := v.(type) {
	case int64:
		if x < 0 {
			return "", fmt.Errorf("Variable 'sql_mode' can't be set to the value of '%d'", x) //nolint:staticcheck // MySQL's message (1231)
		}
		bits = uint64(x)
	case uint64:
		bits = x
	case bool:
		if x {
			bits = 1
		}
	case float64, float32, query.Decimal:
		return "", fmt.Errorf("Incorrect argument type to variable 'sql_mode'") //nolint:staticcheck // MySQL's message (1232)
	default:
		return fmt.Sprint(v), nil
	}
	if bits >= 1<<33 {
		return "", fmt.Errorf("Variable 'sql_mode' can't be set to the value of '%d'", bits) //nolint:staticcheck // MySQL's message (1231)
	}
	var names []string
	rest := bits
	for _, b := range sqlModeBitNames {
		if bits&b.bit != 0 {
			names = append(names, b.name)
			rest &^= b.bit
		}
	}
	if rest != 0 {
		return "", fmt.Errorf("sql_mode=0x%08x is not supported.", rest) //nolint:staticcheck // MySQL's message (3899)
	}
	return strings.Join(names, ","), nil
}

// normalizeSQLMode is mode as MySQL stores and shows it; an unknown name
// is MySQL's 1231. DEFAULT is kept for the caller.
func normalizeSQLMode(mode string) (string, error) {
	up := strings.ToUpper(strings.TrimSpace(mode))
	if up == "DEFAULT" {
		return up, nil
	}
	set := map[string]bool{}
	written := strings.Split(strings.TrimSpace(mode), ",")
	for i, part := range strings.Split(up, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		known := false
		for _, n := range sqlModeOrder {
			if n == part {
				known = true
				break
			}
		}
		if !known {
			return "", fmt.Errorf("Variable 'sql_mode' can't be set to the value of '%s'", strings.TrimSpace(written[i])) //nolint:staticcheck // MySQL's message (1231)
		}
		set[part] = true
		for _, implied := range sqlModeCombinations[part] {
			set[implied] = true
		}
	}
	var out []string
	for _, n := range sqlModeOrder {
		if set[n] {
			out = append(out, n)
		}
	}
	return strings.Join(out, ","), nil
}

// sessionReadOnlyVariables are system variables MySQL refuses to set for a
// session (1621): only SET GLOBAL changes them.
var sessionReadOnlyVariables = map[string]bool{
	"MAX_ALLOWED_PACKET": true,
}

// errPrimaryKeyRequired is MySQL's 3750 under sql_require_primary_key.
var errPrimaryKeyRequired = fmt.Errorf("Unable to create or change a table without a primary key, when the system variable 'sql_require_primary_key' is set. Add a primary key to the table or unset this variable to avoid this message. Note that tables without a primary key can cause performance problems in row-based replication, so please consult your DBA before changing this setting.") //nolint:staticcheck // MySQL's message (3750)

// requirePrimaryKey reports whether the session has sql_require_primary_key
// on: CREATE TABLE without a primary key and DROP PRIMARY KEY then fail
// (managed MySQL services turn it on, and migrations are written for it).
func requirePrimaryKey(sess *Session) bool {
	if sess == nil {
		return false
	}
	v, ok := sess.variable("@@SQL_REQUIRE_PRIMARY_KEY")
	if !ok || v == nil {
		return false
	}
	switch x := v.(type) {
	case int64:
		return x != 0
	case string:
		return x == "1" || strings.EqualFold(x, "ON")
	}
	return false
}

// createsTableWithoutPrimaryKey reports a CREATE TABLE (not LIKE) that
// declares no primary key.
func createsTableWithoutPrimaryKey(s *query.CreateTableStmt) bool {
	if s.LikeTable != "" || len(s.PrimaryKey) > 0 {
		return false
	}
	for _, c := range s.Columns {
		if c.PrimaryKey {
			return false
		}
	}
	return true
}
