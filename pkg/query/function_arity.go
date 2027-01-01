package query

import (
	"fmt"
	"strings"
)

// functionArity is the number of arguments a MySQL builtin takes: min
// and max (max < 0: no limit). grammar marks the functions MySQL's
// grammar spells out (wrong counts are syntax errors, 1064); the others
// are its native functions (1582).
type functionArity struct {
	min, max int
	grammar  bool
}

// functionArityParity is 1 for functions whose count must be odd (a
// document and path/value pairs: JSON_SET), 2 for even (key/value pairs:
// JSON_OBJECT).
var functionArityParity = map[string]int{
	"JSON_OBJECT": 2, "JSON_SET": 1, "JSON_INSERT": 1, "JSON_REPLACE": 1,
	"JSON_ARRAY_APPEND": 1, "JSON_ARRAY_INSERT": 1,
}

// nativeFunctionArity lists the builtins whose argument count is checked
// when a call is parsed, as MySQL does: ABS(1, 2) is an error, where the
// extra arguments were ignored (ABS(1, 2) was 1). Functions with SQLite
// forms the engine also accepts (DATE/TIME with modifiers, LTRIM/RTRIM
// with a character set, JSON_TYPE with a path) are left out, and so
// are aggregates.
var nativeFunctionArity = map[string]functionArity{}

func init() {
	one := []string{"ABS", "ACOS", "ASIN", "COS", "COT", "CEIL", "CEILING", "DEGREES", "EXP",
		"FLOOR", "LN", "LOG10", "LOG2", "RADIANS", "SIGN", "SIN", "SQRT", "TAN", "BIN",
		"BIT_LENGTH", "CHAR_LENGTH", "CHARACTER_LENGTH", "HEX", "LCASE", "LENGTH", "LOWER",
		"OCT", "OCTET_LENGTH", "ORD", "QUOTE", "SOUNDEX", "SPACE", "UCASE", "UNHEX", "UPPER",
		"DAYNAME", "DAYOFMONTH", "DAYOFWEEK", "DAYOFYEAR", "LAST_DAY", "MONTHNAME",
		"SEC_TO_TIME", "TIME_TO_SEC", "TO_DAYS", "TO_SECONDS", "WEEKDAY", "WEEKOFYEAR",
		"FROM_DAYS", "MD5", "SHA1", "SHA", "CRC32", "TO_BASE64", "FROM_BASE64", "INET_ATON",
		"INET_NTOA", "INET6_ATON", "INET6_NTOA", "IS_IPV4", "IS_IPV6", "IS_IPV4_COMPAT",
		"IS_IPV4_MAPPED", "IS_UUID", "JSON_VALID", "JSON_DEPTH", "JSON_QUOTE",
		"JSON_UNQUOTE", "JSON_PRETTY", "JSON_STORAGE_SIZE", "ISNULL", "BIT_COUNT"}
	for _, f := range one {
		nativeFunctionArity[f] = functionArity{1, 1, false}
	}
	two := []string{"POW", "POWER", "ATAN2", "DATEDIFF", "TIMEDIFF", "IFNULL", "NULLIF",
		"STRCMP", "FIND_IN_SET", "INSTR", "PERIOD_ADD", "PERIOD_DIFF", "MAKEDATE", "ADDTIME",
		"SUBTIME", "DATE_FORMAT", "TIME_FORMAT", "STR_TO_DATE", "SHA2"}
	for _, f := range two {
		nativeFunctionArity[f] = functionArity{2, 2, false}
	}
	for _, f := range []string{"LPAD", "RPAD", "SUBSTRING_INDEX", "MAKETIME", "CONV", "CONVERT_TZ"} {
		nativeFunctionArity[f] = functionArity{3, 3, false}
	}
	for _, f := range []string{"PI", "UUID", "CONNECTION_ID", "VERSION"} {
		nativeFunctionArity[f] = functionArity{0, 0, false}
	}
	nativeFunctionArity["GTID_SUBSET"] = functionArity{2, 2, false}
	nativeFunctionArity["STATEMENT_DIGEST"] = functionArity{1, 1, false}
	nativeFunctionArity["STATEMENT_DIGEST_TEXT"] = functionArity{1, 1, false}
	nativeFunctionArity["GTID_SUBTRACT"] = functionArity{2, 2, false}
	nativeFunctionArity["WAIT_FOR_EXECUTED_GTID_SET"] = functionArity{1, 2, false}
	nativeFunctionArity["SOURCE_POS_WAIT"] = functionArity{2, 4, false}
	nativeFunctionArity["MASTER_POS_WAIT"] = functionArity{2, 4, false}
	nativeFunctionArity["ATAN"] = functionArity{1, 2, false}
	nativeFunctionArity["RAND"] = functionArity{0, 1, false}
	nativeFunctionArity["AES_ENCRYPT"] = functionArity{2, 6, false}
	nativeFunctionArity["AES_DECRYPT"] = functionArity{2, 6, false}
	for _, f := range []string{"ASCII", "REVERSE", "DAY", "HOUR", "MICROSECOND", "MINUTE",
		"MONTH", "QUARTER", "SECOND", "YEAR"} {
		nativeFunctionArity[f] = functionArity{1, 1, true}
	}
	for _, f := range []string{"MOD", "TRUNCATE", "REPEAT", "LEFT", "RIGHT"} {
		nativeFunctionArity[f] = functionArity{2, 2, true}
	}
	for _, f := range []string{"IF", "REPLACE"} {
		nativeFunctionArity[f] = functionArity{3, 3, true}
	}
	for f, a := range map[string]functionArity{
		"ROUND": {1, 2, false}, "CONCAT": {1, -1, false}, "ELT": {2, -1, false},
		"FIELD": {2, -1, false}, "MAKE_SET": {2, -1, false}, "EXPORT_SET": {3, 5, false},
		"LOCATE": {2, 3, false}, "LOAD_FILE": {1, 1, false}, "GREATEST": {2, -1, false},
		"LEAST": {2, -1, false}, "FROM_UNIXTIME": {1, 2, false}, "UNIX_TIMESTAMP": {0, 1, false},
		"YEARWEEK": {1, 2, false}, "BENCHMARK": {2, 2, false}, "FOUND_ROWS": {0, 0, false},
		"LAST_INSERT_ID": {0, 1, false}, "ICU_VERSION": {0, 0, false}, "UUID_SHORT": {0, 0, false},
		"VALIDATE_PASSWORD_STRENGTH": {1, 1, false},
		"LOG":                        {1, 2, true}, "FORMAT": {2, 3, true}, "SUBSTRING": {2, 3, true},
		"SUBSTR": {2, 3, true}, "ADDDATE": {2, 2, true}, "SUBDATE": {2, 2, true},
		"TIMESTAMP": {1, 2, true}, "WEEK": {1, 2, true}, "UTC_DATE": {0, 0, true},
		"CHARSET": {1, 1, true}, "COLLATION": {1, 1, true}, "USER": {0, 0, true},
		"CURRENT_USER": {0, 0, true}, "SESSION_USER": {0, 0, true}, "SYSTEM_USER": {0, 0, true},
		"SCHEMA": {0, 0, true}, "ROW_COUNT": {0, 0, true},
	} {
		nativeFunctionArity[f] = a
	}
	for f, a := range map[string]functionArity{
		"JSON_OBJECT": {0, -1, false}, "JSON_SET": {3, -1, false}, "JSON_INSERT": {3, -1, false},
		"JSON_REPLACE": {3, -1, false}, "JSON_ARRAY_APPEND": {3, -1, false},
		"JSON_ARRAY_INSERT": {3, -1, false}, "JSON_MERGE_PATCH": {2, -1, false},
		"JSON_MERGE_PRESERVE": {2, -1, false}, "JSON_MERGE": {2, -1, false},
		"JSON_REMOVE": {2, -1, false}, "JSON_EXTRACT": {2, -1, false},
		"JSON_CONTAINS": {2, 3, false}, "JSON_CONTAINS_PATH": {3, -1, false},
		"JSON_KEYS": {1, 2, false}, "JSON_LENGTH": {1, 2, false},
		"JSON_SEARCH": {3, -1, false}, "JSON_OVERLAPS": {2, 2, false},
		"JSON_SCHEMA_VALID": {2, 2, false}, "JSON_SCHEMA_VALIDATION_REPORT": {2, 2, false},
	} {
		nativeFunctionArity[f] = a
	}
	nativeFunctionArity["CURDATE"] = functionArity{0, 0, true}
	nativeFunctionArity["NOW"] = functionArity{0, 1, true}
	nativeFunctionArity["DATABASE"] = functionArity{0, 0, true}
}

// checkFunctionArity refuses a call of a MySQL builtin with the wrong
// number of arguments: MySQL's 1582 for its native functions, a syntax
// error (1064) for those its grammar spells out.
// IsNativeFunction reports whether name (any case) is one of MySQL's
// native functions (item_create.cc's, not grammar-spelled ones), which a
// stored function may share a name with (MySQL's note 1585).
func IsNativeFunction(name string) bool {
	a, ok := nativeFunctionArity[strings.ToUpper(name)]
	return ok && !a.grammar
}

// written is the name as the statement spells it, which MySQL's message
// repeats.
func checkFunctionArity(name, written string, n int) error {
	if internalDDFunctions[name] {
		return &InternalFunctionError{Name: written}
	}
	a, ok := nativeFunctionArity[name]
	if !ok || (n >= a.min && (a.max < 0 || n <= a.max) && (functionArityParity[name] == 0 || n%2 == functionArityParity[name]%2)) {
		return nil
	}
	if a.grammar {
		return fmt.Errorf("syntax error near '%s(': wrong number of arguments", strings.ToLower(name))
	}
	return &ArityError{Name: written}
}

// internalDDFunctions are MySQL's data dictionary functions, which only
// its own information_schema views may call (3566 elsewhere, before the
// arguments are counted).
var internalDDFunctions = map[string]bool{
	"CAN_ACCESS_COLUMN":                        true,
	"CAN_ACCESS_DATABASE":                      true,
	"CAN_ACCESS_EVENT":                         true,
	"CAN_ACCESS_RESOURCE_GROUP":                true,
	"CAN_ACCESS_ROUTINE":                       true,
	"CAN_ACCESS_TABLE":                         true,
	"CAN_ACCESS_TRIGGER":                       true,
	"CAN_ACCESS_USER":                          true,
	"CAN_ACCESS_VIEW":                          true,
	"GET_DD_COLUMN_PRIVILEGES":                 true,
	"GET_DD_CREATE_OPTIONS":                    true,
	"GET_DD_INDEX_PRIVATE_DATA":                true,
	"GET_DD_INDEX_SUB_PART_LENGTH":             true,
	"GET_DD_PROPERTY_KEY_VALUE":                true,
	"GET_DD_SCHEMA_OPTIONS":                    true,
	"GET_DD_TABLESPACE_PRIVATE_DATA":           true,
	"INTERNAL_AUTO_INCREMENT":                  true,
	"INTERNAL_AVG_ROW_LENGTH":                  true,
	"INTERNAL_CHECK_TIME":                      true,
	"INTERNAL_CHECKSUM":                        true,
	"INTERNAL_DATA_FREE":                       true,
	"INTERNAL_DATA_LENGTH":                     true,
	"INTERNAL_DD_CHAR_LENGTH":                  true,
	"INTERNAL_GET_COMMENT_OR_ERROR":            true,
	"INTERNAL_GET_DD_COLUMN_EXTRA":             true,
	"INTERNAL_GET_ENABLED_ROLE_JSON":           true,
	"INTERNAL_GET_HOSTNAME":                    true,
	"INTERNAL_GET_USERNAME":                    true,
	"INTERNAL_GET_VIEW_WARNING_OR_ERROR":       true,
	"INTERNAL_INDEX_COLUMN_CARDINALITY":        true,
	"INTERNAL_INDEX_LENGTH":                    true,
	"INTERNAL_IS_ENABLED_ROLE":                 true,
	"INTERNAL_IS_MANDATORY_ROLE":               true,
	"INTERNAL_KEYS_DISABLED":                   true,
	"INTERNAL_MAX_DATA_LENGTH":                 true,
	"INTERNAL_TABLE_ROWS":                      true,
	"INTERNAL_TABLESPACE_AUTOEXTEND_SIZE":      true,
	"INTERNAL_TABLESPACE_DATA_FREE":            true,
	"INTERNAL_TABLESPACE_EXTENT_SIZE":          true,
	"INTERNAL_TABLESPACE_EXTRA":                true,
	"INTERNAL_TABLESPACE_FREE_EXTENTS":         true,
	"INTERNAL_TABLESPACE_ID":                   true,
	"INTERNAL_TABLESPACE_INITIAL_SIZE":         true,
	"INTERNAL_TABLESPACE_LOGFILE_GROUP_NAME":   true,
	"INTERNAL_TABLESPACE_LOGFILE_GROUP_NUMBER": true,
	"INTERNAL_TABLESPACE_MAXIMUM_SIZE":         true,
	"INTERNAL_TABLESPACE_ROW_FORMAT":           true,
	"INTERNAL_TABLESPACE_STATUS":               true,
	"INTERNAL_TABLESPACE_TOTAL_EXTENTS":        true,
	"INTERNAL_TABLESPACE_TYPE":                 true,
	"INTERNAL_TABLESPACE_VERSION":              true,
	"INTERNAL_UPDATE_TIME":                     true,
	"INTERNAL_USE_TERMINOLOGY_PREVIOUS":        true,
}

// InternalFunctionError is MySQL's 3566 for a data dictionary function
// called by a statement.
type InternalFunctionError struct{ Name string }

func (e *InternalFunctionError) Error() string {
	return "Access to native function '" + e.Name + "' is rejected."
}

// ArityError is MySQL's 1582: a native function called with the wrong
// number of arguments.
type ArityError struct{ Name string }

func (e *ArityError) Error() string {
	return "Incorrect parameter count in the call to native function '" + e.Name + "'"
}
