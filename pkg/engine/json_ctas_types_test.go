package engine

import (
	"strings"
	"testing"
)

// CREATE TABLE ... AS SELECT gives JSON functions' text MySQL 8.4's types
// and collations: JSON_QUOTE six characters per character plus two,
// JSON_TYPE VARCHAR(17), JSON_VALUE VARCHAR(512) in utf8mb4_0900_bin, and
// JSON text (->>, JSON_UNQUOTE, CONCAT(j, ...)) utf8mb4_bin.
func TestJSONFunctionCTASTypes(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE src (j JSON, s VARCHAR(10))",
		`INSERT INTO src VALUES ('{"k": "a"}', 'A')`,
		"CREATE TABLE dst AS SELECT JSON_QUOTE(s) a, JSON_TYPE(j) b, JSON_VALUE(j, '$.k') c, j->>'$.k' d, CONCAT(j, '') e FROM src",
	)
	got := queryRowsText(t, db, ctx, "SHOW CREATE TABLE dst")
	for _, want := range []string{
		"`a` varchar(62) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin",
		"`b` varchar(17) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin",
		"`c` varchar(512) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin",
		"`d` longtext CHARACTER SET utf8mb4 COLLATE utf8mb4_bin",
		"`e` longtext CHARACTER SET utf8mb4 COLLATE utf8mb4_bin",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("SHOW CREATE TABLE lacks %q:\n%s", want, got)
		}
	}
}

// UNHEX and FROM_BASE64 size their VARBINARY results from the argument's
// bytes (four per character of a character string), as MySQL does, and a
// predicate is one character long in string functions.
func TestBinaryDecodeCTASLengths(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE src (s VARCHAR(10), b VARBINARY(10))",
		"CREATE TABLE dst AS SELECT UNHEX(s) a, FROM_BASE64('abcd') c, UNHEX(b) d, FROM_BASE64(b) e, CONCAT(s = 'a') f FROM src",
	)
	got := queryRowsText(t, db, ctx, "SHOW CREATE TABLE dst")
	for _, want := range []string{"`a` varbinary(20)", "`c` varbinary(12)", "`d` varbinary(5)", "`e` varbinary(7)", "`f` varchar(1)"} {
		if !strings.Contains(got, want) {
			t.Errorf("SHOW CREATE TABLE lacks %q:\n%s", want, got)
		}
	}
}
