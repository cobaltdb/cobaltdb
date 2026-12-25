package engine

import (
	"strings"
	"testing"
)

// CAST(x AS CHAR) of bytes that are no UTF-8 is NULL in a strict session
// and the text before the first bad byte otherwise, with MySQL's warning
// 1300 (the protocol's code) naming up to three bytes from it (MySQL 8.4).
func TestCastInvalidUTF8ToChar(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	if got, want := queryRowsText(t, db, ctx, "SELECT CAST(0x61FF62 AS CHAR) IS NULL, CAST(0x61FF62 AS CHAR(2)) IS NULL, CONVERT(0x61FF62 USING utf8mb4) IS NULL, CAST(0xC3A7 AS CHAR) = 'ç', CONVERT(0x61, CHAR)"), "true,true,true,true,a"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	if got := queryRowsText(t, db, ctx, "SELECT CAST(0x61626364656667FF6869 AS CHAR) IS NULL"); got != "true" {
		t.Errorf("strict CAST IS NULL = %q, want true", got)
	}
	if got, want := queryRowsText(t, db, ctx, "SHOW WARNINGS"), "Warning,0,Invalid utf8mb4 character string: 'FF6869'"; got != want {
		t.Errorf("warnings = %q, want %q", got, want)
	}
	if _, err := db.Exec(ctx, "SET sql_mode = ''"); err != nil {
		t.Fatal(err)
	}
	if got, want := queryRowsText(t, db, ctx, "SELECT CAST(0x61FF62 AS CHAR), LENGTH(CAST(0x61C3 AS CHAR))"), "a,1"; got != want {
		t.Errorf("non-strict got %q, want %q", got, want)
	}
}

// CONVERT(x USING cs) and CAST(x AS CHAR CHARACTER SET cs) are text of
// cs's default collation (MySQL 8.4): a binary or utf8mb4_bin operand
// then compares case-insensitively under utf8mb4_0900_ai_ci, and views
// keep the form as written.
func TestConvertUsingHasCharsetCollation(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, q := range []string{
		"CREATE TABLE cu (id INT PRIMARY KEY, v VARBINARY(5), s VARCHAR(5) COLLATE utf8mb4_bin)",
		"INSERT INTO cu VALUES (1, 'ok', 'Ab')",
		"CREATE VIEW cuv AS SELECT CONVERT(s USING utf8mb4) a, CAST(s AS CHAR CHARACTER SET latin1) b FROM cu",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	if got, want := queryRowsText(t, db, ctx, "SELECT CONVERT(v USING utf8mb4) = 'OK', CAST(v AS CHAR CHARACTER SET utf8mb4) = 'OK', CONVERT(s USING utf8mb4) = 'ab', COLLATION(CONVERT(s USING utf8mb4)), COLLATION(CONVERT(v USING utf8mb3)), CONVERT(s USING binary) = 'ab' FROM cu"), "true,true,true,utf8mb4_0900_ai_ci,utf8mb3_general_ci,false"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	if got := queryRowsText(t, db, ctx, "SHOW CREATE VIEW cuv"); !strings.Contains(got, "convert(`cu`.`s` using utf8mb4) AS `a`,cast(`cu`.`s` as char charset latin1) AS `b`") {
		t.Errorf("SHOW CREATE VIEW = %q", got)
	}
}

// CONVERT/CAST to a character set turns the characters the set lacks into
// '?', and reads a binary string's bytes in the set, as MySQL 8.4 does
// (the result stays stored as UTF-8).
func TestConvertToCharsetRoundTrips(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	if got, want := queryRowsText(t, db, ctx, "SELECT CONVERT('çğü' USING latin1), CAST('çğü💡' AS CHAR CHARACTER SET ascii), CONVERT('💡x' USING utf8mb3), CONVERT('çğ💡' USING ucs2), CONVERT('ç' USING latin1) = 'ç', CONVERT(RPAD(0xC3A7, 3, 'a') USING latin1), CONVERT(UNHEX('E7') USING latin1)"), "ç?ü,????,?x,çğ?,true,Ã§a,ç"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}
