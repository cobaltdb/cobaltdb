package engine

import "testing"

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
