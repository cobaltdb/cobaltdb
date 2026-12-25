package engine

import "testing"

// UNIX_TIMESTAMP of a number that names no date is 0 with MySQL 8.4's
// 1292 warning, the error of a strict data change; the zero date and
// dates with a zero month or day are 0 quietly. An expression argument
// gives its DECIMAL scale to the result.
func TestUnixTimestampNumberWarnings(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for q, want := range map[string]string{
		"SELECT UNIX_TIMESTAMP(1), UNIX_TIMESTAMP(20241301), UNIX_TIMESTAMP(0), UNIX_TIMESTAMP(1000), UNIX_TIMESTAMP(20241000)": "0,0,0,0,0",
		"SELECT CAST(UNIX_TIMESTAMP(COALESCE(TRUE, 1.0000)) AS CHAR), CAST(UNIX_TIMESTAMP(IF(1, 1, 2.5)) AS CHAR)":              "0.0000,0.0",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
	for q, want := range map[string]string{
		"SELECT UNIX_TIMESTAMP(1), UNIX_TIMESTAMP(20240231), UNIX_TIMESTAMP(0), UNIX_TIMESTAMP(1000), UNIX_TIMESTAMP(1e3), UNIX_TIMESTAMP(0.5)": "Warning,0,Incorrect datetime value: '1' Warning,0,Incorrect datetime value: '20240231'",
		"SELECT UNIX_TIMESTAMP(20240101.5), UNIX_TIMESTAMP(1.5)":                                                                                "Warning,0,Truncated incorrect date value: '20240101.5' Warning,0,Incorrect datetime value: '1.5'",
	} {
		queryRowsText(t, db, ctx, q)
		if got := queryRowsText(t, db, ctx, "SHOW WARNINGS"); got != want {
			t.Errorf("%s warnings = %q, want %q", q, got, want)
		}
	}
	if _, err := db.Exec(ctx, "CREATE TABLE ut (a BIGINT)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO ut VALUES (UNIX_TIMESTAMP(1))"); err == nil {
		t.Error("strict INSERT of UNIX_TIMESTAMP(1) succeeded, want 1292")
	}
}
