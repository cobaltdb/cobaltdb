package engine

import (
	"strings"
	"testing"
)

// a DIV b is BIGINT UNSIGNED when an operand is, and ROUND of a temporal
// value rounds its number as a DOUBLE (half to even), as in MySQL 8.4.
func TestUnsignedDivAndTemporalRound(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, q := range []string{"SELECT 0 - (0x41 DIV 2)", "SELECT (CAST(5 AS UNSIGNED) DIV 1) - 6",
		"SELECT 0x41 DIV '-3.5e1'", "SELECT 0x41 DIV -0.5", "SELECT '-65' DIV 0x01"} {
		if _, err := db.Query(ctx, q); err == nil || !strings.Contains(err.Error(), "out of range") {
			t.Errorf("%s: %v, want 1690", q, err)
		}
	}
	if got := queryRowsText(t, db, ctx, "SELECT (7 DIV 2) - 100, (0x41 DIV 2) + 1, 0x41 DIV '-100'"); got != "-97,33,0" {
		t.Errorf("signed DIV: got %q", got)
	}
	if _, err := db.Exec(ctx, "CREATE TABLE rtt (d DATETIME(1), tm TIME(1))"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO rtt VALUES ('2024-02-29 13:45:10.5', '10:00:00.5'), "+
		"('2024-02-29 13:45:11.5', '-10:00:01.5')"); err != nil {
		t.Fatal(err)
	}
	q := "SELECT CONCAT(ROUND(d)), CONCAT(ROUND(tm)), CONCAT(ROUND(d, -1)), CONCAT(ROUND(tm, 1)), " +
		"CONCAT(ROUND(d + 0)), CONCAT(ROUND(CAST('2024-02-29 13:45:10.5' AS DATETIME(1)))) FROM rtt ORDER BY d"
	want := "20240229134510,100000,20240229134510,100000.5,20240229134511,20240229134510 " +
		"20240229134512,-100002,20240229134510,-100001.5,20240229134512,20240229134510"
	if got := queryRowsText(t, db, ctx, q); got != want {
		t.Errorf("got  %q\nwant %q", got, want)
	}
}
