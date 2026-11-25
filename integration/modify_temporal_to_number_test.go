package integration

import (
	"strings"
	"testing"
)

// ALTER TABLE MODIFY from DATE/DATETIME/TIMESTAMP/TIME to a numeric type
// converts each value to its number, as MySQL 8.4 does: '2024-03-04' is
// 20240304, '-10:20:30' is -102030. The text was read as a string and
// failed with 1265 (or kept the leading 2024).
func TestModifyTemporalToNumber(t *testing.T) {
	db, ctx := p2db(t)
	mustExec(t, db, ctx, `CREATE TABLE y2 (a DATE, b DATETIME, c TIME, d DATETIME(3), f TIME(2), g DATETIME, h TIMESTAMP NULL, j DATE, k TIME(3))`)
	mustExec(t, db, ctx, `INSERT INTO y2 VALUES ('2024-03-04', '2024-03-04 05:06:07', '-10:20:30', '2024-03-04 05:06:07.125', '01:02:03.5', '2024-03-04 05:06:07', '2024-03-04 05:06:07', '2024-03-04', '01:02:03.456')`)
	mustExec(t, db, ctx, `ALTER TABLE y2 MODIFY a INT, MODIFY b BIGINT, MODIFY c INT, MODIFY d DECIMAL(20,3), MODIFY f DOUBLE, MODIFY g DECIMAL(16,2), MODIFY h BIGINT UNSIGNED, MODIFY j BIT(32), MODIFY k INT`)
	want := "20240304|20240304050607|-102030|20240304050607.125|10203.5|20240304050607|20240304050607|134D7B0|10203"
	if got := rowsToStr(t, db, ctx, "SELECT a, b, c, d, f, g, h, HEX(j), k FROM y2"); got != want {
		t.Fatalf("got  %q\nwant %q", got, want)
	}
	mustExec(t, db, ctx, "CREATE TABLE y1 (id INT PRIMARY KEY, c0 DATETIME)")
	mustExec(t, db, ctx, "INSERT INTO y1 VALUES (1, '2024-03-04 05:06:07')")
	if _, err := db.Exec(ctx, "ALTER TABLE y1 MODIFY c0 SMALLINT UNSIGNED"); err == nil || !strings.Contains(strings.ToLower(err.Error()), "out of range") {
		t.Fatalf("MODIFY to SMALLINT: err = %v, want 1264", err)
	}
}
