package integration

import (
	"strings"
	"testing"
)

// Shapes from MySQL's mysql-test/t/func_time and type_decimal; expected
// values are MySQL 8.4's.
func TestMySQLTestSuiteTemporalAndDecimal(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"compound intervals", `SELECT DATE_ADD('1997-12-31 23:59:59', INTERVAL '1:1' MINUTE_SECOND), DATE_ADD('1997-12-31 23:59:59', INTERVAL '1 1' YEAR_MONTH), DATE_SUB('1998-01-01 00:00:00', INTERVAL '1 1:1:1' DAY_SECOND), DATE_ADD('1998-01-30', INTERVAL '2:1' YEAR_MONTH)`, "1998-01-01 00:01:00|1999-01-31 23:59:59|1997-12-30 22:58:59|2000-02-29"},
		{"compound negative and short", `SELECT DATE_ADD('1997-12-31 23:59:59', INTERVAL '-10000:1' HOUR_MINUTE), DATE_ADD('1997-12-31 23:59:59', INTERVAL '10000:99:99' HOUR_SECOND), DATE_ADD('2024-01-01', INTERVAL '1:30' HOUR_MINUTE), DATE_ADD('2024-01-01', INTERVAL '1:2:3:4' HOUR_MINUTE)`, "1996-11-10 07:58:59|1999-02-21 17:40:38|2024-01-01 01:30:00|NULL"},
		{"microseconds", `SELECT DATE_ADD('1992-12-31 23:59:59.000002', INTERVAL '1.999999' SECOND_MICROSECOND), DATE_ADD('2024-01-01', INTERVAL '1.5' SECOND_MICROSECOND)`, "1993-01-01 00:00:01.000001|2024-01-01 00:00:01.500000"},
		{"out of range", `SELECT DATE_ADD('1997-12-31 23:59:59', INTERVAL 100000 MONTH), DATE_ADD('9999-12-31 23:59:59', INTERVAL 1 SECOND), FROM_UNIXTIME(-1), UNIX_TIMESTAMP('1969-12-01 19:00:01')`, "NULL|NULL|NULL|0"},
		{"relaxed dates", `SELECT YEAR('98-02-03'), MONTH('69/12/31'), CAST('2006.1.1' AS DATE), CAST('2024-02-30' AS DATE)`, "1998|12|2006-01-01|NULL"},
		{"round scale", "SELECT ROUND(1.5, 3), ROUND(1.2345, 2), ROUND(1.234, -1)", "1.5|1.23|0"},
	})
	mustExec(t, db, ctx, "CREATE TABLE r (b DECIMAL(10,4), c DECIMAL(8,6), d INT, e DECIMAL, n NUMERIC(5))")
	mustExec(t, db, ctx, "CREATE TABLE dt (d DATE)")
	mustExec(t, db, ctx, "INSERT INTO dt VALUES ('2006.1.1'), ('98-02-03')")
	if got := rowsToStr(t, db, ctx, "SELECT d FROM dt ORDER BY d"); got != "1998-02-03;2006-01-01" {
		t.Errorf("relaxed dates on write: %s", got)
	}
	show := rowsToStr(t, db, ctx, "SHOW CREATE TABLE r")
	for _, want := range []string{"`e` decimal(10,0)", "`n` decimal(5,0)"} {
		if !strings.Contains(show, want) {
			t.Errorf("SHOW CREATE TABLE lacks %q: %s", want, show)
		}
	}
	rows, err := db.Query(ctx, "SELECT ROUND(b, 2), ROUND(c, d), ROUND(b, 6) FROM r")
	if err != nil {
		t.Fatal(err)
	}
	hints := rows.ColumnTypeHints()
	_ = rows.Close()
	if len(hints) != 3 || !strings.HasSuffix(hints[0], ",2)") || !strings.HasSuffix(hints[1], ",6)") || !strings.HasSuffix(hints[2], ",4)") {
		t.Errorf("ROUND scales: %v", hints)
	}
}
