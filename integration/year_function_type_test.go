package integration

import (
	"strings"
	"testing"
)

// YEAR(d) is an integer function like MONTH(d): AVG of it is a DECIMAL
// with four decimals (it was a DOUBLE, 2007.6666666666667 where MySQL
// prints 2007.6667), and CREATE TABLE ... SELECT makes a YEAR(d) item a
// YEAR column, as MySQL 8.4 does (it was bigint).
func TestYearFunctionResultType(t *testing.T) {
	db, ctx := p2db(t)
	for _, s := range []string{
		"CREATE TABLE yd (d DATE)",
		"INSERT INTO yd VALUES ('2024-01-01'), ('1999-12-31'), ('2000-02-02')",
		"CREATE TABLE yc AS SELECT YEAR(d) AS y, MONTH(d) AS m, YEAR(d) + 1 AS y1 FROM yd",
		"CREATE TABLE ya AS SELECT AVG(YEAR(d)) AS a FROM yd",
	} {
		mustExec(t, db, ctx, s)
	}
	got := rowsToStr(t, db, ctx, "SHOW CREATE TABLE yc") + rowsToStr(t, db, ctx, "SHOW CREATE TABLE ya")
	for _, want := range []string{"`y` year DEFAULT NULL", "`m` int DEFAULT NULL", "`a` decimal(65,4) DEFAULT NULL"} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in:\n%s", want, got)
		}
	}
	if got, want := rowsToStr(t, db, ctx, "SELECT a FROM ya"), "2007.6667"; got != want {
		t.Errorf("AVG(YEAR(d)) = %q, want %q", got, want)
	}
}
