package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestStrToDateMySQLRules pins STR_TO_DATE to MySQL 8.4's
// extract_date_time: input spaces are skipped and format spaces match
// nothing, other separators must match exactly, %Y of at most two digits
// maps the year, week formats (%X%V %W, %x%v, %U/%u with %Y) give a date,
// %h of 12 is midnight, %r needs seconds, %b takes abbreviations only,
// %f gives six fractional digits, and zero parts follow the session's
// sql_mode. Each case failed before (spaces broke 'May 1, 2013', any
// separator matched any other, week formats were NULL).
func TestStrToDateMySQLRules(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	for _, c := range []struct{ expr, want string }{
		{"STR_TO_DATE('May 1, 2013','%M %d,%Y')", "2013-05-01"},
		{"STR_TO_DATE('  2024 - 1 -  2','%Y-%m-%d')", "2024-01-02"},
		{"STR_TO_DATE('2024/01/02','%Y-%m-%d')", "NULL"},
		{"STR_TO_DATE('200442 Monday', '%X%V %W')", "2004-10-18"},
		{"STR_TO_DATE('2024-W05-3','%x-W%v-%w')", "2024-01-31"},
		{"STR_TO_DATE('2024 05 Wed','%Y %U %a')", "2024-02-07"},
		{"STR_TO_DATE('2024 05 Wed','%x %V %a')", "NULL"},
		{"STR_TO_DATE('24-1-2','%Y-%m-%d')", "2024-01-02"},
		{"STR_TO_DATE('12','%h')", "00:00:00"},
		{"STR_TO_DATE('0:10','%h:%i')", "NULL"},
		{"STR_TO_DATE('12:30 AM','%r')", "NULL"},
		{"STR_TO_DATE('02 JANUARY 2024','%d %b %Y')", "NULL"},
		{"STR_TO_DATE('Sep 3 2024','%M %e %Y')", "2024-09-03"},
		{"STR_TO_DATE('Ma 3 2024','%M %e %Y')", "NULL"},
		{"STR_TO_DATE('10:00:00.5','%T.%f')", "10:00:00.500000"},
		{"STR_TO_DATE('2024-01-02', '%Y-%m-%e %f')", "2024-01-02 00:00:00.000000"},
		{"STR_TO_DATE('2024 1 2 xyz','%Y %m %d')", "2024-01-02"},
		{"STR_TO_DATE('400 2024','%j %Y')", "2025-02-03"},
		{"STR_TO_DATE('2024-02-30','%Y-%m-%d')", "NULL"},
		{"STR_TO_DATE('2024-05','%Y-%m')", "NULL"},
	} {
		if got := rowsToStr(t, db, ctx, "SELECT "+c.expr); got != c.want {
			t.Errorf("%s = %s, want %s", c.expr, got, c.want)
		}
	}
	for _, c := range []struct{ mode, want string }{
		{"''", "2024-05-00|2000-00-00|0000-00-00"},
		{"'STRICT_TRANS_TABLES'", "2024-05-00|2000-00-00|0000-00-00"},
		{"'NO_ZERO_IN_DATE'", "NULL|NULL|0000-00-00"},
		{"'NO_ZERO_DATE'", "NULL|NULL|NULL"},
		{"DEFAULT", "NULL|NULL|NULL"},
	} {
		mustExec(t, db, ctx, "SET sql_mode = "+c.mode)
		q := "SELECT STR_TO_DATE('2024-05','%Y-%m'), STR_TO_DATE('0','%Y'), STR_TO_DATE('abc','abc')"
		if got := rowsToStr(t, db, ctx, q); got != c.want {
			t.Errorf("sql_mode %s: %s, want %s", c.mode, got, c.want)
		}
	}
}
