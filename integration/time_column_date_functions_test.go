package integration

import "testing"

// Date functions read a TIME value as the date-time it is on the
// statement's day, as MySQL 8.4 does: DATE_FORMAT(time_col, '%H:%i') is
// '10:30' and DATE(time_col) today (they were NULL).
func TestTimeColumnInDateFunctions(t *testing.T) {
	db, ctx := p2db(t)
	mustExec(t, db, ctx, "CREATE TABLE ttm (t TIME)")
	mustExec(t, db, ctx, "INSERT INTO ttm VALUES ('10:30:15')")
	for _, c := range []struct{ sql, want string }{
		{"SELECT DATE_FORMAT(t, '%H:%i'), DATE_FORMAT(t, '%h:%i %p') FROM ttm", "10:30|10:30 AM"},
		{"SELECT DATE(t) = CURDATE(), YEAR(t) = YEAR(CURDATE()), DAYNAME(t) = DAYNAME(CURDATE()), DATEDIFF(t, CURDATE()) FROM ttm", "true|true|true|0"},
		{"SELECT TIMESTAMP(t) = CONCAT(CURDATE(), ' 10:30:15'), DATE_FORMAT(SEC_TO_TIME(3600), '%H:%i'), DATE_FORMAT('10:30:00', '%H') FROM ttm", "true|01:00|NULL"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %q, want %q", c.sql, got, c.want)
		}
	}
}
