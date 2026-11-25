package integration

import "testing"

// A TIME value plus an interval with date parts is the DATETIME on the
// statement's day plus it, as in MySQL 8.4: time_col + INTERVAL 1 DAY is
// tomorrow at that time (it was NULL); time-only intervals keep a TIME.
func TestTimePlusDateInterval(t *testing.T) {
	db, ctx := p2db(t)
	mustExec(t, db, ctx, "CREATE TABLE ttm (t TIME)")
	mustExec(t, db, ctx, "INSERT INTO ttm VALUES ('10:30:15')")
	for _, c := range []struct{ sql, want string }{
		{"SELECT t + INTERVAL 1 DAY = CONCAT(CURDATE() + INTERVAL 1 DAY, ' 10:30:15'), (INTERVAL 1 DAY + t) = CONCAT(CURDATE() + INTERVAL 1 DAY, ' 10:30:15') FROM ttm", "true|true"},
		{"SELECT DATE_ADD(t, INTERVAL 1 MONTH) = CONCAT(CURDATE() + INTERVAL 1 MONTH, ' 10:30:15'), ADDDATE(t, 1) = CONCAT(CURDATE() + INTERVAL 1 DAY, ' 10:30:15') FROM ttm", "true|true"},
		{"SELECT DATE_SUB(t, INTERVAL '1 2' DAY_HOUR) = CONCAT(CURDATE() - INTERVAL 1 DAY, ' 08:30:15') FROM ttm", "true"},
		{"SELECT DATE_ADD(t, INTERVAL 1 HOUR), t - INTERVAL 30 MINUTE, '10:30:15' + INTERVAL 1 DAY FROM ttm", "11:30:15|10:00:15|NULL"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %q, want %q", c.sql, got, c.want)
		}
	}
}
