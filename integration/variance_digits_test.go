package integration

import "testing"

// TestVarianceMatchesMySQLDigits pins VARIANCE/STDDEV computed with
// MySQL's recurrence, so results print MySQL 8.4's digits: a two-pass sum
// of squares gave 88.8888888888889 where MySQL gives 88.88888888888891.
func TestVarianceMatchesMySQLDigits(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE v (id INT PRIMARY KEY, g INT, x DOUBLE)")
	mustExec(t, db, ctx, "INSERT INTO v VALUES (1, 1, 100), (2, 1, 80), (3, 1, 80), (4, 2, 1.5), (5, 2, 2.25), (6, 2, 7), (7, 2, 7), (8, 2, 10.125)")
	for _, c := range []struct{ sql, want string }{
		{"SELECT VARIANCE(x), STDDEV_POP(x) FROM v WHERE g = 1", "88.88888888888891|9.428090415820636"},
		{"SELECT VARIANCE(x), STDDEV_SAMP(x), VAR_SAMP(x), STD(x) FROM v WHERE g = 2", "10.485|3.6202555158441507|13.10625|3.2380549717384355"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %s, want %s", c.sql, got, c.want)
		}
	}
}
