package integration

import "testing"

// Results the differential regression sweep caught after the day's
// changes, as MySQL 8.4 gives them: BIGINT UNSIGNED times a DECIMAL
// literal is exact while a DOUBLE makes it DOUBLE, MICROSECOND of a time
// text reads its fraction, CAST of a TIME value to DATETIME/DATE is on
// today's date, and FROM_UNIXTIME/UNIX_TIMESTAMP keep the decimals of
// their argument.
func TestRegressSweepFixes(t *testing.T) {
	db, ctx := p2db(t)
	mustExec(t, db, ctx, "CREATE TABLE d (id INT PRIMARY KEY, dt DATETIME(3), t TIME)")
	mustExec(t, db, ctx, "INSERT INTO d VALUES (1, '2023-12-31 00:00:00', '10:30:00'), (2, '2000-01-01 12:00:00.5', '-01:00:00')")
	for _, c := range []struct{ sql, want string }{
		{"SELECT 18446744073709551615 * 1.0, 1e3 - 18446744073709551615 < 0, 18446744073709551615 - 1", "18446744073709551615.0|true|18446744073709551614"},
		{"SELECT MICROSECOND('10:11:12.000500'), MICROSECOND('2024-01-01 10:11:12.25')", "500|250000"},
		{"SELECT CAST(t AS DATETIME) = TIMESTAMP(CURDATE(), t), CAST(t AS DATE) IS NOT NULL FROM d ORDER BY id", "true|true;true|true"},
		{"SELECT FROM_UNIXTIME(UNIX_TIMESTAMP(dt)) FROM d ORDER BY id", "2023-12-31 00:00:00.000;2000-01-01 12:00:00.500"},
		{"SELECT FROM_UNIXTIME(1703980800.000), FROM_UNIXTIME(946728000.5), FROM_UNIXTIME(1703980800)", "2023-12-31 00:00:00.000|2000-01-01 12:00:00.5|2023-12-31 00:00:00"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Fatalf("%s: got %q, want %q", c.sql, got, c.want)
		}
	}
}
