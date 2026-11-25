package integration

import "testing"

// A date number with a fraction is read as MySQL's number_to_datetime
// does: the integer part is the date number and the fraction the
// microseconds of a YYYYMMDDhhmmss one (YEAR(20240101.5) was NULL and
// CAST(20240101123045.5 AS DATETIME(1)) lost its .5), and ADDTIME/SUBTIME
// read a number past TIME's range as a date-time (ADDTIME(20240101123045,
// '1') was the TIME 12:30:46). Results are MySQL 8.4's.
func TestFractionalDateNumbers(t *testing.T) {
	db, ctx := p2db(t)
	for _, c := range []struct{ sql, want string }{
		{"SELECT YEAR(20240101.5), DATE(20240101123045.5), DAYNAME(20240101.9), TO_DAYS(20240101.5)", "2024|2024-01-01|Monday|739251"},
		{"SELECT DATE_ADD(20240101.5, INTERVAL 1 DAY), LAST_DAY(20240101.5), DATEDIFF(20240102.5, 20240101)", "2024-01-02|2024-01-31|1"},
		{"SELECT DATE_FORMAT(20240101123045.25, '%Y %f'), DATE('20240101.5')", "2024 250000|2024-01-01"},
		{"SELECT TIMESTAMP(20240101123045.123), TIMESTAMP(20240101123045.1234567), TIMESTAMP(20240101.5)", "2024-01-01 12:30:45.123|2024-01-01 12:30:45.123457|2024-01-01 00:00:00.0"},
		{"SELECT CAST(20240101123045.5 AS DATETIME(1)), CAST(20240101123045.56 AS DATETIME(1)), CAST(20240101.5 AS DATE)", "2024-01-01 12:30:45.5|2024-01-01 12:30:45.6|2024-01-01"},
		{"SELECT ADDTIME(20240101123045, '1'), ADDTIME(240101123045, '1'), SUBTIME(20240101123045, '1:00:00')", "2024-01-01 12:30:46|2024-01-01 12:30:46|2024-01-01 11:30:45"},
		{"SELECT ADDTIME(20240101123045.5, '1'), ADDTIME(123045, '1'), ADDTIME(99991231235959, '1')", "2024-01-01 12:30:46.500000|12:30:46|NULL"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %q, want %q", c.sql, got, c.want)
		}
	}
}
