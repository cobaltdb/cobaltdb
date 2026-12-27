package integration

import "testing"

// BIGINT UNSIGNED values past BIGINT are true in logical operators
// (18446744073709551615 AND 1 was 0), and a time alone is no date: DATE,
// DAY, YEAR, DAYNAME, CAST AS DATETIME and date arithmetic of '10:30:00'
// are NULL in MySQL 8.4 (they read 0000-01-01), while the TIME functions
// keep reading it.
func TestUnsignedTruthAndTimeOnlyDates(t *testing.T) {
	db, ctx := p2db(t)
	for _, c := range []struct{ sql, want string }{
		{"SELECT 18446744073709551615 AND 1, NOT 18446744073709551615, 18446744073709551615 XOR 1, CAST(-1 AS UNSIGNED) IS TRUE", "true|false|false|true"},
		{"SELECT IF(18446744073709551615, 'y', 'n'), MINUTE(-9223372036854775808)", "y|NULL"},
		{"SELECT DATE('10:30:00'), DAY('10:30:00'), YEAR('10:30:00'), DAYNAME('12:00:00'), CAST('10:30:00' AS DATETIME), '10:30:00' + INTERVAL 1 DAY", "NULL|NULL|NULL|NULL|NULL|NULL"},
		{"SELECT TIME_FORMAT('10:30:00', '%H:%i'), HOUR('10:30:00'), TIME_TO_SEC('10:30:00'), TIMEDIFF('10:30:00', '09:00:00'), MICROSECOND('10:30:00.5')", "10:30|10|37800|01:30:00|500000"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Fatalf("%s: got %q, want %q", c.sql, got, c.want)
		}
	}
}
