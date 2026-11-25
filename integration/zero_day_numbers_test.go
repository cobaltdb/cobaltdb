package integration

import "testing"

// A whole DOUBLE is a date number like an integer (DAY(1e3) is DAY(1000),
// the zero-day date 2000-10-00), and a zero-day date with a month has a
// month name and a last day, as in MySQL 8.4; DATE() of a number naming a
// zero-day date stays NULL.
func TestZeroDayDateNumbers(t *testing.T) {
	db, ctx := p2db(t)
	for _, c := range []struct{ sql, want string }{
		{"SELECT DAY(1000.0), MONTH(1e3), DATE_FORMAT(1e3, '%Y-%m-%d'), DAY(0.0)", "0|10|2000-10-00|0"},
		{"SELECT MONTHNAME(1000), MONTHNAME('2024-02-00'), MONTHNAME('2024-00-05')", "October|February|NULL"},
		{"SELECT LAST_DAY(1e3), LAST_DAY('2024-02-00'), LAST_DAY(20240200), LAST_DAY('0000-00-00')", "2000-10-31|2024-02-29|2024-02-29|NULL"},
		{"SELECT DATE(1e3), DATE(0.0), DATE(FALSE)", "NULL|NULL|NULL"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Fatalf("%s: got %q, want %q", c.sql, got, c.want)
		}
	}
}
