package integration

import "testing"

// Small MySQL 8.4 function results found by the expression differential:
// RADIANS/DEGREES multiply by M_PI/180 and 180/M_PI computed in double,
// FALSE is the zero date for DAY/MONTH, a TIME text needs a digits-only
// fraction ('-3.5e1' is no TIME), MICROSECOND of no time is NULL, and
// TIME() rounds more than six fractional digits.
func TestTimeAndUnitFunctionEdges(t *testing.T) {
	db, ctx := p2db(t)
	for _, c := range []struct{ sql, want string }{
		{"SELECT RADIANS(3.14159) = 0.05483108924772866, DEGREES(0.05483108924772866) = 3.14159", "true|true"},
		{"SELECT DAY(FALSE), MONTH(FALSE)", "0|0"},
		{"SELECT MINUTE('-3.5e1'), TIME_TO_SEC('-3.5e1'), MICROSECOND('abc'), MICROSECOND('12'), MICROSECOND('10:00:00.25')", "NULL|NULL|NULL|0|250000"},
		{"SELECT TIME('10:00:00.123456789'), TIME('10:00:00.9999996'), TIME('-10:00:00.1234567'), TIME('10:00:00.12')", "10:00:00.123457|10:00:01.000000|-10:00:00.123457|10:00:00.12"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Fatalf("%s: got %q, want %q", c.sql, got, c.want)
		}
	}
}
