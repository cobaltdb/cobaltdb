package integration

import "testing"

// From the expression differential against MySQL 8.4: a BIGINT UNSIGNED
// value modulo a DECIMAL is exact (18446744073709551615 % -0.75 is 0, it
// was 0.25), TIMEDIFF reads a time before junk like the other TIME
// functions, and SEC_TO_TIME of a DOUBLE has six fractional digits.
func TestUnsignedModuloAndTimeDiffPrefix(t *testing.T) {
	db, ctx := p2db(t)
	for _, c := range []struct{ sql, want string }{
		{"SELECT 18446744073709551615 % -0.75 = 0, 18446744073709551615 % 0.7 = 0.3, 18446744073709551615 % 10", "true|true|5"},
		{"SELECT TIMEDIFF('10:30:00', '12x'), TIMEDIFF('10:00:00.50', '01:00:00')", "10:29:48|09:00:00.50"},
		{"SELECT SEC_TO_TIME(1e3), SEC_TO_TIME(1000), SEC_TO_TIME(1.5)", "00:16:40.000000|00:16:40|00:00:01.5"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Fatalf("%s: got %q, want %q", c.sql, got, c.want)
		}
	}
}
