package integration

import "testing"

// SEC_TO_TIME reads text by its leading number with six fractional
// digits (SEC_TO_TIME('12x') was NULL), and FORMAT takes negative
// decimals as 0 for text too (FORMAT('2024', -1) was 2,020), as in MySQL.
func TestSecToTimeAndFormatOfText(t *testing.T) {
	db, ctx := p2db(t)
	for _, c := range []struct{ sql, want string }{
		{"SELECT SEC_TO_TIME('12x'), SEC_TO_TIME(''), SEC_TO_TIME('90.5'), SEC_TO_TIME(90.5), SEC_TO_TIME(-3661), SEC_TO_TIME(3.14159)", "00:00:12.000000|00:00:00.000000|00:01:30.500000|00:01:30.5|-01:01:01|00:00:03.14159"},
		{"SELECT FORMAT('2024', -1), FORMAT('12345.6', -2), FORMAT(12345.6, -2), FORMAT(1234.5e0, -3)", "2,024|12,346|12,346|1,234"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Fatalf("%s: got %q, want %q", c.sql, got, c.want)
		}
	}
}
