package integration

import "testing"

// Arithmetic with a text operand is DOUBLE in MySQL: past BIGINT it
// overflows into a double instead of failing with 1690; and fractional
// seconds given as numbers are rounded to microseconds, not truncated
// (ADDTIME('5', 3.14159) was 00:00:08.141589).
func TestTextArithmeticIsDouble(t *testing.T) {
	db, ctx := p2db(t)
	for _, c := range []struct{ sql, want string }{
		{"SELECT '2024-02-29' + 9223372036854775807 > 9e18, '9223372036854775807' + 1 > 9e18, '5' * 9223372036854775807 > 4e19", "true|true|true"},
		{"SELECT '18446744073709551615' - 1 > 1e19", "true"},
		{"SELECT ADDTIME(TIME '00:00:05', 3.14159), ADDTIME('10:00:00', 0.000001)", "00:00:08.14159|10:00:00.000001"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Fatalf("%s: got %q, want %q", c.sql, got, c.want)
		}
	}
	if _, err := db.Query(ctx, "SELECT 9223372036854775807 + 1"); err == nil {
		t.Fatal("integer overflow must stay 1690")
	}
}
