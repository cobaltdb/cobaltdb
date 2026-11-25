package integration

import "testing"

// MOD() reads text by its leading number like the % operator (MOD('abc',
// 2) is 0; it was an error), and arithmetic of a DOUBLE with a BIGINT
// UNSIGNED value is a DOUBLE (1e3 - 18446744073709551615 is
// -1.8446744073709552e19; it was 1690), as in MySQL 8.4.
func TestModOfTextAndUnsignedWithDouble(t *testing.T) {
	db, ctx := p2db(t)
	for _, c := range []struct{ sql, want string }{
		{"SELECT MOD('10', 3), MOD('2024-02-29', 7), MOD('abc', 2), MOD(10.5, '3'), MOD('7x', 4)", "1|1|0|1.5|3"},
		{"SELECT 1e3 - 18446744073709551615 < 0, 18446744073709551615 + 1e0 > 1e19", "true|true"},
		{"SELECT 18446744073709551615 - 1, 18446744073709551614 + 1", "18446744073709551614|18446744073709551615"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Fatalf("%s: got %q, want %q", c.sql, got, c.want)
		}
	}
	if _, err := db.Query(ctx, "SELECT 18446744073709551615 + 1"); err == nil {
		t.Fatal("integer overflow past BIGINT UNSIGNED must stay 1690")
	}
}
