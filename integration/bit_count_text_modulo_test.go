package integration

import "testing"

// Bit operations read text past BIGINT up to 18446744073709551615 and
// BIT_COUNT reads its argument as they do (BIT_COUNT(18446744073709551615)
// was 1), and % with a text operand is DOUBLE fmod, as in MySQL 8.4.
func TestBitCountTextBitsAndTextModulo(t *testing.T) {
	db, ctx := p2db(t)
	for _, c := range []struct{ sql, want string }{
		{"SELECT BIT_COUNT(18446744073709551615), BIT_COUNT(-1), BIT_COUNT('18446744073709551615'), BIT_COUNT(2.5), BIT_COUNT(2.5e0), BIT_COUNT('abc')", "64|64|64|2|1|0"},
		{"SELECT '18446744073709551615' | 0, '99999999999999999999' | 0, '-5' | 0, ' 12 ' | 1", "18446744073709551615|18446744073709551615|18446744073709551611|13"},
		{"SELECT ' 5 ' % 3.14159, MOD(' 5 ', 3.14159), 7.5 % '2', 10.99 % 1, 7 % 3", "1.8584100000000001|1.8584100000000001|1.5|0.99|1"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Fatalf("%s: got %q, want %q", c.sql, got, c.want)
		}
	}
}
