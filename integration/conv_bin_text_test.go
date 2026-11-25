package integration

import "testing"

// CONV, BIN and OCT read text as MySQL 8.4's my_strntoull/my_strntoll do:
// the leading integer without an exponent (BIN('1e2') is 1, it was
// 1100100), a leading '+', 64-bit limits (CONV('99999999999999999999',
// 10, 2) is 64 ones; it printed the number's 67 bits) and a signed
// from_base clamped to BIGINT.
func TestConvBinOctText(t *testing.T) {
	db, ctx := p2db(t)
	for _, c := range []struct{ sql, want string }{
		{"SELECT BIN('1e2'), OCT('1e2'), BIN('+7'), CONV('+7', 10, 2), BIN('-'), CONV('-', 10, 2)", "1|1|111|111|0|0"},
		{"SELECT CONV('99999999999999999999', 10, 2) = REPEAT('1', 64), CONV('99999999999999999999', -10, -10)", "true|9223372036854775807"},
		{"SELECT CONV('-10', 10, -10), CONV('-10', -10, 10), CONV('ffffffffffffffff', 16, -10)", "-10|18446744073709551606|-1"},
		{"SELECT BIN('-3.5e1') = CONCAT(REPEAT('1', 62), '01')", "true"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %q, want %q", c.sql, got, c.want)
		}
	}
}
