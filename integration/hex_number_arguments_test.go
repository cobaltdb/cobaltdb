package integration

import "testing"

// Hex and bit literals passed to number parameters are their numbers, as
// in MySQL 8.4: lengths and counts (REPEAT, LPAD, MID, LEFT, SPACE, ELT),
// date parts (MAKEDATE, MAKETIME, WEEK's mode, FROM_DAYS), INTERVAL
// amounts, TRUNCATE's digits, and CONV/BIN/OCT, which read the literal's
// value whatever the from_base. Their bytes were read as text, so most
// gave 0, ” or NULL.
func TestHexLiteralNumberArguments(t *testing.T) {
	db, ctx := p2db(t)
	cases := []struct{ sql, want string }{
		{"SELECT REPEAT('x', 0x03), LPAD('a', 0x03, '-'), MID('abcdef', 0x02, 0x02), LEFT('abc', 0x02), " +
			"ELT(0x01, 'a', 'b'), INSERT('abc', 0x02, 0x01, 'Z'), SUBSTRING_INDEX('a.b.c', '.', 0x02)",
			"xxx|--a|bc|ab|a|aZc|a.b"},
		{"SELECT MAKEDATE(0x07e8, 0x01), MAKETIME(0x01, 0x02, 0x03), WEEK('2024-01-07', 0x01), " +
			"FROM_DAYS(0x0b3c3b), DATE_ADD('2024-01-01', INTERVAL 0x02 DAY), TRUNCATE(1.555, 0x01)",
			"2024-01-01|01:02:03|1|2015-12-18|2024-01-03|1.5"},
		{"SELECT BIN(0x41), OCT(0x41), CONV(0x41, 16, 10), CONV(b'1000001', 10, 16), BIN(0x0102030405060708090a), " +
			"BIN(0x8000000000000000)",
			"1000001|101|65|41|0|1000000000000000000000000000000000000000000000000000000000000000"},
		{"SELECT EXPORT_SET(0x05, 'Y', 'N', ',', 0x04), CONV(b'', 10, 2)", "Y,N,Y,N|NULL"},
	}
	for _, c := range cases {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %q, want %q", c.sql, got, c.want)
		}
	}
}

// A fractional number below one, or a zero-day date number with a
// fraction, is the zero date to DAY, MONTH and YEAR (DAY(0.1) is 0, as
// DAY(0) is; it was NULL).
func TestFractionalZeroDateNumbers(t *testing.T) {
	db, ctx := p2db(t)
	if got, want := rowsToStr(t, db, ctx, "SELECT DAY(0.1), YEAR(0.5), MONTH(0.9), DAY(20240100.5), DAY(-0.5), DAY(1.5)"),
		"0|0|0|0|NULL|NULL"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}
