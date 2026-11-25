package integration

import "testing"

// Bit operator and comparison results are integers in DECIMAL arithmetic,
// as in MySQL 8.4: (5 & 7) / 1 is the DECIMAL 5.0000, so adding
// 18446744073709551615 is no BIGINT UNSIGNED overflow (it was 1690), and
// string contexts show the DECIMAL scale.
func TestBitOperatorResultsInDecimalArithmetic(t *testing.T) {
	db, ctx := p2db(t)
	for _, c := range []struct{ sql, want string }{
		{"SELECT (5 & 7) / 1 + 18446744073709551615", "18446744073709551620.0000"},
		{"SELECT ('2024x' & 18446744073709551615) / 1 + 18446744073709551615", "18446744073709553639.0000"},
		{"SELECT CONCAT((5 & 7) / 2), CONCAT((5 | 0) * 1.5), CONCAT((1 < 2) / 3)", "2.5000|7.5|0.3333"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %q, want %q", c.sql, got, c.want)
		}
	}
}
