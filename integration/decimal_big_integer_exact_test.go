package integration

import "testing"

// + - * of a DECIMAL and an integer (or DECIMAL) past 2^53 are exact, as
// in MySQL 8.4: 2.5 * 9007199254740993 is 22517998136852482.5 and a
// BIGINT column minus a DECIMAL(10,2) one keeps its cents. They went
// through a float64 and lost their last digits.
func TestDecimalArithmeticPastFloatPrecision(t *testing.T) {
	db, ctx := p2db(t)
	mustExec(t, db, ctx, "CREATE TABLE bd (b BIGINT, d DECIMAL(10,2), u BIGINT UNSIGNED)")
	mustExec(t, db, ctx, "INSERT INTO bd VALUES (9007199254740993, 1.50, 18446744073709551615)")
	for _, c := range []struct{ sql, want string }{
		{"SELECT 2.5 * 9007199254740993", "22517998136852482.5"},
		{"SELECT 9007199254740993 + 0.5", "9007199254740993.5"},
		{"SELECT 9007199254740993 - 0.25", "9007199254740992.75"},
		{"SELECT 1.5 * -9223372036854775808", "-13835058055282163712.0"},
		{"SELECT b * d, b + d, b - d, u - 0.5 FROM bd", "13510798882111489.50|9007199254740994.50|9007199254740991.50|18446744073709551614.5"},
		{"SELECT SUM(b * d) = 13510798882111489.5 FROM bd", "true"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %q, want %q", c.sql, got, c.want)
		}
	}
}
