package integration

import "testing"

// FORMAT of a DOUBLE rounds half to even and prints the value's shortest
// digits padded with zeros, keeping the sign of a value rounded to zero
// from below; FORMAT of an exact value rounds half away from zero.
// CONV of an empty string is NULL. Expected values from MySQL 8.4.
func TestFormatDoubleAndConvEmpty(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	for _, tc := range []struct{ expr, want string }{
		{"FORMAT(2.5e0, 0)", "2"},
		{"FORMAT(3.5e0, 0)", "4"},
		{"FORMAT(0.125e0, 2)", "0.12"},
		{"FORMAT('2.5', 0)", "2"},
		{"FORMAT(2.5, 0)", "3"},
		{"FORMAT(1.5e30, 2)", "1,500,000,000,000,000,000,000,000,000,000.00"},
		{"FORMAT(1e20, 3)", "99,999,999,999,999,980,000.000"},
		{"FORMAT(1234567890123456789e0, 0)", "1,234,567,890,123,456,800"},
		{"FORMAT(0.1e0 + 0.2e0, 20)", "0.30000000000000004000"},
		{"LENGTH(FORMAT(1e308, 2))", "414"},
		{"FORMAT(-0.4e0, 0)", "-0"},
		{"FORMAT(-0.001e0, 2)", "-0.00"},
		{"FORMAT(-0.4, 0)", "0"},
		{"FORMAT(-0.0, 1)", "0.0"},
		{"FORMAT(-0.4e0, 0, 'de_DE')", "-0"},
		{"CONV('', 10, 2)", "NULL"},
		{"CONV(' ', 10, 2)", "0"},
	} {
		if got := rowsToStr(t, db, ctx, "SELECT "+tc.expr); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.expr, got, tc.want)
		}
	}
}
