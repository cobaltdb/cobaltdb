package integration

import "testing"

// PI()'s 6 decimals reach string contexts (CONCAT(PI() * 2) is
// '6.283185'), and FORMAT rounds exactly on the value's decimal digits
// (FORMAT(1.5, 30) has no binary noise). Values from MySQL 8.4.
func TestPIAndFormatText(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	for _, tc := range []struct{ expr, want string }{
		{"CONCAT(PI() * 2)", "6.283185"},
		{"CONCAT(PI())", "3.141593"},
		{"CONCAT(PI() * 2e0)", "6.283185307179586"},
		{"FORMAT(1.5, 30)", "1.500000000000000000000000000000"},
		{"FORMAT(123456.785, 2)", "123,456.79"},
		{"FORMAT(1.005, 2)", "1.01"},
		{"FORMAT(2.5e0, 0)", "2"},
	} {
		if got := rowsToStr(t, db, ctx, "SELECT "+tc.expr); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.expr, got, tc.want)
		}
	}
}
