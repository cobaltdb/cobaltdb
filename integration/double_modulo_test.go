package integration

import "testing"

// % and MOD with a DOUBLE operand are fmod, as in MySQL 8.4:
// 3.14159 % 1e0 is 0.14158999999999988 (the DECIMAL remainder 0.14159
// was taken), while DECIMAL operands stay exact.
func TestDoubleModulo(t *testing.T) {
	db, ctx := p2db(t)
	got := rowsToStr(t, db, ctx, "SELECT 3.14159 % 1e0, MOD(3.14159, POW(2, 0)), MOD(1e0, 0.3), MOD(7, 0e0), 7.5 % 2")
	if want := "0.14158999999999988|0.14158999999999988|0.10000000000000003|NULL|1.5"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}
