package integration

import "testing"

// DIV of a BIGINT UNSIGNED value by a DECIMAL is exact
// (18446744073709551615 DIV 1.0000 is 18446744073709551615; it overflowed
// through a float64 with 1690), and SEC_TO_TIME reads a hex literal as its
// number (SEC_TO_TIME(0x41) is 00:01:05), as in MySQL 8.4.
func TestDivUnsignedByDecimalAndSecToTimeHex(t *testing.T) {
	db, ctx := p2db(t)
	want := "18446744073709551615|7378697629483820646|3|-3|00:01:05"
	got := rowsToStr(t, db, ctx, "SELECT 18446744073709551615 DIV 1.0000, 18446744073709551615 DIV 2.5, 7.5 DIV 2, -7 DIV 2.0, SEC_TO_TIME(0x41)")
	if got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}
