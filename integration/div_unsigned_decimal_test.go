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

// SEC_TO_TIME of a DECIMAL past BIGINT is clamped to 838:59:59 with the
// argument's scale (838:59:59.0), as in MySQL 8.4; the scale was lost.
func TestSecToTimeBigDecimalKeepsScale(t *testing.T) {
	db, ctx := p2db(t)
	want := "838:59:59.0|838:59:59.00|838:59:59.0"
	got := rowsToStr(t, db, ctx, "SELECT SEC_TO_TIME(IF(FALSE, 0.1, 18446744073709551615)), "+
		"SEC_TO_TIME(CAST(18446744073709551615 AS DECIMAL(25,2))), SEC_TO_TIME(IF(FALSE, 0.1, 9223372036854775808))")
	if got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}
