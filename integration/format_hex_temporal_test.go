package integration

import "testing"

// FORMAT reads hex/bit literals and temporal values as numbers, as MySQL
// 8.4 does: FORMAT(0x616263, 0) is 6,382,179 (it was 0).
func TestFormatOfHexAndTemporals(t *testing.T) {
	db, ctx := p2db(t)
	want := "6,382,179|65.00|5.0|20,240,102|103,000|0.00"
	if got := rowsToStr(t, db, ctx, "SELECT FORMAT(0x616263, 0), FORMAT(x'41', 2), FORMAT(b'101', 1), FORMAT(DATE '2024-01-02', 0), FORMAT(TIME '10:30:00', 0), FORMAT('abc', 2)"); got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}
