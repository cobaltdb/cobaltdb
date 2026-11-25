package integration

import "testing"

// FIELD compares as DOUBLE when a number takes part, and a hex or bit
// literal is then its number, as in MySQL 8.4: FIELD(65, 0x41) is 1 and
// FIELD(0, 0x616263) is 0 (the literal was read as the text 'abc', 0).
func TestFieldHexLiteralsAsNumbers(t *testing.T) {
	db, ctx := p2db(t)
	got := rowsToStr(t, db, ctx, "SELECT FIELD(0, 0x616263), FIELD(65, 0x41), FIELD('A', 0x41), FIELD(0x41, 65), FIELD(1, 0x01, 2), FIELD(b'1', 1), FIELD(0, 'abc')")
	if want := "0|1|1|1|1|1|1"; got != want {
		t.Errorf("FIELD = %q, want %q", got, want)
	}
}
