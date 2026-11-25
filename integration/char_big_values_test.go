package integration

import "testing"

// CHAR() writes the low 32 bits of each value, as MySQL 8.4 does: values
// past BIGINT were 0x00 (CHAR(18446744073709551615) is 0xFFFFFFFF).
func TestCharOfBigValues(t *testing.T) {
	db, ctx := p2db(t)
	want := "FFFFFFFF|FFFFFFFF|FFFFFFFF|0100|00|FFFFFF00|42"
	if got := rowsToStr(t, db, ctx, "SELECT HEX(CHAR(-1)), HEX(CHAR(9223372036854775807)), HEX(CHAR(18446744073709551615)), HEX(CHAR(256)), HEX(CHAR(4294967296)), HEX(CHAR(-256)), HEX(CHAR(65.5))"); got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}
