package integration

import (
	"context"
	"testing"
)

// TestBinOctAndEmptyRepeat pins MySQL 8.4's results: BIN and OCT read their
// argument as a 64-bit unsigned number (negative values in two's
// complement, strings by their leading number, the empty string NULL),
// and REPEAT of the empty string is empty for any count (past the size
// limit it was NULL). BIN(-1) was '-1' and BIN('12abc') NULL.
func TestBinOctAndEmptyRepeat(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	got := rowsToStr(t, db, context.Background(),
		"SELECT BIN(-1), OCT(-8), BIN('12abc'), BIN('bb'), BIN(1.9), BIN(''), BIN(' 5'), LENGTH(REPEAT('', 100000000000))")
	if want := "1111111111111111111111111111111111111111111111111111111111111111|1777777777777777777770|1100|0|1|NULL|101|0"; got != want {
		t.Fatalf("got %s, want %s", got, want)
	}
}
