package engine

import (
	"context"
	"strings"
	"testing"
)

// UNIX_TIMESTAMP of a constant or a parameter is a DECIMAL of 11 integer
// digits and the fraction it is written with (six for text that is no
// date-time and for a parameter, a number's own decimals, a CAST's
// precision), or a BIGINT without one, as MySQL types it; they were
// DOUBLEs, which binary results printed as 1.7040672005e+09.
func TestUnixTimestampConstantScale(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	rows, err := db.Query(context.Background(), "SELECT UNIX_TIMESTAMP('2024-01-01 00:00:00.5'), "+
		"UNIX_TIMESTAMP('2024-01-01 00:00:00.123456789'), UNIX_TIMESTAMP('x'), UNIX_TIMESTAMP('2024-01-01'), "+
		"UNIX_TIMESTAMP(20240101000000.25), UNIX_TIMESTAMP(CAST('2024-01-01 00:00:00.25' AS DATETIME(1)))")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	got := strings.Join(rows.ColumnTypeHints(), "|")
	if want := "DECIMAL(12,1)|DECIMAL(17,6)|DECIMAL(17,6)|BIGINT|DECIMAL(13,2)|DECIMAL(12,1)"; got != want {
		t.Errorf("hints %s, want %s", got, want)
	}
	// A parameter: six decimals, MySQL's DECIMAL(17,6).
	prm, err := db.Query(context.Background(), "SELECT UNIX_TIMESTAMP(?)", "2024-01-01 00:00:00.5")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = prm.Close() }()
	if got := strings.Join(prm.ColumnTypeHints(), "|"); got != "DECIMAL(17,6)" {
		t.Errorf("UNIX_TIMESTAMP(?) hint %s, want DECIMAL(17,6)", got)
	}
}
