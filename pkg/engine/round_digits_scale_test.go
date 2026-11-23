package engine

import (
	"context"
	"strings"
	"testing"
)

// ROUND/TRUNCATE with a fractional or text digits argument take the
// scale MySQL's val_int reads (ROUND(1.2345, '2.9') is 1.23, not 1.2300).
func TestRoundDigitsArgumentScale(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	rows, err := db.Query(context.Background(), "SELECT TRUNCATE(1.255, 1.5), ROUND(1.2345, '2.9'), ROUND(1.2345, 2)")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	if got, want := strings.Join(rows.ColumnTypeHints(), "|"), "DECIMAL(4,2)|DECIMAL(5,2)|DECIMAL(4,2)"; got != want {
		t.Errorf("hints %s, want %s", got, want)
	}
}
