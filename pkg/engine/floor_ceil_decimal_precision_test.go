package engine

import (
	"strings"
	"testing"
)

// FLOOR/CEIL returning a BIGINT count BIGINT's digits in DECIMAL
// arithmetic, as MySQL 8.4 types them: c - CEIL(0.5) is DECIMAL(23,2)
// for a DECIMAL(10,2) c, and CEIL of a DECIMAL(32,12) (a DECIMAL(21,0))
// its own.
func TestFloorCeilDecimalPrecision(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE fc (c DECIMAL(10,2), a DECIMAL(32,12), n INT)")
	rows, err := db.Query(ctx, "SELECT c - CEIL(0.5), c - FLOOR(c), c - CEIL(a), CEIL(c) / 2, c - CEIL(n) FROM fc")
	if err != nil {
		t.Fatal(err)
	}
	hints := strings.Join(rows.ColumnTypeHints(), "|")
	_ = rows.Close()
	if want := "DECIMAL(23,2)|DECIMAL(23,2)|DECIMAL(24,2)|DECIMAL(24,4)|DECIMAL(23,2)"; hints != want {
		t.Errorf("hints\n got  %s\n want %s", hints, want)
	}
	// A decimal literal's written integer zero is a digit: 0.5 is
	// DECIMAL(2,1), .5 DECIMAL(1,1).
	execAll(t, db, ctx, "CREATE TABLE fcl AS SELECT 0.5 a, .5 b, 0.5 * 0.5 c, 0.000000000001 d")
	got := queryRowsText(t, db, ctx, "SELECT COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'fcl' ORDER BY ORDINAL_POSITION")
	if want := "decimal(2,1) decimal(1,1) decimal(4,2) decimal(13,12)"; got != want {
		t.Errorf("literal CTAS columns %q, want %q", got, want)
	}
}
