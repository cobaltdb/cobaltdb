package engine

import (
	"strings"
	"testing"
)

// ROUND/TRUNCATE of an integer count BIGINT's digits in DECIMAL
// arithmetic, as MySQL 8.4 types them: (a - 3) + ROUND(3, 3) of a
// DECIMAL(32,12) a is DECIMAL(34,12), not the DECIMAL(65,12) of an
// unknown precision.
func TestRoundIntegerDecimalPrecision(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE rip (a DECIMAL(32,12), n INT)")
	rows, err := db.Query(ctx, "SELECT (a - 3) + ROUND(3, 3), a + TRUNCATE(n, 2) FROM rip")
	if err != nil {
		t.Fatal(err)
	}
	got := strings.Join(rows.ColumnTypeHints(), ",")
	_ = rows.Close()
	if got != "DECIMAL(34,12),DECIMAL(33,12)" {
		t.Errorf("types: %s", got)
	}
}
