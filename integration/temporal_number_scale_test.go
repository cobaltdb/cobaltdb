package integration

import (
	"context"
	"fmt"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestTemporalNumberScale pins the DECIMAL scale MySQL gives temporal and
// YEAR values in number contexts: DATETIME(2) + 0 keeps its two digits
// (20240301000000.00; it was an integer) and AVG of a YEAR column is a
// DECIMAL of scale 4 (2021.0000; it was 2021).
func TestTemporalNumberScale(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE ev (id INT PRIMARY KEY, dt DATETIME(2), y YEAR)")
	mustExec(t, db, ctx, "INSERT INTO ev VALUES (1, '2024-03-01 00:00:00', 2024), (2, NULL, 2018)")
	rows, err := db.Query(ctx, "SELECT dt + 0 FROM ev WHERE id = 1")
	if err != nil {
		t.Fatal(err)
	}
	if hints := rows.ColumnTypeHints(); len(hints) != 1 || !hasScale(hints[0], 2) {
		t.Errorf("dt + 0 hint = %q, want scale 2", hints)
	}
	rows.Close()
	rows, err = db.Query(ctx, "SELECT AVG(y) FROM ev")
	if err != nil {
		t.Fatal(err)
	}
	if hints := rows.ColumnTypeHints(); len(hints) != 1 || !hasScale(hints[0], 4) {
		t.Errorf("AVG(y) hint = %q, want scale 4", hints)
	}
	rows.Close()
}

// hasScale reports a DECIMAL(p,s) hint of scale s.
func hasScale(hint string, s int) bool {
	var p, got int
	if n, _ := fmt.Sscanf(hint, "DECIMAL(%d,%d)", &p, &got); n != 2 {
		return false
	}
	return got == s
}
