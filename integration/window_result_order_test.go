package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestWindowResultOrderAndFractionalRange pins MySQL 8.4: without ORDER BY
// a query with windows returns its rows in the last sorted window's order
// (partitions by key, then the window's ORDER BY, ties in the previous
// window's order); they came back in table order. A RANGE frame offset may
// be a fraction, a ROWS one may not (3586). An integer literal next to a
// DECIMAL in a set operation makes the column DECIMAL (1.0), not DOUBLE.
func TestWindowResultOrderAndFractionalRange(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE r (id INT PRIMARY KEY, g INT, v INT)")
	mustExec(t, db, ctx, "INSERT INTO r VALUES (1,2,30),(2,1,10),(3,2,20),(4,1,40),(5,3,0)")
	for q, want := range map[string]string{
		"SELECT id, ROW_NUMBER() OVER (ORDER BY v DESC) FROM r":                                           "4|1;1|2;3|3;2|4;5|5",
		"SELECT id, SUM(v) OVER (PARTITION BY g) FROM r":                                                  "2|50;4|50;1|50;3|50;5|0",
		"SELECT id, ROW_NUMBER() OVER (ORDER BY id DESC), RANK() OVER (PARTITION BY g ORDER BY v) FROM r": "2|4|1;4|2|2;3|3|1;1|5|2;5|1|1",
		"SELECT id, ROW_NUMBER() OVER w FROM r WINDOW w AS (ORDER BY g, id DESC)":                         "4|1;2|2;3|3;1|4;5|5",
		"SELECT id, COUNT(*) OVER () FROM r":                                                              "1|5;2|5;3|5;4|5;5|5",
		"SELECT id, ROW_NUMBER() OVER (ORDER BY v) FROM r ORDER BY id":                                    "1|4;2|2;3|3;4|5;5|1",
		"SELECT id, ROW_NUMBER() OVER (ORDER BY v DESC) FROM r LIMIT 2":                                   "4|1;1|2",
		"SELECT v, SUM(v) OVER (ORDER BY v RANGE BETWEEN 10.5 PRECEDING AND 0.5 FOLLOWING) FROM r":        "0|0;10|10;20|30;30|50;40|70",
	} {
		if got := rowsToStr(t, db, ctx, q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
	if _, err := db.Query(ctx, "SELECT SUM(v) OVER (ORDER BY v ROWS 1.5 PRECEDING) FROM r"); err == nil ||
		!strings.Contains(err.Error(), "frame start or end is negative, NULL or of non-integral type") {
		t.Errorf("ROWS 1.5 PRECEDING: %v", err)
	}
	rows, err := db.Query(ctx, "SELECT 1 x UNION ALL SELECT 2.5")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if hints := rows.ColumnTypeHints(); len(hints) != 1 || !strings.HasSuffix(hints[0], ",1)") {
		t.Errorf("SELECT 1 UNION ALL SELECT 2.5 hints = %v", hints)
	}
}
