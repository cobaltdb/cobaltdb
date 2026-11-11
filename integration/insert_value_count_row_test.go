package integration

import (
	"strings"
	"testing"
)

// TestInsertValueCountNamesRow pins MySQL's 1136 message for a VALUES row
// whose value count differs from the column list (or the first row): it
// names that row, and nothing is inserted. The engine reported row 1 for
// every row.
func TestInsertValueCountNamesRow(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE t1 (a INT, b INT)")
	for _, c := range []struct{ sql, want string }{
		{"INSERT INTO t1 VALUES (1, 1), (2)", "at row 2"},
		{"INSERT INTO t1 VALUES (1, 1), (2, 2), (3, 3, 3)", "at row 3"},
		{"INSERT INTO t1 (a, b) VALUES (1, 1), (2)", "at row 2"},
		{"INSERT INTO t1 (a) VALUES ()", "at row 1"},
		{"INSERT INTO t1 (a) VALUES (1, 2)", "at row 1"},
	} {
		_, err := db.Exec(ctx, c.sql)
		if err == nil || !strings.Contains(err.Error(), "Column count doesn't match value count "+c.want) {
			t.Errorf("%s: err = %v, want %s", c.sql, err, c.want)
		}
	}
	if got := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM t1"); got != "0" {
		t.Fatalf("rows inserted: %s", got)
	}
	mustExec(t, db, ctx, "INSERT INTO t1 VALUES (1, 1), (2, 2)")
	mustExec(t, db, ctx, "INSERT INTO t1 () VALUES ()")
}
