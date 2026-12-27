package engine

import (
	"strings"
	"testing"
)

// ON DUPLICATE KEY UPDATE assigning a column the table (or the view
// written) lacks, or qualified by another name, is MySQL's 1054 before
// any row is written; it was ignored, also for conflicting rows.
func TestUpsertUnknownTargetColumn(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE iu (a INT PRIMARY KEY, b INT)",
		"CREATE VIEW iv AS SELECT a AS x, b AS y FROM iu",
		"INSERT INTO iu VALUES (1, 2)")
	for _, c := range []struct{ sql, want string }{
		{"INSERT INTO iu VALUES (1, 3) ON DUPLICATE KEY UPDATE nope = 1", "Unknown column 'nope' in 'field list'"},
		{"INSERT INTO iu VALUES (5, 3) ON DUPLICATE KEY UPDATE x.a = 1", "Unknown column 'x.a' in 'field list'"},
		{"INSERT INTO iu VALUES (1, 3) AS n ON DUPLICATE KEY UPDATE n.b = 9", "Unknown column 'n.b' in 'field list'"},
		{"INSERT INTO iv (x, y) VALUES (1, 3) ON DUPLICATE KEY UPDATE b = 8", "Unknown column 'b' in 'field list'"},
		{"INSERT INTO iv (x, y) VALUES (1, 3) ON DUPLICATE KEY UPDATE iu.y = 8", "Unknown column 'iu.y' in 'field list'"},
	} {
		if _, err := db.Exec(ctx, c.sql); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: got %v, want %q", c.sql, err, c.want)
		}
	}
	execAll(t, db, ctx, "INSERT INTO iu VALUES (1, 3) ON DUPLICATE KEY UPDATE iu.B = 7",
		"INSERT INTO iv (x, y) VALUES (1, 3) ON DUPLICATE KEY UPDATE iv.y = y + 10")
	if got := queryRowsText(t, db, ctx, "SELECT * FROM iu"); got != "1,17" {
		t.Errorf("rows: %s", got)
	}
}
