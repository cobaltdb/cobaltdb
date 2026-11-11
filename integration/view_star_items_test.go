package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestViewStarKeepsOtherSelectItems pins that a star over an inlined view
// stands for the view's columns in place: `SELECT v.*, 5 FROM v` returns
// the 5. A leading star replaced the whole select list with the view's
// columns, so every item after it was silently dropped (MySQL's join test
// selected v1.* with a correlated subquery and got one column less).
func TestViewStarKeepsOtherSelectItems(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE t (a INT, b INT)")
	mustExec(t, db, ctx, "INSERT INTO t VALUES (1, 10), (2, 20)")
	mustExec(t, db, ctx, "CREATE VIEW v1 AS SELECT * FROM t")
	mustExec(t, db, ctx, "CREATE VIEW v3 AS SELECT a, b FROM t WHERE a > 1")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"qualified star then constant", "SELECT v1.*, 5 FROM v1 ORDER BY a", "1|10|5;2|20|5"},
		{"star then constant", "SELECT *, 5 FROM v1 ORDER BY a", "1|10|5;2|20|5"},
		{"star then expression", "SELECT v1.*, v1.a + 1 FROM v1 ORDER BY a", "1|10|2;2|20|3"},
		{"alias star", "SELECT x.*, x.a * 3 FROM v1 x ORDER BY a", "1|10|3;2|20|6"},
		{"filtered view", "SELECT v3.*, a + 100 FROM v3", "2|20|102"},
		{"correlated subquery", "SELECT v1.*, (SELECT COUNT(*) FROM t t2 LEFT JOIN t t3 ON t3.a > t2.a - v1.a) FROM v1 ORDER BY a", "1|10|3;2|20|4"},
	})
}
