package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestDMLWhereStaticChecks pins MySQL's checks of a WHERE before any row is
// read. An UPDATE or DELETE naming an unknown column (or qualifying one by
// another table) succeeded when no row reached the condition, e.g. on an
// empty table, so a typo silently changed nothing; an aggregate in a WHERE
// failed with unrelated errors, and a window function in one was computed
// as if its window held only the row. Messages are MySQL 8.4's.
func TestDMLWhereStaticChecks(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE t1 (a INT, b INT)")
	for _, c := range []struct{ sql, want string }{
		{"DELETE FROM t1 WHERE typo = 1", "Unknown column 'typo' in 'where clause'"},
		{"UPDATE t1 SET a = 1 WHERE typo = 1", "Unknown column 'typo' in 'where clause'"},
		{"DELETE FROM t1 WHERE t1.typo = 1", "Unknown column 't1.typo' in 'where clause'"},
		{"DELETE FROM t1 WHERE t2.a = 1", "Unknown column 't2.a' in 'where clause'"},
		{"UPDATE t1 x SET a = 1 WHERE t1.a = 1", "Unknown column 't1.a' in 'where clause'"},
		{"UPDATE t1 SET a = 1 WHERE COUNT(*) = 1", "Invalid use of group function"},
		{"DELETE FROM t1 WHERE SUM(a) > 0", "Invalid use of group function"},
		{"SELECT * FROM t1 WHERE COUNT(*) = 1", "Invalid use of group function"},
		{"SELECT * FROM t1 WHERE a = 1 OR MAX(b) > 0", "Invalid use of group function"},
		{"SELECT * FROM t1 WHERE 1 = RANK() OVER (ORDER BY a)", "You cannot use the window function 'rank' in this context."},
		{"DELETE FROM t1 WHERE ROW_NUMBER() OVER () = 1", "You cannot use the window function 'row_number' in this context."},
		{"UPDATE t1 SET a = 1 WHERE SUM(a) OVER () > 0", "You cannot use the window function 'sum' in this context."},
	} {
		var err error
		if strings.HasPrefix(c.sql, "SELECT") {
			var rows *engine.Rows
			if rows, err = db.Query(ctx, c.sql); err == nil {
				_ = rows.Close()
			}
		} else {
			_, err = db.Exec(ctx, c.sql)
		}
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: got %v, want %q", c.sql, err, c.want)
		}
	}
	// Valid shapes keep working: aliases, qualified names, aggregates in
	// subqueries, GREATEST-style MAX of several values.
	for _, s := range []string{
		"INSERT INTO t1 VALUES (1, 2), (3, 4)",
		"UPDATE t1 x SET a = a + 1 WHERE x.a = 1",
		"UPDATE t1 SET b = 0 WHERE t1.b = 4 AND b IN (SELECT MAX(b) FROM t1 y)",
		"DELETE FROM t1 WHERE a = (SELECT MIN(a) FROM t1 z)",
		"DELETE FROM t1 WHERE MAX(a, 0) > 100",
	} {
		mustExec(t, db, ctx, s)
	}
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"rows", "SELECT * FROM t1", "3|0"},
	})
}
