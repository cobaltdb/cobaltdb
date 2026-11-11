package integration

import (
	"strings"
	"testing"
)

// TestMultiTableDMLThroughViews pins MySQL's multi-table UPDATE and
// DELETE writing through a single-table view: the view's rows are joined
// as the view shows them and written to its base table; computed view
// columns are not updatable (1348) and TEMPTABLE views not at all (1288).
// Such statements failed with "unknown table" errors.
func TestMultiTableDMLThroughViews(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	for _, s := range []string{
		"CREATE TABLE t1 (a INT PRIMARY KEY, b INT)",
		"INSERT INTO t1 VALUES (10, 2), (20, 3), (30, 4), (40, 5), (50, 10)",
		"CREATE TABLE t2 (x INT)",
		"INSERT INTO t2 VALUES (10), (20)",
		"CREATE VIEW v1 (a, c) AS SELECT a, b + 1 FROM t1",
		"CREATE ALGORITHM=TEMPTABLE VIEW v2 (a, c) AS SELECT a, b + 1 FROM t1",
		"CREATE VIEW v3 AS SELECT a, b FROM t1 WHERE a >= 30",
	} {
		mustExec(t, db, ctx, s)
	}
	for _, c := range []struct{ sql, want string }{
		{"UPDATE t2, v1 SET v1.c = v1.a + v1.c WHERE t2.x = v1.a", "Column 'c' is not updatable"},
		{"UPDATE t2, v2 SET v2.a = v2.a + c WHERE t2.x = v2.a", "The target table v2 of the UPDATE is not updatable"},
		{"DELETE v2 FROM t2, v2 WHERE t2.x = v2.a", "The target table v2 of the DELETE is not updatable"},
	} {
		if _, err := db.Exec(ctx, c.sql); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: err = %v, want %q", c.sql, err, c.want)
		}
	}
	mustExec(t, db, ctx, "UPDATE t2, v1 SET v1.a = v1.a + v1.c WHERE t2.x = v1.a")
	if got, want := rowsToStr(t, db, ctx, "SELECT a, b FROM t1 ORDER BY a"), "13|2;24|3;30|4;40|5;50|10"; got != want {
		t.Fatalf("after UPDATE t1 = %s, want %s", got, want)
	}
	// The view's WHERE limits the rows: only a >= 30 are v3's.
	mustExec(t, db, ctx, "UPDATE t1 AS o JOIN v3 AS w ON w.a = o.a SET w.b = w.b * 100")
	if got, want := rowsToStr(t, db, ctx, "SELECT a, b FROM t1 ORDER BY a"), "13|2;24|3;30|400;40|500;50|1000"; got != want {
		t.Fatalf("after aliased UPDATE t1 = %s, want %s", got, want)
	}
	mustExec(t, db, ctx, "INSERT INTO t2 VALUES (30), (13)")
	mustExec(t, db, ctx, "DELETE v3 FROM t2, v3 WHERE t2.x = v3.a")
	if got, want := rowsToStr(t, db, ctx, "SELECT a FROM t1 ORDER BY a"), "13;24;40;50"; got != want {
		t.Fatalf("after DELETE t1 = %s, want %s", got, want)
	}
	mustExec(t, db, ctx, "DELETE FROM v1 USING v1 JOIN t2 ON t2.x = v1.a")
	if got, want := rowsToStr(t, db, ctx, "SELECT a FROM t1 ORDER BY a"), "24;40;50"; got != want {
		t.Fatalf("after DELETE USING t1 = %s, want %s", got, want)
	}
}
