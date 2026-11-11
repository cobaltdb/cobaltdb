package integration

import "testing"

// TestOrderByPositionOfConstant pins `ORDER BY n` / `GROUP BY n` whose
// n-th select item is a number literal: SELECT 5 FROM t ORDER BY 1 sorts
// by the constant. The position was replaced by the literal 5 and then
// read as position 5 ("ORDER BY position 5 is not in select list"), in
// queries, derived tables and views alike.
func TestOrderByPositionOfConstant(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	for _, s := range []string{
		"CREATE TABLE t1 (a INT)",
		"INSERT INTO t1 VALUES (2), (1)",
		"CREATE VIEW v1 AS SELECT 5 FROM t1 ORDER BY 1",
	} {
		mustExec(t, db, ctx, s)
	}
	for _, c := range []struct{ sql, want string }{
		{"SELECT * FROM v1", "5;5"},
		{"SELECT 5 FROM t1 ORDER BY 1", "5;5"},
		{"SELECT 7 AS x, a FROM t1 ORDER BY 1, 2", "7|1;7|2"},
		{"SELECT * FROM (SELECT 5 FROM t1 ORDER BY 1) d", "5;5"},
		{"SELECT 3, COUNT(*) FROM t1 GROUP BY 1", "3|2"},
		{"SELECT 3, COUNT(*) FROM t1 WHERE a > 9 GROUP BY 1", ""},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %q, want %q", c.sql, got, c.want)
		}
	}
}
