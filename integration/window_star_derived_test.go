package integration

import "testing"

// TestWindowWithStarOverDerivedTable pins `SELECT t.*, SUM(v) OVER (...)
// FROM (SELECT ...) AS t` (and `*`, and CTEs): the star expands to the
// derived table's columns. The window path over derived results evaluated
// items one by one and failed with "invalid use of star expression".
func TestWindowWithStarOverDerivedTable(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE t1 (id INT, v INT)")
	mustExec(t, db, ctx, "INSERT INTO t1 VALUES (1, 10), (2, 20), (3, 30)")
	for _, c := range []struct{ sql, want string }{
		{"SELECT t.*, SUM(v) OVER (ORDER BY id) AS s FROM (SELECT id, v FROM t1) t ORDER BY id", "1|10|10;2|20|30;3|30|60"},
		{"SELECT *, ROW_NUMBER() OVER (ORDER BY id DESC) AS r FROM (SELECT id, v FROM t1) t ORDER BY id", "1|10|3;2|20|2;3|30|1"},
		{"WITH c AS (SELECT id, v FROM t1) SELECT c.*, SUM(id + v) OVER (ORDER BY id ROWS UNBOUNDED PRECEDING) FROM c ORDER BY id", "1|10|11;2|20|33;3|30|66"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %s, want %s", c.sql, got, c.want)
		}
	}
}
