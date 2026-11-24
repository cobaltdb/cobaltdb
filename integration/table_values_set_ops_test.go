package integration

import "testing"

// TABLE t and VALUES ROW(...) are query expressions that take part in set
// operations, first or later, as in MySQL 8.4 (TABLE a UNION TABLE b was a
// syntax error).
func TestTableAndValuesInSetOperations(t *testing.T) {
	db, ctx := p2db(t)
	mustExec(t, db, ctx, "CREATE TABLE u1 (a INT, b VARCHAR(5))")
	mustExec(t, db, ctx, "CREATE TABLE u2 (a INT, b VARCHAR(5))")
	mustExec(t, db, ctx, "INSERT INTO u1 VALUES (1,'x'),(2,'y'),(2,'y')")
	mustExec(t, db, ctx, "INSERT INTO u2 VALUES (2,'y'),(3,'z')")
	for _, c := range []struct{ sql, want string }{
		{"TABLE u1 UNION TABLE u2 ORDER BY a", "1|x;2|y;3|z"},
		{"TABLE u1 UNION ALL TABLE u2 ORDER BY a DESC LIMIT 2", "3|z;2|y"},
		{"VALUES ROW(1, 'q'), ROW(2, 'r') UNION SELECT * FROM u2 ORDER BY 1, 2", "1|q;2|r;2|y;3|z"},
		{"SELECT * FROM u1 UNION TABLE u2 ORDER BY a, b", "1|x;2|y;3|z"},
		{"SELECT * FROM u1 INTERSECT TABLE u2", "2|y"},
		{"SELECT a, b FROM u1 UNION VALUES ROW(9, 'v') ORDER BY 1 DESC LIMIT 2", "9|v;2|y"},
		{"TABLE u1 EXCEPT TABLE u2 ORDER BY a", "1|x"},
		{"SELECT COUNT(*) FROM (TABLE u1 UNION TABLE u2) t", "3"},
		{"SELECT COUNT(*) FROM (VALUES ROW(1), ROW(2) UNION VALUES ROW(3)) t", "3"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Fatalf("%s: got %q, want %q", c.sql, got, c.want)
		}
	}
}
