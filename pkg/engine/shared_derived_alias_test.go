package engine

import (
	"strings"
	"testing"
)

// A derived table may share its alias with a base table of the same FROM
// clause: each name resolves to the table of that alias that has it, a
// name both have is ambiguous (1052), and t.* is both tables' columns
// (MySQL 8.4's answers).
func TestDerivedTableSharingBaseAlias(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE t1x (a INT, n VARCHAR(5))",
		"INSERT INTO t1x VALUES (9, 'p'), (4, 'q')",
		"CREATE TABLE t2x (a INT, c DECIMAL(5,2))",
		"INSERT INTO t2x VALUES (9, 1.50), (4, 2.25), (4, 3.00)",
	)
	for _, c := range []struct{ q, want string }{
		{"SELECT * FROM t1x t, (SELECT 2 b) t ORDER BY t.a", "4,q,2 9,p,2"},
		{"SELECT t.* FROM t1x t, (SELECT 2 b) t ORDER BY t.a", "4,q,2 9,p,2"},
		{"SELECT b, t.a FROM t1x t, (SELECT 2 b) t ORDER BY t.a", "2,4 2,9"},
		{"SELECT * FROM (SELECT 2 b) t, t1x t ORDER BY t.a", "2,4,q 2,9,p"},
		{"SELECT t.n, t.c FROM t1x t JOIN (SELECT a b, c FROM t2x) t ON t.a = t.b ORDER BY t.c", "p,1.5 q,2.25 q,3"},
		{"SELECT t.n, SUM(t.c) FROM t1x t JOIN (SELECT a b, c FROM t2x) t ON t.a = t.b GROUP BY t.n ORDER BY t.n", "p,1.5 q,5.25"},
		{"SELECT COUNT(*) FROM (SELECT a b FROM t2x) t JOIN t1x t ON t.b = t.a", "3"},
		{"SELECT t.n, t.c FROM t1x t JOIN (SELECT a, c FROM t2x) t USING (a) ORDER BY c", "p,1.5 q,2.25 q,3"},
		// The subquery's own t is its table.
		{"SELECT t.n, (SELECT COUNT(*) FROM t2x t WHERE t.a = 4) FROM t1x t, (SELECT 1 z) t ORDER BY t.n", "p,2 q,2"},
	} {
		if got := queryRowsText(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s: got %q, want %q", c.q, got, c.want)
		}
	}
	for _, q := range []string{
		"SELECT t.a FROM t1x t, (SELECT a FROM t2x) t",
		"SELECT t.n FROM t1x t JOIN (SELECT 2 b, 3 a) t ON t.a = 9",
	} {
		rows, err := db.Query(ctx, q)
		if err == nil {
			rows.Close()
		}
		if err == nil || !strings.Contains(err.Error(), "ambiguous") {
			t.Errorf("%s: got %v, want 1052", q, err)
		}
	}
}
