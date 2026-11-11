package integration

import (
	"strings"
	"testing"
)

// TestDerivedTableIsNotAnUpdateTarget pins MySQL's 1288 for UPDATE and
// DELETE writing to a derived table: an UPDATE of a derived table alone,
// a SET of a joined derived table's column and a DELETE target naming
// one. They failed as parse errors or unknown tables.
func TestDerivedTableIsNotAnUpdateTarget(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE t1 (N INT, M INT)")
	mustExec(t, db, ctx, "INSERT INTO t1 VALUES (1, 0), (1, 1), (2, 0)")
	for _, c := range []struct{ sql, want string }{
		{"UPDATE (SELECT * FROM t1) AS t1 SET a = 5", "The target table t1 of the UPDATE is not updatable"},
		{"UPDATE (SELECT * FROM t1) AS t1, t1 AS t2 SET t1.N = 5", "The target table t1 of the UPDATE is not updatable"},
		{"UPDATE t1 AS P1 INNER JOIN (SELECT N FROM t1 GROUP BY N HAVING COUNT(M) > 1) AS P2 ON P1.N = P2.N SET P1.M = 2, P2.N = 2",
			"The target table P2 of the UPDATE is not updatable"},
		{"DELETE P1.*, P2.* FROM t1 AS P1 INNER JOIN (SELECT N FROM t1 GROUP BY N HAVING COUNT(M) > 1) AS P2 ON P1.N = P2.N",
			"The target table P2 of the DELETE is not updatable"},
	} {
		_, err := db.Exec(ctx, c.sql)
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: err = %v, want %q", c.sql, err, c.want)
		}
	}
	mustExec(t, db, ctx, "UPDATE t1 AS P1 INNER JOIN (SELECT N FROM t1 GROUP BY N HAVING COUNT(M) > 1) AS P2 ON P1.N = P2.N SET P1.M = 2")
	if got := rowsToStr(t, db, ctx, "SELECT N, M FROM t1 ORDER BY N, M"); got != "1|2;1|2;2|0" {
		t.Fatalf("t1 = %s", got)
	}
}
