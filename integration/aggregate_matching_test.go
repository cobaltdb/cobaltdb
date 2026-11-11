package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestAggregatesMatchedByArgument pins that HAVING and ORDER BY aggregates
// are told apart by their whole argument: SUM(y.v <= x.v) and
// SUM(y.v >= x.v), or SUM(t1.v) and SUM(t2.v), are different columns. They
// were matched by function and column name only, so a HAVING testing both
// tested the first twice (MySQL's derived-table median query returned
// wrong values). It also pins SELECT DISTINCT over a grouped derived
// table. Expected values are MySQL 8.4's.
func TestAggregatesMatchedByArgument(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE m (name CHAR(1), val INT)")
	mustExec(t, db, ctx, "INSERT INTO m VALUES ('a',1), ('a',2), ('a',2), ('a',2), ('a',3), ('a',6), ('a',7), ('a',11), ('a',11), ('a',12), ('a',13), ('a',13), ('a',20), ('b',2), ('b',3), ('b',4), ('b',5)")
	mustExec(t, db, ctx, "CREATE TABLE t1 (g INT, v INT)")
	mustExec(t, db, ctx, "CREATE TABLE t2 (g INT, v INT)")
	mustExec(t, db, ctx, "INSERT INTO t1 VALUES (1, 1), (1, 5), (2, 3)")
	mustExec(t, db, ctx, "INSERT INTO t2 VALUES (1, 10), (2, 20), (2, 30)")
	mustExec(t, db, ctx, "CREATE TABLE d (a INT, b INT)")
	mustExec(t, db, ctx, "INSERT INTO d VALUES (1, 2), (1, 2), (2, 3), (2, 1), (3, 4)")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"median", "SELECT s.name, AVG(s.val) AS median FROM (SELECT x.name, x.val FROM m x, m y WHERE x.name = y.name GROUP BY x.name, x.val " +
			"HAVING SUM(y.val <= x.val) >= COUNT(*)/2 AND SUM(y.val >= x.val) >= COUNT(*)/2) AS s GROUP BY s.name ORDER BY s.name", "a|7;b|3.5"},
		{"having two expressions", "SELECT x.g, x.v FROM t1 x JOIN t1 y ON x.g = y.g GROUP BY x.g, x.v HAVING SUM(y.v <= x.v) >= 1 AND SUM(y.v >= x.v) >= 2 ORDER BY 1, 2", "1|1"},
		{"having two tables", "SELECT t1.g FROM t1 JOIN t2 ON t1.g = t2.g GROUP BY t1.g HAVING SUM(t1.v) < SUM(t2.v) ORDER BY 1", "1;2"},
		{"order by two tables", "SELECT t1.g FROM t1 JOIN t2 ON t1.g = t2.g GROUP BY t1.g ORDER BY SUM(t2.v) - SUM(t1.v) DESC", "2;1"},
		{"distinct over grouped derived", "SELECT DISTINCT SUM(b) FROM (SELECT a, b FROM d) y GROUP BY a ORDER BY 1", "4"},
	})
}
