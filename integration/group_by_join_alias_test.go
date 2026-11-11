package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestGroupByJoinSelectAlias pins that a GROUP BY name of a join that is a
// select alias (and no column of the joined tables) groups by the aliased
// expression, as in MySQL. `GROUP BY field2` with `b.pk AS field2` grouped
// by the first table's pk, and `GROUP BY f1, f2` over a.col1 and b.col1 by
// a.col1 only, returning a row per joined row. A name that is also a
// table column still groups by the column (MySQL searches FROM first).
// Expected values are MySQL 8.4's.
func TestGroupByJoinSelectAlias(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE t1 (pk INT PRIMARY KEY, k INT, col1 INT)")
	mustExec(t, db, ctx, "CREATE TABLE t2 (pk INT PRIMARY KEY, v INT)")
	mustExec(t, db, ctx, "INSERT INTO t1 VALUES (1, 1, 1), (2, 1, 2), (3, 2, 3), (4, 3, 1)")
	mustExec(t, db, ctx, "INSERT INTO t2 VALUES (1, 10), (2, 20), (3, 30)")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"alias of joined pk", "SELECT SUM(b.v), b.pk AS field2 FROM t1 a JOIN t2 b ON b.pk = a.k GROUP BY field2 ORDER BY field2", "20|1;20|2;30|3"},
		{"two aliases", "SELECT a.col1 AS field1, b.col1 AS field2 FROM t1 a, t1 b GROUP BY field1, field2 ORDER BY field1, field2 LIMIT 4", "1|1;1|2;1|3;2|1"},
		{"column wins over alias", "SELECT a.k * 0 AS v, COUNT(*) FROM t1 a JOIN t2 b ON b.pk = a.k GROUP BY v ORDER BY 2", "0|1;0|1;0|2"},
	})
}
