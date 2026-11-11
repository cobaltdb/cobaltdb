package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestNaturalJoinColumnOrder pins MySQL's SELECT * over chained NATURAL and
// USING joins: at each join the joined columns come first, then the left
// side's other columns, then the right side's (the right side's first for
// RIGHT JOIN), and a NATURAL join compares the whole left side's columns
// with the right table. The joined columns of every step were listed first
// and only the table just before a NATURAL join was compared. Expected
// values are MySQL 8.4's.
func TestNaturalJoinColumnOrder(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE t1 (a INT, b INT)",
		"CREATE TABLE t2 (b INT, c INT)",
		"CREATE TABLE t3 (c INT, d INT)",
		"CREATE TABLE t4 (a INT, d INT)",
		"INSERT INTO t1 VALUES (1, 10), (2, 20), (3, 30)",
		"INSERT INTO t2 VALUES (10, 100), (20, 200), (40, 400)",
		"INSERT INTO t3 VALUES (100, 1000), (400, 4000)",
		"INSERT INTO t4 VALUES (1, 1000), (2, 9)",
	} {
		mustExec(t, db, ctx, s)
	}
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"right natural", "SELECT * FROM t1 NATURAL RIGHT JOIN t2 ORDER BY b", "10|100|1;20|200|2;40|400|NULL"},
		{"chain", "SELECT * FROM t1 NATURAL JOIN t2 NATURAL JOIN t3", "100|10|1|1000"},
		{"left chain", "SELECT * FROM t1 NATURAL LEFT JOIN t2 NATURAL LEFT JOIN t3 ORDER BY a", "100|10|1|1000;200|20|2|NULL;NULL|30|3|NULL"},
		{"using chain", "SELECT * FROM t1 JOIN t2 USING (b) JOIN t3 USING (c)", "100|10|1|1000"},
		{"whole left side", "SELECT * FROM t1 NATURAL JOIN t2 NATURAL JOIN t3 NATURAL JOIN t4", "1|1000|100|10"},
	})
}
