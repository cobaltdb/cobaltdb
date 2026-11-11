package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestCommaJoinPrecedence pins MySQL's precedence of the comma below JOIN:
// FROM t1, t2 RIGHT JOIN t3 ON ... is t1 CROSS JOIN (t2 RIGHT JOIN t3), so
// the t3 rows t2 does not match pair with every t1 row. The RIGHT JOIN was
// applied to t1 x t2 and gave one row with t1's columns NULL instead.
// Expected rows are MySQL 8.4's.
func TestCommaJoinPrecedence(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE t1 (i INT)", "CREATE TABLE t2 (i INT)", "CREATE TABLE t3 (i INT)",
		"INSERT INTO t1 VALUES (1), (2)", "INSERT INTO t2 VALUES (2), (3)", "INSERT INTO t3 VALUES (2), (4)",
	} {
		mustExec(t, db, ctx, s)
	}
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"right", "SELECT * FROM t1, t2 RIGHT JOIN t3 ON t2.i = t3.i ORDER BY t1.i, t2.i, t3.i", "1|NULL|4;1|2|2;2|NULL|4;2|2|2"},
		{"right columns", "SELECT t1.i, t3.i FROM t1, t2 RIGHT JOIN t3 ON t2.i = t3.i WHERE t3.i = 4 ORDER BY t1.i", "1|4;2|4"},
		{"left unchanged", "SELECT COUNT(*) FROM t1, t2 LEFT JOIN t3 ON t2.i = t3.i", "4"},
		{"inner unchanged", "SELECT * FROM t1, t2 JOIN t3 ON t2.i = t3.i ORDER BY 1", "1|2|2;2|2|2"},
	})
}

// TestNaturalJoinAfterComma pins FROM t1, t2 NATURAL JOIN t3: the natural
// join compares t2 with t3 only (the comma binds less tightly), and
// SELECT * lists t1's columns, then the joined ones. t1's columns took
// part in the comparison (both share i) and came last. Expected rows are
// MySQL 8.4's.
func TestNaturalJoinAfterComma(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE t1 (i INT, a INT)", "CREATE TABLE t2 (i INT, b INT)", "CREATE TABLE t3 (i INT, b INT)",
		"INSERT INTO t1 VALUES (1, 10), (2, 20)", "INSERT INTO t2 VALUES (2, 7), (3, 8)", "INSERT INTO t3 VALUES (2, 7), (4, 9)",
	} {
		mustExec(t, db, ctx, s)
	}
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"natural", "SELECT * FROM t1, t2 NATURAL JOIN t3 ORDER BY 1", "1|10|2|7;2|20|2|7"},
		{"natural left", "SELECT * FROM t1, t2 NATURAL LEFT JOIN t3 ORDER BY 1, 3", "1|10|2|7;1|10|3|8;2|20|2|7;2|20|3|8"},
		{"using", "SELECT * FROM t1, t2 JOIN t3 USING (b) ORDER BY 1", "1|10|7|2|2;2|20|7|2|2"},
		{"qualified", "SELECT t1.i, t2.i FROM t1, t2 NATURAL JOIN t3 ORDER BY 1", "1|2;2|2"},
	})
}
