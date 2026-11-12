package integration

import "testing"

// TestUpsertValuesInsideSubquery pins MySQL 8.4's VALUES(col) inside a
// subquery of ON DUPLICATE KEY UPDATE: the proposed value in its WHERE,
// NULL in its select list (`b = (SELECT VALUES(a) + 2 FROM t1)` sets b to
// NULL). Both failed with "unknown function: VALUES".
func TestUpsertValuesInsideSubquery(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	for _, s := range []string{
		"CREATE TABLE t1 (a INT)",
		"CREATE TABLE t2 (a INT PRIMARY KEY, b INT)",
		"INSERT INTO t1 VALUES (10)",
		"INSERT INTO t2 (a, b) VALUES (1, 0)",
		"INSERT INTO t2 (a, b) VALUES (1, 0) ON DUPLICATE KEY UPDATE b = (SELECT VALUES(a) + 2 FROM t1)",
		"INSERT INTO t2 (a, b) VALUES (2, 5) ON DUPLICATE KEY UPDATE b = 0",
		"INSERT INTO t2 (a, b) VALUES (2, 7) ON DUPLICATE KEY UPDATE b = b + (SELECT COUNT(*) FROM t1 WHERE t1.a > VALUES(b))",
	} {
		mustExec(t, db, ctx, s)
	}
	if got, want := rowsToStr(t, db, ctx, "SELECT a, b FROM t2 ORDER BY a"), "1|NULL;2|6"; got != want {
		t.Fatalf("t2 = %s, want %s", got, want)
	}
}
