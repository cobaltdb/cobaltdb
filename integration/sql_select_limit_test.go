package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestSQLSelectLimit pins MySQL's sql_select_limit (mysql --safe-updates
// sets it to 1000): a top-level SELECT or set operation without its own
// LIMIT returns at most that many rows; subqueries, CREATE TABLE ... SELECT
// and INSERT ... SELECT are not limited. It was accepted and ignored.
// Expected values are MySQL 8.4's.
func TestSQLSelectLimit(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE t1 (a INT)")
	mustExec(t, db, ctx, "INSERT INTO t1 VALUES (1), (2), (3), (4), (5)")
	mustExec(t, db, ctx, "SET sql_select_limit = 2")
	mustExec(t, db, ctx, "CREATE TABLE t2 AS SELECT a FROM t1")
	mustExec(t, db, ctx, "INSERT INTO t2 SELECT a FROM t1")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"variable", "SELECT @@sql_select_limit", "2"},
		{"limited", "SELECT a FROM t1 ORDER BY a", "1;2"},
		{"own limit wins", "SELECT a FROM t1 ORDER BY a LIMIT 4", "1;2;3;4"},
		{"set operation", "SELECT 1 UNION SELECT 2 UNION SELECT 3", "1;2"},
		{"subquery unlimited", "SELECT COUNT(*) FROM (SELECT a FROM t1) d", "5"},
		{"ctas and insert select unlimited", "SELECT COUNT(*) FROM t2", "10"},
	})
	// A SELECT prepared with PREPARE and run by EXECUTE is limited too
	// (it returned every row).
	mustExec(t, db, ctx, "PREPARE p FROM 'SELECT a FROM t1 WHERE a > ? ORDER BY a'")
	mustExec(t, db, ctx, "SET @x = 0")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"execute", "EXECUTE p USING @x", "1;2"},
	})
	mustExec(t, db, ctx, "SET sql_select_limit = DEFAULT")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"default", "SELECT COUNT(*) FROM (SELECT a FROM t1 ORDER BY a) d", "5"},
		{"unlimited again", "SELECT a FROM t1 ORDER BY a", "1;2;3;4;5"},
	})
}
