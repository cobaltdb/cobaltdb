package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestSafeUpdateMode pins MySQL's sql_safe_updates (MySQL Workbench and
// `mysql --safe-updates` turn it on): an UPDATE or DELETE without LIMIT
// must use a key column of each table it writes in its WHERE, directly,
// or it fails with 1175 and writes nothing. The switch was accepted and
// ignored. Expected outcomes are MySQL 8.4's.
func TestSafeUpdateMode(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE t (a INTEGER)")
	mustExec(t, db, ctx, "INSERT INTO t VALUES (1), (2), (3), (4), (5), (6), (7)")
	mustExec(t, db, ctx, "CREATE TABLE t1 (a INTEGER PRIMARY KEY)")
	mustExec(t, db, ctx, "CREATE TABLE t2 (b INTEGER)")
	mustExec(t, db, ctx, "INSERT INTO t1 VALUES (10), (20)")
	mustExec(t, db, ctx, "INSERT INTO t2 VALUES (10), (20)")
	mustExec(t, db, ctx, "SET SESSION sql_safe_updates = 1")
	refused := func(sql string) {
		t.Helper()
		if _, err := db.Exec(ctx, sql); err == nil || !strings.Contains(err.Error(), "safe update mode") {
			t.Errorf("%s: err = %v, want safe update mode", sql, err)
		}
	}
	refused("DELETE FROM t")
	refused("DELETE FROM t ORDER BY a")
	refused("DELETE FROM t WHERE a = 6") // no key on a yet
	refused("UPDATE t SET a = a + 10")
	mustExec(t, db, ctx, "DELETE FROM t ORDER BY a LIMIT 1")
	mustExec(t, db, ctx, "ALTER TABLE t ADD KEY k (a)")
	refused("DELETE FROM t")
	refused("DELETE FROM t WHERE a + 0 = 7")
	mustExec(t, db, ctx, "DELETE FROM t WHERE a = 6")
	mustExec(t, db, ctx, "UPDATE t SET a = 100 WHERE a = 5")
	refused("DELETE t2 FROM t1 JOIN t2 WHERE t1.a = 10")
	refused("UPDATE t1 JOIN t2 ON t1.a = t2.b SET t2.b = 5 WHERE t1.a = 20")
	mustExec(t, db, ctx, "DELETE t1 FROM t1 JOIN t2 ON t1.a = t2.b WHERE t1.a = 10")
	mustExec(t, db, ctx, "TRUNCATE t2")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"switch reads 1", "SELECT @@sql_safe_updates", "1"},
		{"rows", "SELECT GROUP_CONCAT(a ORDER BY a) FROM t", "2,3,4,7,100"},
		{"t1", "SELECT a FROM t1", "20"},
	})
	mustExec(t, db, ctx, "SET sql_safe_updates = DEFAULT")
	mustExec(t, db, ctx, "DELETE FROM t")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"off again", "SELECT @@sql_safe_updates, COUNT(*) FROM t", "0|0"},
	})
}
