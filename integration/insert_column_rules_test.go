package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestInsertColumnRules pins MySQL's INSERT column rules: a column named
// twice is 1110 (the last value used to win silently); a column name in a
// value reads the row being built, the value given earlier in the list or
// else the column's default (it used to fail with "Unknown column");
// ROW_COUNT() after a SELECT is -1; and EXECUTE of an unknown statement is
// 1243's message. Expected values are MySQL 8.4's.
func TestInsertColumnRules(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE t1 (a INT, b INT, PRIMARY KEY (a))")
	for _, sql := range []string{
		"INSERT INTO t1 (a, a) VALUES (1, 1)",
		"INSERT INTO t1 (a, b, b) VALUES (1, 1, 1)",
		"INSERT INTO t1 SET a = 1, b = 2, a = 1",
		"INSERT INTO t1 (b, b) SELECT 1, 2",
		"REPLACE INTO t1 (a, a) VALUES (1, 1)",
	} {
		if _, err := db.Exec(ctx, sql); err == nil || !strings.Contains(err.Error(), "specified twice") {
			t.Errorf("%s: err = %v, want specified twice", sql, err)
		}
	}
	if _, err := db.Exec(ctx, "EXECUTE nosuch"); err == nil || !strings.Contains(err.Error(), "Unknown prepared statement handler (nosuch)") {
		t.Errorf("EXECUTE nosuch: err = %v", err)
	}

	mustExec(t, db, ctx, "CREATE TABLE t2 (a INT DEFAULT 10, b INT DEFAULT 20, c INT)")
	mustExec(t, db, ctx, "INSERT INTO t2 (a, b) VALUES (a, b)")
	mustExec(t, db, ctx, "INSERT INTO t2 SET a = 1, b = a + 1")
	mustExec(t, db, ctx, "INSERT INTO t2 (b, a) VALUES (a + 100, 7)")
	mustExec(t, db, ctx, "INSERT INTO t2 (c) VALUES (a + b)")
	if _, err := db.Exec(ctx, "INSERT INTO t2 (a) VALUES (nosuch)"); err == nil {
		t.Error("an unknown column in VALUES must still fail")
	}
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"column references", "SELECT a, b, c FROM t2", "10|20|NULL;1|2|NULL;7|110|NULL;10|20|30"},
	})
	mustExec(t, db, ctx, "INSERT INTO t1 VALUES (1, 1), (2, 2)")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"row_count after insert", "SELECT ROW_COUNT()", "2"},
		{"row_count after select", "SELECT ROW_COUNT()", "-1"},
	})
}
