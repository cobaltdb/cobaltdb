package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestSystemVariablesWithFrom pins @@variables in a SELECT with FROM:
// SELECT id, @@sql_mode FROM t failed with "column not found" (the select
// list took @@sql_mode for a column), while SELECT @@sql_mode worked.
func TestSystemVariablesWithFrom(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE sv (id INT)")
	mustExec(t, db, ctx, "INSERT INTO sv VALUES (1), (2)")
	for _, c := range []struct{ q, want string }{
		{"SELECT id, @@version FROM sv ORDER BY id", "1|8.4.6-CobaltDB;2|8.4.6-CobaltDB"},
		{"SELECT COUNT(*), @@group_concat_max_len FROM sv", "2|1024"},
		{"SELECT DISTINCT @@autocommit FROM sv", "1"},
	} {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s\n got  %s\n want %s", c.q, got, c.want)
		}
	}
}

// TestSessionLimits pins group_concat_max_len (a session's GROUP_CONCAT
// is cut at 1024 bytes by default, with warning 1260; the variable was
// ignored), max_execution_time and the MAX_EXECUTION_TIME hint (3024; the
// variable was ignored) and collation_connection for literal comparisons
// (after SET NAMES utf8mb4 COLLATE utf8mb4_bin, 'a' = 'A' is false).
func TestSessionLimits(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE sl (id INT PRIMARY KEY, s VARCHAR(100))")
	mustExec(t, db, ctx, "INSERT INTO sl SELECT n, REPEAT('x', 100) FROM (WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM r WHERE n < 1000) SELECT n FROM r) t")
	if got := rowsToStr(t, db, ctx, "SELECT LENGTH(GROUP_CONCAT(s)) FROM sl"); got != "1024" {
		t.Errorf("default group_concat_max_len: LENGTH = %s, want 1024", got)
	}
	mustExec(t, db, ctx, "SET SESSION group_concat_max_len = 10")
	if got := rowsToStr(t, db, ctx, "SELECT GROUP_CONCAT(id ORDER BY id) FROM sl WHERE id < 20"); got != "1,2,3,4,5," {
		t.Errorf("group_concat_max_len = 10: %q", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT @@group_concat_max_len"); got != "10" {
		t.Errorf("@@group_concat_max_len = %s", got)
	}
	mustExec(t, db, ctx, "SET SESSION max_execution_time = 1")
	if _, err := db.Query(ctx, "SELECT COUNT(*) FROM sl a, sl b WHERE a.id + b.id = -1"); err == nil || !strings.Contains(err.Error(), "maximum statement execution time exceeded") {
		t.Errorf("max_execution_time = 1: %v", err)
	}
	mustExec(t, db, ctx, "SET SESSION max_execution_time = 0")
	if _, err := db.Query(ctx, "SELECT /*+ MAX_EXECUTION_TIME(1) */ COUNT(*) FROM sl a, sl b WHERE a.id + b.id = -1"); err == nil || !strings.Contains(err.Error(), "maximum statement execution time exceeded") {
		t.Errorf("MAX_EXECUTION_TIME hint: %v", err)
	}
	if got := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM sl"); got != "1000" {
		t.Errorf("after the timeouts: %s", got)
	}
	mustExec(t, db, ctx, "SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci")
	if got := rowsToStr(t, db, ctx, "SELECT 'a' = 'A', 'ı' = 'i'"); got != "true|false" {
		t.Errorf("unicode_ci connection: %s", got)
	}
	mustExec(t, db, ctx, "SET collation_connection = utf8mb4_bin")
	if got := rowsToStr(t, db, ctx, "SELECT 'a' = 'A', @@collation_connection"); got != "false|utf8mb4_bin" {
		t.Errorf("utf8mb4_bin connection: %s", got)
	}
}
