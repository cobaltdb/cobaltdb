package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestDMLOrderByUnknownColumnWritesNothing pins that a single-table DELETE
// or UPDATE whose ORDER BY (without LIMIT) names an unknown column fails
// with MySQL's 1054 and writes nothing. The ORDER BY was dropped unread, so
// `DELETE FROM t ORDER BY typo` deleted every row.
func TestDMLOrderByUnknownColumnWritesNothing(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE t1 (a INT PRIMARY KEY, b INT)")
	mustExec(t, db, ctx, "INSERT INTO t1 VALUES (1, 1), (2, 2), (3, 3)")
	for _, sql := range []string{
		"DELETE FROM t1 ORDER BY x",
		"DELETE FROM t1 ORDER BY t2.x",
		"DELETE FROM t1 WHERE a > 0 ORDER BY b + nosuch",
		"UPDATE t1 SET b = 5 ORDER BY nosuch",
		"DELETE FROM t1 ORDER BY x LIMIT 1",
	} {
		if _, err := db.Exec(ctx, sql); err == nil || !strings.Contains(strings.ToLower(err.Error()), "column") {
			t.Errorf("%s: err = %v, want an unknown column error", sql, err)
		}
	}
	// An unknown SET column is MySQL's 1054, not 1072 "Key column ...".
	if _, err := db.Exec(ctx, "UPDATE t1 SET nosuch = 1"); err == nil || !strings.Contains(err.Error(), "Unknown column 'nosuch' in 'field list'") {
		t.Errorf("UPDATE SET unknown column: err = %v", err)
	}
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"nothing written", "SELECT a, b FROM t1 ORDER BY a", "1|1;2|2;3|3"},
	})
	mustExec(t, db, ctx, "DELETE FROM t1 ORDER BY t1.b DESC, a")
	mustExec(t, db, ctx, "INSERT INTO t1 VALUES (4, 4)")
	mustExec(t, db, ctx, "UPDATE t1 AS q SET b = 9 ORDER BY q.a")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"known columns still work", "SELECT a, b FROM t1", "4|9"},
	})
}
