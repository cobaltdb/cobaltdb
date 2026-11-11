package integration

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestMultiTableUpdateIgnore pins MySQL's UPDATE IGNORE over joins: a row
// whose change a UNIQUE key refuses is left as it is and the other rows
// are updated. The IGNORE used to be dropped for multi-table updates, so
// the first refused row failed the whole statement (expected values are
// MySQL 8.4's).
func TestMultiTableUpdateIgnore(t *testing.T) {
	for _, path := range []string{":memory:", filepath.Join(t.TempDir(), "ui.db")} {
		t.Run(filepath.Base(path), func(t *testing.T) {
			db, err := engine.Open(path, nil)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			defer func() { _ = db.Close() }()
			ctx := context.Background()
			mustExec(t, db, ctx, "CREATE TABLE u1 (id INT PRIMARY KEY, v INT, UNIQUE KEY uv (v))")
			mustExec(t, db, ctx, "CREATE TABLE u2 (id INT PRIMARY KEY, f INT)")
			mustExec(t, db, ctx, "INSERT INTO u1 VALUES (1, 1), (2, 2), (3, 3)")
			mustExec(t, db, ctx, "INSERT INTO u2 VALUES (1, 1), (2, 2), (3, 3)")
			mustExec(t, db, ctx, "UPDATE IGNORE u1, u2 SET u1.v = u2.f + 1 WHERE u1.id = u2.id")
			runCases(t, db, ctx, []struct{ name, sql, want string }{
				{"comma join", "SELECT id, v FROM u1 ORDER BY id", "1|1;2|2;3|4"},
			})
			mustExec(t, db, ctx, "BEGIN")
			mustExec(t, db, ctx, "UPDATE IGNORE u1 JOIN u2 ON u1.id = u2.id SET u1.v = 5, u2.f = u2.f * 10")
			runCases(t, db, ctx, []struct{ name, sql, want string }{
				{"in transaction", "SELECT id, v FROM u1 ORDER BY id", "1|5;2|2;3|4"},
				{"other table", "SELECT id, f FROM u2 ORDER BY id", "1|10;2|20;3|30"},
			})
			mustExec(t, db, ctx, "ROLLBACK")
			runCases(t, db, ctx, []struct{ name, sql, want string }{
				{"rolled back", "SELECT id, v FROM u1 ORDER BY id", "1|1;2|2;3|4"},
				{"check table", "CHECK TABLE u1", "cobaltdb.u1|check|status|OK"},
			})
		})
	}
}
