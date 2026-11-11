package integration

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestOmittedPrimaryKeyWithDefault pins that an INSERT leaving out a
// primary key column with a DEFAULT keys the row by that default. The key
// was a generated row number while the row held the default (a = 0 under
// key 1), so a later row a = 1 was refused as a duplicate and lookups by
// the default missed the row.
func TestOmittedPrimaryKeyWithDefault(t *testing.T) {
	for _, path := range []string{":memory:", filepath.Join(t.TempDir(), "dpk.db")} {
		t.Run(filepath.Base(path), func(t *testing.T) {
			db, err := engine.Open(path, nil)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			defer func() { _ = db.Close() }()
			ctx := context.Background()
			mustExec(t, db, ctx, "CREATE TABLE t1 (a INT NOT NULL DEFAULT 0 PRIMARY KEY, b INT NOT NULL DEFAULT 0)")
			mustExec(t, db, ctx, "INSERT INTO t1 () VALUES ()")
			mustExec(t, db, ctx, "INSERT INTO t1 VALUES (1, 1), (2, 1), (3, 1)")
			if _, err := db.Exec(ctx, "INSERT INTO t1 (b) VALUES (5)"); err == nil || !strings.Contains(strings.ToLower(err.Error()), "duplicate") {
				t.Errorf("second default key: err = %v, want a duplicate", err)
			}
			mustExec(t, db, ctx, "CREATE TABLE t2 (a VARCHAR(5) NOT NULL DEFAULT 'x' PRIMARY KEY, b INT)")
			mustExec(t, db, ctx, "BEGIN")
			mustExec(t, db, ctx, "INSERT INTO t2 (b) VALUES (1)")
			mustExec(t, db, ctx, "INSERT INTO t2 VALUES ('y', 3)")
			mustExec(t, db, ctx, "COMMIT")
			runCases(t, db, ctx, []struct{ name, sql, want string }{
				{"rows", "SELECT a, b FROM t1 ORDER BY a", "0|0;1|1;2|1;3|1"},
				{"lookup by default", "SELECT b FROM t1 WHERE a = 0", "0"},
				{"text default", "SELECT a, b FROM t2 WHERE a = 'x'", "x|1"},
				{"check t1", "CHECK TABLE t1", "cobaltdb.t1|check|status|OK"},
				{"check t2", "CHECK TABLE t2", "cobaltdb.t2|check|status|OK"},
			})
		})
	}
}
