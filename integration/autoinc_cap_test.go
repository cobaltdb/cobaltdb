package integration

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestAutoIncrementCapsAtTypeMaximum pins MySQL's AUTO_INCREMENT past the
// largest value of a small integer key: the generated value is that
// largest value, so the INSERT fails as a duplicate key (1062). The
// generated value used to become the row's key while the column stored it
// clamped, so a non-strict INSERT stored a second row with key value 127.
func TestAutoIncrementCapsAtTypeMaximum(t *testing.T) {
	for _, path := range []string{":memory:", "disk"} {
		t.Run(path, func(t *testing.T) {
			if path == "disk" {
				path = filepath.Join(t.TempDir(), "x.db")
			}
			db, err := engine.Open(path, nil)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			defer func() { _ = db.Close() }()
			ctx := engine.WithSession(context.Background(), engine.NewSession())
			for _, s := range []string{
				"CREATE TABLE t1 (a TINYINT NOT NULL AUTO_INCREMENT PRIMARY KEY, b CHAR(20))",
				"INSERT INTO t1 VALUES (126, 'first'), (63, 'middle'), (0, 'last')",
				"CREATE TABLE t2 (a TINYINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY)",
				"INSERT INTO t2 VALUES (255)",
			} {
				mustExec(t, db, ctx, s)
			}
			for _, mode := range []string{"STRICT_TRANS_TABLES", ""} {
				mustExec(t, db, ctx, "SET sql_mode = '"+mode+"'")
				for _, s := range []string{
					"INSERT INTO t1 VALUES (0, 'error')",
					"REPLACE INTO t1 VALUES (0, 'error')",
					"INSERT INTO t1 (b) VALUES ('error')",
					"INSERT INTO t2 VALUES (NULL)",
				} {
					_, err := db.Exec(ctx, s)
					if err == nil || !strings.Contains(strings.ToLower(err.Error()), "duplicate") {
						t.Errorf("sql_mode %q: %s: got %v, want a duplicate key error", mode, s, err)
					}
				}
			}
			runCases(t, db, ctx, []struct{ name, sql, want string }{
				{"t1", "SELECT a, b FROM t1 ORDER BY a", "63|middle;126|first;127|last"},
				{"t2", "SELECT a FROM t2", "255"},
			})
		})
	}
}
