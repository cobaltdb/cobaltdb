package integration

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestPrimaryKeyUpdateOntoDeletedKey pins that an UPDATE may move a row
// onto a primary key whose row was deleted: the deleted row's tombstone
// does not hold the key, and inside a transaction the transaction's own
// DELETE frees it. Such updates used to fail with a duplicate key error
// (1062), single and composite keys, autocommit and in transactions.
func TestPrimaryKeyUpdateOntoDeletedKey(t *testing.T) {
	for _, path := range []string{":memory:", filepath.Join(t.TempDir(), "pk.db")} {
		t.Run(filepath.Base(path), func(t *testing.T) {
			db, err := engine.Open(path, nil)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			defer func() { _ = db.Close() }()
			ctx := context.Background()
			mustExec(t, db, ctx, "CREATE TABLE t0 (k INTEGER PRIMARY KEY, v INT, KEY iv (v))")
			mustExec(t, db, ctx, "INSERT INTO t0 VALUES (1, 1), (12, 12)")
			mustExec(t, db, ctx, "DELETE FROM t0 WHERE k = 12")
			mustExec(t, db, ctx, "UPDATE t0 SET k = 12 WHERE k = 1")
			runCases(t, db, ctx, []struct{ name, sql, want string }{
				{"moved onto deleted key", "SELECT k, v FROM t0", "12|1"},
				{"index follows", "SELECT k FROM t0 WHERE v = 1", "12"},
			})

			mustExec(t, db, ctx, "INSERT INTO t0 VALUES (5, 5)")
			mustExec(t, db, ctx, "BEGIN")
			mustExec(t, db, ctx, "DELETE FROM t0 WHERE k = 12")
			mustExec(t, db, ctx, "UPDATE t0 SET k = 12 WHERE k = 5")
			mustExec(t, db, ctx, "COMMIT")
			runCases(t, db, ctx, []struct{ name, sql, want string }{
				{"own delete frees key", "SELECT k, v FROM t0", "12|5"},
				{"check table", "CHECK TABLE t0", "cobaltdb.t0|check|status|OK"},
			})
			if _, err := db.Exec(ctx, "INSERT INTO t0 VALUES (6, 6)"); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec(ctx, "UPDATE t0 SET k = 12 WHERE k = 6"); err == nil {
				t.Fatal("moving onto a live key must still fail")
			}

			mustExec(t, db, ctx, "CREATE TABLE c0 (k INT, j INT, v INT, PRIMARY KEY (k, j))")
			mustExec(t, db, ctx, "INSERT INTO c0 VALUES (1, 1, 1), (2, 2, 2)")
			mustExec(t, db, ctx, "DELETE FROM c0 WHERE k = 2")
			mustExec(t, db, ctx, "UPDATE c0 SET k = 2, j = 2 WHERE k = 1")
			runCases(t, db, ctx, []struct{ name, sql, want string }{
				{"composite", "SELECT k, j, v FROM c0", "2|2|1"},
			})
		})
	}
}
