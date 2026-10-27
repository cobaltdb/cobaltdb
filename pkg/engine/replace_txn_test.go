package engine

import (
	"context"
	"testing"
)

// REPLACE inside an explicit transaction used to delete and rewrite the row in
// the shared B-tree immediately: a concurrent reader saw the uncommitted value
// and the old value came back only after ROLLBACK. It is now buffered like any
// other write.
func TestReplaceInTransactionIsIsolatedUntilCommit(t *testing.T) {
	for _, path := range []string{":memory:", "disk"} {
		t.Run(path, func(t *testing.T) {
			dbPath := path
			if path == "disk" {
				dbPath = t.TempDir() + "/r.db"
			}
			db, err := Open(dbPath, nil)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			defer db.Close()
			ctx := context.Background()
			for _, s := range []string{
				"CREATE TABLE kv (id INT PRIMARY KEY, email TEXT UNIQUE, v INT)",
				"INSERT INTO kv VALUES (1, 'a@x', 10), (2, 'b@x', 20)",
			} {
				if _, err := db.Exec(ctx, s); err != nil {
					t.Fatalf("%s: %v", s, err)
				}
			}
			readOutside := func(sql string) int64 {
				t.Helper()
				done := make(chan int64)
				go func() {
					var v int64
					if err := db.QueryRow(ctx, sql).Scan(&v); err != nil {
						t.Errorf("%s: %v", sql, err)
					}
					done <- v
				}()
				return <-done
			}

			// Uncommitted REPLACE is invisible to other readers; rollback keeps the old row.
			tx, err := db.Begin(ctx)
			if err != nil {
				t.Fatalf("begin: %v", err)
			}
			if _, err := tx.Exec(ctx, "REPLACE INTO kv VALUES (1, 'a@x', 30)"); err != nil {
				t.Fatalf("replace: %v", err)
			}
			if got := readOutside("SELECT v FROM kv WHERE id = 1"); got != 10 {
				t.Errorf("concurrent reader saw uncommitted REPLACE: v = %d, want 10", got)
			}
			rows, err := tx.Query(ctx, "SELECT v FROM kv WHERE id = 1")
			if err != nil {
				t.Fatalf("own read: %v", err)
			}
			var own int64
			if !rows.Next() || rows.Scan(&own) != nil || own != 30 {
				t.Errorf("transaction does not read its own REPLACE: v = %d", own)
			}
			rows.Close()
			if err := tx.Rollback(); err != nil {
				t.Fatalf("rollback: %v", err)
			}
			assertScalar(t, db, "SELECT v FROM kv WHERE id = 1", int64(10))

			// Committed REPLACE: a UNIQUE-column conflict removes the other row, and
			// a later row of the same statement replaces an earlier one.
			tx, err = db.Begin(ctx)
			if err != nil {
				t.Fatalf("begin: %v", err)
			}
			if _, err := tx.Exec(ctx, "REPLACE INTO kv VALUES (3, 'b@x', 40), (3, 'c@x', 50)"); err != nil {
				t.Fatalf("replace: %v", err)
			}
			if err := tx.Commit(); err != nil {
				t.Fatalf("commit: %v", err)
			}
			assertScalar(t, db, "SELECT COUNT(*) FROM kv", int64(2))
			assertScalar(t, db, "SELECT COUNT(*) FROM kv WHERE email = 'b@x'", int64(0))
			assertScalar(t, db, "SELECT v FROM kv WHERE id = 3", int64(50))
		})
	}
}
