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

			// REPLACE ... SELECT and REPLACE ... RETURNING used to keep the
			// direct path and were visible before COMMIT.
			if _, err := db.Exec(ctx, "CREATE TABLE src (id INT PRIMARY KEY, email TEXT, v INT)"); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec(ctx, "INSERT INTO src VALUES (1, 'a@x', 70), (4, 'd@x', 80)"); err != nil {
				t.Fatal(err)
			}
			tx, err = db.Begin(ctx)
			if err != nil {
				t.Fatalf("begin: %v", err)
			}
			if _, err := tx.Exec(ctx, "REPLACE INTO kv SELECT id, email, v FROM src"); err != nil {
				t.Fatalf("replace select: %v", err)
			}
			rows, err = tx.Query(ctx, "REPLACE INTO kv VALUES (3, 'c@x', 90), (5, 'e@x', 95) RETURNING id, v")
			if err != nil {
				t.Fatalf("replace returning: %v", err)
			}
			var got [][2]int64
			for rows.Next() {
				var id, v int64
				if err := rows.Scan(&id, &v); err != nil {
					t.Fatal(err)
				}
				got = append(got, [2]int64{id, v})
			}
			rows.Close()
			if len(got) != 2 || got[0] != [2]int64{3, 90} || got[1] != [2]int64{5, 95} {
				t.Errorf("REPLACE ... RETURNING = %v, want [[3 90] [5 95]]", got)
			}
			if v := readOutside("SELECT v FROM kv WHERE id = 1"); v != 10 {
				t.Errorf("concurrent reader saw uncommitted REPLACE ... SELECT: v = %d, want 10", v)
			}
			if n := readOutside("SELECT COUNT(*) FROM kv"); n != 2 {
				t.Errorf("concurrent reader saw uncommitted REPLACE rows: COUNT = %d, want 2", n)
			}
			if v := readOutside("SELECT v FROM kv WHERE id = 3"); v != 50 {
				t.Errorf("concurrent reader saw uncommitted REPLACE ... RETURNING: v = %d, want 50", v)
			}
			if err := tx.Commit(); err != nil {
				t.Fatalf("commit: %v", err)
			}
			assertScalar(t, db, "SELECT v FROM kv WHERE id = 1", int64(70))
			assertScalar(t, db, "SELECT v FROM kv WHERE id = 4", int64(80))
			assertScalar(t, db, "SELECT v FROM kv WHERE id = 3", int64(90))
			assertScalar(t, db, "SELECT COUNT(*) FROM kv", int64(4))
		})
	}
}
