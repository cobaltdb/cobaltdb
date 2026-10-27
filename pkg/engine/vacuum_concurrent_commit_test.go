package engine

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
)

// TestVacuumKeepsWritesOfOpenTransactions: VACUUM copied each table (and
// each index) into a new tree and swapped it in. A transaction that had
// written before the swap still held the old trees and applied its COMMIT
// there, so the committed rows and index entries silently vanished — and
// AutoVacuum runs VACUUM in the background by default.
func TestVacuumKeepsWritesOfOpenTransactions(t *testing.T) {
	for _, disk := range []bool{false, true} {
		t.Run(fmt.Sprintf("disk=%v", disk), func(t *testing.T) {
			path := ":memory:"
			if disk {
				path = filepath.Join(t.TempDir(), "vacuum.db")
			}
			ctx := context.Background()
			db, err := Open(path, nil)
			if err != nil {
				t.Fatal(err)
			}
			mustExec(t, db, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
			mustExec(t, db, "CREATE INDEX idx_t_v ON t (v)")
			mustExec(t, db, "INSERT INTO t VALUES (1, 'a')")
			mustExec(t, db, "INSERT INTO t VALUES (2, 'b')")
			mustExec(t, db, "DELETE FROM t WHERE id = 2") // something for VACUUM to remove

			tx, err := db.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec(ctx, "INSERT INTO t VALUES (3, 'c')"); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec(ctx, "UPDATE t SET v = 'a2' WHERE id = 1"); err != nil {
				t.Fatal(err)
			}
			done := make(chan error)
			go func() { _, err := db.Exec(ctx, "VACUUM"); done <- err }()
			if err := <-done; err != nil {
				t.Fatalf("VACUUM: %v", err)
			}
			if err := tx.Commit(); err != nil {
				t.Fatalf("commit: %v", err)
			}

			check := func(db *DB, when string) {
				t.Helper()
				var n int
				var v string
				if err := db.QueryRow(ctx, "SELECT COUNT(*) FROM t").Scan(&n); err != nil {
					t.Fatal(err)
				}
				if err := db.QueryRow(ctx, "SELECT v FROM t WHERE id = 1").Scan(&v); err != nil {
					t.Fatal(err)
				}
				var byIndex int
				if err := db.QueryRow(ctx, "SELECT COUNT(*) FROM t WHERE v = 'c'").Scan(&byIndex); err != nil {
					t.Fatal(err)
				}
				if n != 2 || v != "a2" || byIndex != 1 {
					t.Fatalf("%s: %d rows (want 2), v=%q (want a2), indexed lookup %d (want 1): committed writes were lost",
						when, n, v, byIndex)
				}
			}
			check(db, "after commit")
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			if disk {
				r, err := Open(path, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer r.Close()
				check(r, "after reopen")
			}
		})
	}
}
