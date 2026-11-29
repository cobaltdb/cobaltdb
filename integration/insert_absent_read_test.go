package integration

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/txn"
)

// A buffered INSERT notes that its key was absent (on its pending write,
// PendingWrite.readAbsent, instead of a read record); COMMIT must still
// fail when a writer that takes no row lock (a WAL-less database's
// autocommit statement) inserted the key meanwhile, and a key the
// transaction inserts, deletes and inserts again commits normally.
func TestBufferedInsertValidatesAbsentKeyAtCommit(t *testing.T) {
	for _, path := range []string{":memory:", "disk"} {
		t.Run(path, func(t *testing.T) {
			p := path
			if p == "disk" {
				p = filepath.Join(t.TempDir(), "a.db")
			}
			db, err := engine.Open(p, engine.DefaultOptions())
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			ctx := context.Background()
			mustExec(t, db, ctx, "CREATE TABLE ab (id INT PRIMARY KEY, v INT, u INT, UNIQUE KEY uu (u))")
			mustExec(t, db, ctx, "INSERT INTO ab VALUES (1, 1, 1)")

			tx, err := db.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec(ctx, "INSERT INTO ab VALUES (5, 50, 5), (6, 60, 6)"); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec(ctx, "DELETE FROM ab WHERE id = 6"); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec(ctx, "INSERT INTO ab VALUES (6, 61, 6)"); err != nil {
				t.Fatal(err)
			}
			// Another connection (goroutine) inserts key 5.
			errc := make(chan error, 1)
			go func() {
				_, err := db.Exec(ctx, "INSERT INTO ab VALUES (5, 99, 55)")
				errc <- err
			}()
			if p == ":memory:" {
				// No WAL: the autocommit insert writes the tree directly,
				// without row locks, and the transaction's COMMIT must
				// report the conflict rather than overwrite the row.
				if err := <-errc; err != nil {
					t.Fatalf("autocommit insert: %v", err)
				}
				if err := tx.Commit(); !errors.Is(err, txn.ErrConflict) {
					t.Fatalf("COMMIT over a key inserted meanwhile: %v, want a conflict", err)
				}
				if v := queryInt(t, db, ctx, "SELECT v FROM ab WHERE id = 5"); v != 99 {
					t.Fatalf("row 5 v = %d, want 99 (the committed insert)", v)
				}
				return
			}
			// With a WAL the autocommit insert waits for the row lock and
			// then fails as a duplicate.
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			if err := <-errc; err == nil {
				t.Fatal("the second insert of key 5 succeeded")
			}
			if v := queryInt(t, db, ctx, "SELECT SUM(v) FROM ab"); v != 1+50+61 {
				t.Fatalf("SUM(v) = %d, want %d", v, 1+50+61)
			}
		})
	}
}

func queryInt(t *testing.T, db *engine.DB, ctx context.Context, q string) int64 {
	t.Helper()
	rows, err := db.Query(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var v int64
	if !rows.Next() {
		t.Fatalf("%s: no row", q)
	}
	if err := rows.Scan(&v); err != nil {
		t.Fatal(err)
	}
	return v
}
