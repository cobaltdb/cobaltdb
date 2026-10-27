package engine

import (
	"context"
	"errors"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/txn"
)

// Serializable used to be accepted while reads still saw concurrent commits
// and the transaction committed anyway. It is now refused up front; the
// supported levels keep working.
func TestBeginWithRejectsUnsupportedSerializable(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	ctx := context.Background()

	if tx, err := db.BeginWith(ctx, &txn.Options{Isolation: txn.Serializable}); err == nil {
		_ = tx.Rollback()
		t.Fatal("BeginWith(Serializable) succeeded; the engine cannot provide it")
	} else if !errors.Is(err, ErrIsolationNotSupported) {
		t.Fatalf("BeginWith(Serializable) error = %v, want ErrIsolationNotSupported", err)
	}

	for _, level := range []txn.IsolationLevel{txn.ReadCommitted, txn.SnapshotIsolation} {
		tx, err := db.BeginWith(ctx, &txn.Options{Isolation: level})
		if err != nil {
			t.Fatalf("BeginWith(%d): %v", level, err)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatalf("rollback(%d): %v", level, err)
		}
	}
}

// A read-only transaction used to run DROP TABLE and commit it: the commit
// check only looked at row writes. Every mutating statement is now refused
// when issued, while queries keep working.
func TestReadOnlyTransactionRefusesMutations(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE guarded (id INT PRIMARY KEY)"); err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO guarded VALUES (1)"); err != nil {
		t.Fatalf("insert: %v", err)
	}

	tx, err := db.BeginWith(ctx, &txn.Options{ReadOnly: true})
	if err != nil {
		t.Fatalf("begin read-only: %v", err)
	}
	for _, sql := range []string{
		"DROP TABLE guarded",
		"INSERT INTO guarded VALUES (2)",
		"UPDATE guarded SET id = 3",
		"DELETE FROM guarded",
		"CREATE TABLE other (id INT)",
		"VACUUM",
	} {
		if _, err := tx.Exec(ctx, sql); !errors.Is(err, txn.ErrReadOnlyTxn) {
			t.Errorf("read-only Exec(%q) error = %v, want ErrReadOnlyTxn", sql, err)
		}
	}
	rows, err := tx.Query(ctx, "SELECT id FROM guarded")
	if err != nil {
		t.Fatalf("read-only SELECT: %v", err)
	}
	rows.Close()
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit read-only: %v", err)
	}
	assertScalar(t, db, "SELECT COUNT(*) FROM guarded", int64(1))
}

// The catalog tracks the active transaction per goroutine. A Tx handed to
// another goroutine (as database/sql and ordinary Go code do) used to run its
// statements outside the transaction, so Rollback left their writes in place.
func TestTxUsedFromAnotherGoroutineStaysInTransaction(t *testing.T) {
	for _, path := range []string{":memory:", "disk"} {
		t.Run(path, func(t *testing.T) {
			dbPath := path
			if path == "disk" {
				dbPath = t.TempDir() + "/tx.db"
			}
			db, err := Open(dbPath, nil)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			defer db.Close()
			ctx := context.Background()
			if _, err := db.Exec(ctx, "CREATE TABLE t (id INT PRIMARY KEY)"); err != nil {
				t.Fatalf("create: %v", err)
			}

			// Rollback from the beginning goroutine undoes a worker's write.
			tx, err := db.Begin(ctx)
			if err != nil {
				t.Fatalf("begin: %v", err)
			}
			done := make(chan error)
			go func() {
				_, err := tx.Exec(ctx, "INSERT INTO t VALUES (1)")
				done <- err
			}()
			if err := <-done; err != nil {
				t.Fatalf("worker exec: %v", err)
			}
			if err := tx.Rollback(); err != nil {
				t.Fatalf("rollback: %v", err)
			}
			assertScalar(t, db, "SELECT COUNT(*) FROM t", int64(0))

			// Commit from a different goroutine than Begin applies the write.
			tx, err = db.Begin(ctx)
			if err != nil {
				t.Fatalf("begin: %v", err)
			}
			if _, err := tx.Exec(ctx, "INSERT INTO t VALUES (2)"); err != nil {
				t.Fatalf("exec: %v", err)
			}
			go func() { done <- tx.Commit() }()
			if err := <-done; err != nil {
				t.Fatalf("commit from worker: %v", err)
			}
			assertScalar(t, db, "SELECT COUNT(*) FROM t", int64(1))
		})
	}
}
