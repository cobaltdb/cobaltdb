package engine

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// A transaction buffers its writes in memory until COMMIT, and the buffer had
// no bound: one large UPDATE grew the heap by ~850 bytes per row with no limit.
// Writes beyond ConnectionPool.MaxTransactionWriteBytes now fail with
// ErrTransactionTooLarge, and the transaction can still be rolled back.
func TestTransactionWriteLimit(t *testing.T) {
	restore := catalog.SetPendingSpillBytes(0) // a transaction that cannot spill
	defer restore()
	opts := &Options{ConnectionPool: ConnectionPool{MaxTransactionWriteBytes: 64 << 10}}
	db, err := Open(":memory:", opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE t (id INT PRIMARY KEY, pad TEXT)"); err != nil {
		t.Fatal(err)
	}

	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	pad := strings.Repeat("x", 1000)
	var limitErr error
	for i := 0; i < 500 && limitErr == nil; i++ {
		_, limitErr = tx.Exec(ctx, "INSERT INTO t VALUES (?, ?)", i, pad)
	}
	if !errors.Is(limitErr, catalog.ErrTransactionTooLarge) {
		t.Fatalf("500 KB of buffered inserts under a 64 KiB limit: err = %v, want ErrTransactionTooLarge", limitErr)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("rollback after limit: %v", err)
	}
	assertScalar(t, db, "SELECT COUNT(*) FROM t", int64(0))

	// A transaction under the limit commits normally.
	tx, err = db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10; i++ {
		if _, err := tx.Exec(ctx, "INSERT INTO t VALUES (?, ?)", i, pad); err != nil {
			t.Fatalf("insert under the limit: %v", err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit under the limit: %v", err)
	}
	assertScalar(t, db, "SELECT COUNT(*) FROM t", int64(10))

	// The limit bounds the writes held in memory: a transaction that
	// spills them to disk (catalog_pending_spill.go) passes it.
	catalog.SetPendingSpillBytes(16 << 10)
	tx, err = db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for i := 100; i < 600; i++ {
		if _, err := tx.Exec(ctx, "INSERT INTO t VALUES (?, ?)", i, pad); err != nil {
			t.Fatalf("spilled insert %d past the limit: %v", i, err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit of a spilled transaction past the limit: %v", err)
	}
	assertScalar(t, db, "SELECT COUNT(*) FROM t", int64(510))
}
