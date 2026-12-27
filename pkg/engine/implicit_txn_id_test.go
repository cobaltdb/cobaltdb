package engine

import (
	"context"
	"testing"
	"time"
)

// A Tx rolled back from another goroutine (database/sql's context
// cancellation) must roll back itself, never an implicit transaction
// running meanwhile: implicit transactions took IDs from a counter the Tx
// IDs overlapped, the Rollback found the implicit one by ID
// (BindTransactionToCurrentGoroutine), rolled it back instead and left
// the Tx's row locks held, so the next write of the row waited 50 s.
func TestTxRollbackFromAnotherGoroutineFindsItself(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE items (id INTEGER PRIMARY KEY, v TEXT)"); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "INSERT INTO items VALUES (1, 'tx')"); err != nil {
		t.Fatal(err)
	}
	tx.Park()

	// An implicit transaction open on another goroutine while the Tx is
	// rolled back.
	opened, finish, finished := make(chan struct{}), make(chan struct{}), make(chan error)
	go func() {
		db.catalog.BeginTransaction(db.nextTxnID.Add(1))
		close(opened)
		<-finish
		finished <- db.catalog.RollbackTransaction()
	}()
	<-opened
	rolled := make(chan error, 1)
	go func() { rolled <- tx.Rollback() }()
	if err := <-rolled; err != nil {
		t.Fatalf("rollback: %v", err)
	}
	close(finish)
	if err := <-finished; err != nil {
		t.Fatalf("the implicit transaction was taken: %v", err)
	}

	lctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if _, err := db.Exec(lctx, "INSERT INTO items VALUES (1, 'after')"); err != nil {
		t.Fatalf("insert after the Tx rolled back: %v", err)
	}
	if got := queryRowsText(t, db, ctx, "SELECT v FROM items"); got != "after" {
		t.Fatalf("rows: %q", got)
	}
}
