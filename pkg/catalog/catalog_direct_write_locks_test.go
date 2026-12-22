package catalog

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// TestDirectWriteGate: without a WAL, a transaction taking its first lock
// while a direct autocommit write is in flight waits for the write (and
// is counted as a lock holder at once), and a direct write starting while
// a transaction holds locks refuses with ErrDirectWriteLocked, until the
// transaction ends.
func TestDirectWriteGate(t *testing.T) {
	c := newTestCatalog(t)
	createTestTable(t, c, "t", []*query.ColumnDef{
		{Name: "id", Type: query.TokenInteger, PrimaryKey: true},
		{Name: "val", Type: query.TokenText},
	})
	insertTestRow(t, c, "t", []query.Expression{nr(1), sr("a")})

	leave, err := c.enterDirectWrite() // a direct write in flight
	if err != nil {
		t.Fatal(err)
	}
	type step struct {
		wait *RowLockWait
		err  error
	}
	locked, waited, end := make(chan step), make(chan error), make(chan struct{})
	finished := make(chan error)
	go func() {
		c.BeginTransaction(1)
		c.MarkStatement()
		_, err := c.lockRow(c.getCurrentTxn(), "t", "1")
		var w *RowLockWait
		errors.As(err, &w)
		locked <- step{w, err}
		if w != nil {
			waited <- c.WaitRowLock(context.Background(), w)
		}
		<-end
		finished <- c.RollbackTransaction()
	}()
	first := <-locked
	if first.wait == nil || !first.wait.direct {
		t.Fatalf("first lock during a direct write: %v, want a direct wait", first.err)
	}
	if !c.DirectWritesBlocked() {
		t.Error("direct writes not blocked once a transaction takes a lock")
	}
	select {
	case err := <-waited:
		t.Fatalf("the wait ended while the direct write ran: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	leave()
	if err := <-waited; err != nil {
		t.Fatalf("wait for the direct write: %v", err)
	}
	if _, err := c.enterDirectWrite(); !errors.Is(err, ErrDirectWriteLocked) {
		t.Errorf("direct write while a transaction holds locks: %v", err)
	}
	_, _, err = c.Update(context.Background(), &query.UpdateStmt{Table: "t",
		Set:   []*query.SetClause{{Column: "val", Value: sr("b")}},
		Where: binop(id("id"), query.TokenEq, nr(1))}, nil)
	if !errors.Is(err, ErrDirectWriteLocked) {
		t.Errorf("autocommit UPDATE while a transaction holds locks: %v", err)
	}
	close(end)
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
	if c.DirectWritesBlocked() {
		t.Error("direct writes still blocked after the transaction ended")
	}
	leave, err = c.enterDirectWrite()
	if err != nil {
		t.Fatalf("direct write after the transaction: %v", err)
	}
	leave()
}
