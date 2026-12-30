package engine

import (
	"context"
	"errors"
	"runtime"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/replication"
)

func TestTxnEndConflictRollback(t *testing.T) {
	db := openRegressionDB(t)
	defer db.Close()
	db.replicationMgr = replication.NewManager(&replication.Config{Role: replication.RoleMaster, Mode: replication.ModeAsync})
	defer func() { db.replicationMgr = nil }()
	mustExec(t, db, "CREATE TABLE src (id INTEGER PRIMARY KEY)")
	mustExec(t, db, "INSERT INTO src VALUES (1)")
	base := db.replicationMgr.GetStatus().CurrentMaster
	for range 2 {
		mustExec(t, db, "BEGIN")
		id := db.catalog.CurrentTransactionID()
		mustExec(t, db, "CREATE TABLE scratch (id INTEGER PRIMARY KEY)")
		mustExec(t, db, "SAVEPOINT s")
		mustExec(t, db, "INSERT INTO src VALUES (2)")
		if _, err := db.Exec(context.Background(), "INSERT OR ROLLBACK INTO src VALUES (1)"); err == nil {
			t.Fatal("expected a duplicate key error")
		}
		if db.catalog.IsTransactionActive() {
			t.Fatal("transaction still active")
		}
		db.replMu.Lock()
		_, retained := db.replTxns[id]
		db.replMu.Unlock()
		if retained {
			t.Errorf("transaction %d retained replication buffer", id)
		}
		if _, ok := db.txnSchemaDDL.Load(id); ok {
			t.Errorf("transaction %d retained schema marker", id)
		}
	}
	mustExec(t, db, "BEGIN")
	mustExec(t, db, "INSERT INTO src VALUES (2)")
	mustExec(t, db, "COMMIT")
	if n := db.replicationMgr.GetStatus().CurrentMaster - base; n != 1 {
		t.Fatalf("replicated %d statements, want 1", n)
	}
}

func TestTxnEndDeadlockRollback(t *testing.T) {
	db := openRegressionDB(t)
	defer db.Close()
	ctx := context.Background()
	mustExec(t, db, "CREATE TABLE acct (id INTEGER PRIMARY KEY,v INTEGER)")
	mustExec(t, db, "INSERT INTO acct VALUES (1,0),(2,0)")
	mustExec(t, db, "BEGIN")
	id := db.catalog.CurrentTransactionID()
	mustExec(t, db, "CREATE TABLE scratch (id INTEGER PRIMARY KEY)")
	if _, ok := db.txnSchemaDDL.Load(id); !ok {
		t.Fatal("missing schema marker before deadlock")
	}
	mustExec(t, db, "UPDATE acct SET v=2 WHERE id=2")
	w := newTxWorker(t)
	done := w.run(func() error {
		defer db.AbortConnTransaction()
		for _, q := range []string{"BEGIN", "UPDATE acct SET v=1 WHERE id=1", "UPDATE acct SET v=1 WHERE id=2"} {
			if _, err := db.Exec(ctx, q); err != nil {
				return err
			}
		}
		return nil
	})
	// Close the cycle only after the other transaction has registered its wait.
	for db.catalog.RowLockStats()["Innodb_row_lock_current_waits"] == 0 {
		select {
		case err := <-done:
			t.Fatalf("worker finished before waiting: %v", err)
		default:
			runtime.Gosched()
		}
	}
	_, err := db.Exec(ctx, "UPDATE acct SET v=2 WHERE id=1")
	if !errors.Is(err, catalog.ErrDeadlock) || db.catalog.IsTransactionActive() {
		db.AbortConnTransaction()
		<-done
		t.Fatalf("expected full deadlock rollback, got %v", err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if _, ok := db.txnSchemaDDL.Load(id); ok {
		t.Fatalf("deadlock victim %d retained schema marker", id)
	}
}
