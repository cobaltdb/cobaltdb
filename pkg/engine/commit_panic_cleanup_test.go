package engine

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/replication"
)

func TestCommitPanicCleanup(t *testing.T) {
	db := openRegressionDB(t)
	defer db.Close()
	db.replicationMgr = replication.NewManager(&replication.Config{Role: replication.RoleMaster, Mode: replication.ModeAsync})
	defer func() { db.replicationMgr = nil }()
	defer db.AbortConnTransaction()
	mustExec(t, db, "CREATE TABLE src (id INTEGER PRIMARY KEY)")
	base := db.replicationMgr.GetStatus().CurrentMaster
	mustExec(t, db, "BEGIN")
	id := db.catalog.CurrentTransactionID()
	mustExec(t, db, "CREATE TABLE scratch (n INTEGER)")
	mustExec(t, db, "SAVEPOINT s")
	mustExec(t, db, "INSERT INTO src VALUES (1)")

	func() {
		previous := commitWindowPanicHook
		defer func() { commitWindowPanicHook = previous }()
		commitWindowPanicHook = func() { panic("commit cleanup probe") }
		_, err := db.Exec(context.Background(), "COMMIT")
		if err == nil || !strings.Contains(err.Error(), "internal error in Exec: commit cleanup probe") {
			t.Fatalf("expected original panic at Exec boundary, got %v", err)
		}
	}()

	// Probe before issuing another replicated write so a regression fails immediately.
	if !db.replOrderMu.TryLock() {
		t.Fatal("commit retained replication order lock")
	}
	db.replOrderMu.Unlock()
	if db.catalog.IsTransactionActive() {
		t.Fatal("failed commit left a transaction open")
	}
	if _, ok := db.txnSchemaDDL.Load(id); ok {
		t.Errorf("transaction %d retained schema marker", id)
	}
	db.replMu.Lock()
	_, retained := db.replTxns[id]
	db.replMu.Unlock()
	if retained {
		t.Errorf("transaction %d retained replication buffer", id)
	}

	// Reuse both the DDL name and primary key from the failed transaction.
	mustExec(t, db, "BEGIN")
	mustExec(t, db, "CREATE TABLE scratch (n INTEGER)")
	mustExec(t, db, "INSERT INTO src VALUES (1)")
	mustExec(t, db, "COMMIT")
	if n := db.replicationMgr.GetStatus().CurrentMaster - base; n != 2 {
		t.Fatalf("replicated %d statements, want only the two from the second transaction", n)
	}
}
