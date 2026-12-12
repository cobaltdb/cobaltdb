package engine

import (
	"context"
	"path/filepath"
	"testing"
)

func TestExplicitTxnDDL_DeferredPersistUntilCommit(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "txn_ddl.cdb")

	db, err := Open(dbPath, EmbeddedOptions())
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	ctx := context.Background()

	// 1. Explicit transaction creating a table then rolling back must NOT persist it.
	tx1, err := db.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin 1: %v", err)
	}
	tid1 := tx1.txn.ID
	if _, err := tx1.Exec(ctx, "CREATE TABLE uncommitted_tbl (id INTEGER PRIMARY KEY)"); err != nil {
		t.Fatalf("CREATE TABLE in tx1: %v", err)
	}
	if _, pending := db.txnSchemaDDL.Load(tid1); !pending {
		t.Fatal("expected explicit-txn DDL to be marked deferred in txnSchemaDDL")
	}
	if err := tx1.Rollback(); err != nil {
		t.Fatalf("Rollback tx1: %v", err)
	}
	if _, pending := db.txnSchemaDDL.Load(tid1); pending {
		t.Fatal("expected Rollback to clear txnSchemaDDL")
	}

	// 2. Explicit transaction creating a table and committing MUST persist it across reopen.
	tx2, err := db.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin 2: %v", err)
	}
	if _, err := tx2.Exec(ctx, "CREATE TABLE committed_tbl (id INTEGER PRIMARY KEY, name TEXT)"); err != nil {
		t.Fatalf("CREATE TABLE in tx2: %v", err)
	}
	if err := tx2.Commit(); err != nil {
		t.Fatalf("Commit tx2: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	db2, err := Open(dbPath, EmbeddedOptions())
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer func() { _ = db2.Close() }()

	if _, err := db2.Query(ctx, "SELECT * FROM uncommitted_tbl"); err == nil {
		t.Fatal("rolled-back uncommitted_tbl survived reopen")
	}
	rows, err := db2.Query(ctx, "SELECT * FROM committed_tbl")
	if err != nil {
		t.Fatalf("committed_tbl missing after reopen: %v", err)
	}
	_ = rows.Close()
}
