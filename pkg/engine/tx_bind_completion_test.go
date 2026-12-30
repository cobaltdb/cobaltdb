package engine

import (
	"context"
	"errors"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/replication"
)

func TestTxBindCompletionBusyCaller(t *testing.T) {
	for _, tc := range []struct {
		name   string
		finish func(*Tx) error
	}{
		{"Commit", (*Tx).Commit},
		{"Rollback", (*Tx).Rollback},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := openRegressionDB(t)
			defer db.Close()
			db.replicationMgr = replication.NewManager(&replication.Config{Role: replication.RoleMaster, Mode: replication.ModeAsync})
			defer func() { db.replicationMgr = nil }()
			ctx := context.Background()
			mustExec(t, db, "CREATE TABLE src(id INTEGER PRIMARY KEY)")
			base := db.replicationMgr.GetStatus().CurrentMaster
			begin := func() *Tx {
				t.Helper()
				tx, err := db.Begin(ctx)
				if err != nil {
					t.Fatal(err)
				}
				return tx
			}
			exec := func(tx *Tx, q string) {
				t.Helper()
				if _, err := tx.Exec(ctx, q); err != nil {
					t.Fatalf("%s: %v", q, err)
				}
			}
			target := begin()
			id := db.catalog.CurrentTransactionID()
			exec(target, "CREATE TABLE scratch(n INTEGER)")
			exec(target, "INSERT INTO src VALUES (1)")
			target.Park()

			owner := begin()
			defer owner.Rollback()
			ownerID := db.catalog.CurrentTransactionID()
			exec(owner, "INSERT INTO src VALUES (2)")
			exec(owner, "SAVEPOINT keep")
			if err := tc.finish(target); !errors.Is(err, catalog.ErrGoroutineHasTransaction) {
				t.Fatalf("expected binding refusal, got %v", err)
			}
			if got := db.catalog.CurrentTransactionID(); got != ownerID {
				t.Fatalf("caller changed from %d to %d", ownerID, got)
			}
			if _, ok := db.txnSchemaDDL.Load(id); ok {
				t.Error("closed transaction retained schema marker")
			}
			db.replMu.Lock()
			_, retained := db.replTxns[id]
			db.replMu.Unlock()
			if retained {
				t.Error("closed transaction retained replication buffer")
			}
			exec(owner, "ROLLBACK TO keep")
			if err := owner.Commit(); err != nil {
				t.Fatal(err)
			}
			if found, err := db.catalog.UnparkTransaction(id); found || err != nil {
				t.Fatalf("closed transaction still parked: %v, %v", found, err)
			}
			if n := db.replicationMgr.GetStatus().CurrentMaster - base; n != 1 {
				t.Fatalf("replicated %d statements, want only caller insert", n)
			}
			if got := scalar(t, db, "SELECT id FROM src"); got != "2" {
				t.Fatalf("caller row: %s", got)
			}
			mustExec(t, db, "CREATE TABLE scratch(n INTEGER)")
			mustExec(t, db, "INSERT INTO src VALUES (1)")
		})
	}
}

func TestTxBindCompletionSecondBegin(t *testing.T) {
	db := openRegressionDB(t)
	defer db.Close()
	ctx := context.Background()
	mustExec(t, db, "CREATE TABLE src(id INTEGER PRIMARY KEY)")
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.Exec(ctx, "INSERT INTO src VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	before := db.activeConns.Load()
	if second, err := db.Begin(ctx); second != nil || !errors.Is(err, catalog.ErrGoroutineHasTransaction) {
		t.Fatalf("second Begin returned %v, %v", second, err)
	}
	if db.activeConns.Load() != before {
		t.Fatal("failed Begin consumed a connection")
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if got := scalar(t, db, "SELECT id FROM src"); got != "1" {
		t.Fatal(got)
	}
}
