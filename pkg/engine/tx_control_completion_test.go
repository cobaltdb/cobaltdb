package engine

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/replication"
)

func TestTxControlCompletionSQL(t *testing.T) {
	for _, tc := range []struct{ end, want string }{{"COMMIT", "1"}, {"ROLLBACK", "0"}} {
		t.Run(tc.end, func(t *testing.T) {
			db := openRegressionDB(t)
			defer db.Close()
			ctx := context.Background()
			mustExec(t, db, "CREATE TABLE src(id INTEGER PRIMARY KEY)")
			base := db.activeConns.Load()
			tx, err := db.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			exec := func(sql string) {
				t.Helper()
				if _, err := tx.Exec(ctx, sql); err != nil {
					t.Fatalf("%s: %v", sql, err)
				}
			}
			exec("INSERT INTO src VALUES (1)")
			exec("SAVEPOINT s")
			exec("INSERT INTO src VALUES (2)")
			exec("ROLLBACK TO s")
			canceled, cancel := context.WithCancel(ctx)
			cancel()
			if _, err := tx.Exec(canceled, tc.end); !errors.Is(err, context.Canceled) {
				t.Fatalf("expected cancellation, got %v", err)
			}
			if got := db.activeConns.Load(); got != base+1 {
				t.Fatalf("connection released early: %d", got)
			}
			exec("RELEASE SAVEPOINT s")
			tx.Park()
			exec(tc.end)
			if !tx.done.Load() || db.activeConns.Load() != base {
				t.Fatal("SQL completion did not release transaction")
			}
			if tx.Commit() == nil || tx.Rollback() == nil {
				t.Fatal("accepted repeated completion")
			}
			if db.activeConns.Load() != base {
				t.Fatal("connection released twice")
			}
			if got := scalar(t, db, "SELECT COUNT(*) FROM src"); got != tc.want {
				t.Fatalf("rows %s, want %s", got, tc.want)
			}
		})
	}
}

func TestTxControlCompletionReturningConflict(t *testing.T) {
	db := openRegressionDB(t)
	defer db.Close()
	db.replicationMgr = replication.NewManager(&replication.Config{Role: replication.RoleMaster, Mode: replication.ModeAsync})
	defer func() { db.replicationMgr = nil }()
	ctx := context.Background()
	mustExec(t, db, "CREATE TABLE src(id INTEGER PRIMARY KEY)")
	mustExec(t, db, "INSERT INTO src VALUES (1)")
	base := db.replicationMgr.GetStatus().CurrentMaster
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	id := db.catalog.CurrentTransactionID()
	for _, q := range []string{"INSERT INTO src VALUES (2)", "SAVEPOINT s"} {
		if _, err := tx.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for _, action := range []string{"ABORT", "ROLLBACK"} {
		_, err := tx.Query(ctx, "INSERT OR "+action+" INTO src VALUES (1) RETURNING id")
		if err == nil || !strings.Contains(err.Error(), "duplicate") {
			t.Fatalf("%s: expected duplicate key error, got %v", action, err)
		}
		if active := db.catalog.IsTransactionActive(); active != (action == "ABORT") {
			t.Fatalf("OR %s left active=%v", action, active)
		}
	}
	db.replMu.Lock()
	_, pending := db.replTxns[id]
	db.replMu.Unlock()
	if pending || db.replicationMgr.GetStatus().CurrentMaster != base {
		t.Fatal("rolled back writes retained or replicated")
	}
	if _, err := tx.Exec(ctx, "INSERT INTO src VALUES (3)"); !errors.Is(err, ErrTxRolledBack) {
		t.Fatalf("unexpected error after rollback: %v", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if got := scalar(t, db, "SELECT COUNT(*) FROM src"); got != "1" {
		t.Fatalf("rows %s, want 1", got)
	}
}
