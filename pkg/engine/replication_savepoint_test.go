package engine

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/replication"
)

func TestReplicationSavepoint(t *testing.T) {
	for _, tc := range []struct {
		name       string
		statements []string
		wantWrites uint64
	}{
		{"rollback", []string{"SAVEPOINT MiXeD", "INSERT INTO repl_owner VALUES (1)", "ROLLBACK TO mixed"}, 0},
		{"replace", []string{"SAVEPOINT MiXeD", "INSERT INTO repl_owner VALUES (1)", "SAVEPOINT mixed", "INSERT INTO repl_owner VALUES (2)", "ROLLBACK TO MiXeD"}, 1},
		{"same offset", []string{"SAVEPOINT a", "SAVEPOINT b", "SAVEPOINT c", "RELEASE SAVEPOINT B", "ROLLBACK TO a"}, 0},
		{"release", []string{"SAVEPOINT a", "INSERT INTO repl_owner VALUES (1)", "SAVEPOINT b", "RELEASE SAVEPOINT A", "INSERT INTO repl_owner VALUES (2)", "ROLLBACK TO b"}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, err := Open(":memory:", nil)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			mgr := replication.NewManager(&replication.Config{Role: replication.RoleMaster, Mode: replication.ModeAsync})
			db.replicationMgr = mgr
			defer func() { db.replicationMgr = nil }()
			exec := func(sql string) {
				t.Helper()
				if _, err := db.Exec(context.Background(), sql); err != nil {
					t.Fatalf("%s: %v", sql, err)
				}
			}
			exec("CREATE TABLE repl_owner (id INTEGER PRIMARY KEY)")
			base := mgr.GetStatus().CurrentMaster
			exec("BEGIN")
			for _, stmt := range tc.statements {
				exec(stmt)
			}
			id := db.catalog.CurrentTransactionID()
			db.replMu.Lock()
			buf := db.replTxns[id]
			var marks int
			if buf != nil {
				marks = len(buf.savepoints)
			}
			db.replMu.Unlock()
			if marks != 1 {
				t.Errorf("got %d replication savepoints, want 1", marks)
			}
			exec("COMMIT")
			if writes := mgr.GetStatus().CurrentMaster - base; writes != tc.wantWrites {
				t.Errorf("replicated %d statements, want %d", writes, tc.wantWrites)
			}
		})
	}
}
