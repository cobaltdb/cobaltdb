package main

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/binlog"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
)

func TestCLIBinlogSyncLiveTCP(t *testing.T) {
	dir := t.TempDir()
	primaryPath := filepath.Join(dir, "primary.db")
	replicaPath := filepath.Join(dir, "replica.db")
	binlogDir := filepath.Join(dir, "binlog")

	primary, err := engine.Open(primaryPath, nil)
	if err != nil {
		t.Fatalf("open primary: %v", err)
	}
	defer func() { _ = primary.Close() }()

	bw, err := binlog.OpenWriter(binlog.Config{
		Dir:        binlogDir,
		BaseName:   "binlog",
		ServerID:   1,
		ServerUUID: primary.ServerUUID(),
	})
	if err != nil {
		t.Fatalf("OpenWriter: %v", err)
	}
	defer func() { _ = bw.Close() }()
	primary.SetBinlogWriter(bw)
	defer primary.SetBinlogWriter(nil)

	ctx := context.Background()
	ddl := `CREATE TABLE tasks (id INT PRIMARY KEY, title VARCHAR(64))`
	if _, err := primary.Exec(ctx, ddl); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := bw.WriteQuery("app", ddl, time.Now().UTC()); err != nil {
		t.Fatalf("WriteQuery: %v", err)
	}
	for _, sql := range []string{
		`INSERT INTO tasks VALUES (1, 'sync-me')`,
		`INSERT INTO tasks VALUES (2, 'sync-too')`,
	} {
		if _, err := primary.Exec(ctx, sql); err != nil {
			t.Fatalf("%q: %v", sql, err)
		}
		if _, err := primary.FlushCommittedBinlogRows("app"); err != nil {
			t.Fatalf("flush %q: %v", sql, err)
		}
	}

	srv := protocol.NewMySQLServer(primary, "8.4.6-CobaltDB")
	srv.SetBinlogDir(binlogDir)
	srv.SetBinlogWriter(bw)
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatalf("Listen: %v", err)
	}
	defer func() { _ = srv.Close() }()

	executed, err := runBinlogSyncCommand([]string{"-source", srv.Addr().String(), "-user", "root", "-server-id", "9"}, replicaPath, false)
	if err != nil {
		t.Fatalf("runBinlogSyncCommand: %v", err)
	}
	if executed.String() == "" {
		t.Fatal("expected non-empty executed GTID set")
	}

	// Idempotent second sync with -executed-gtid must succeed cleanly.
	executed2, err := runBinlogSyncCommand([]string{"-source", srv.Addr().String(), "-user", "root", "-executed-gtid", executed.String()}, replicaPath, false)
	if err != nil {
		t.Fatalf("second runBinlogSyncCommand: %v", err)
	}
	if executed2.String() != executed.String() {
		t.Fatalf("GTID mismatch: %q vs %q", executed2.String(), executed.String())
	}

	replica, err := engine.Open(replicaPath, nil)
	if err != nil {
		t.Fatalf("open replica: %v", err)
	}
	defer func() { _ = replica.Close() }()
	var count int
	if err := replica.QueryRow(ctx, `SELECT COUNT(*) FROM tasks`).Scan(&count); err != nil {
		t.Fatalf("COUNT: %v", err)
	}
	if count != 2 {
		t.Fatalf("replica count = %d, want 2", count)
	}

	// Argument validation.
	if _, err := runBinlogSyncCommand(nil, replicaPath, false); err == nil {
		t.Error("expected usage error when -source is omitted")
	}
	if _, err := runBinlogSyncCommand([]string{"-source", srv.Addr().String()}, ":memory:", true); err == nil {
		t.Error("expected error for in-memory database")
	}
}
