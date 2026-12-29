package main

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/binlog"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

func TestCLIBinlogApplyDirAndSegment(t *testing.T) {
	dir := t.TempDir()
	primaryPath := filepath.Join(dir, "primary.db")
	replicaPath := filepath.Join(dir, "replica.db")
	binlogDir := filepath.Join(dir, "binlog")

	primary, err := engine.Open(primaryPath, nil)
	if err != nil {
		t.Fatalf("open primary: %v", err)
	}
	bw, err := binlog.OpenWriter(binlog.Config{
		Dir:        binlogDir,
		BaseName:   "binlog",
		ServerID:   1,
		ServerUUID: primary.ServerUUID(),
	})
	if err != nil {
		_ = primary.Close()
		t.Fatalf("OpenWriter: %v", err)
	}
	primary.SetBinlogWriter(bw)

	ctx := context.Background()
	ddl := `CREATE TABLE notes (id INT PRIMARY KEY, body VARCHAR(64))`
	if _, err := primary.Exec(ctx, ddl); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := bw.WriteQuery("app", ddl, time.Now().UTC()); err != nil {
		t.Fatalf("WriteQuery: %v", err)
	}
	if _, err := primary.Exec(ctx, `INSERT INTO notes VALUES (1, 'first')`); err != nil {
		t.Fatalf("INSERT 1: %v", err)
	}
	if _, err := primary.FlushCommittedBinlogRows("app"); err != nil {
		t.Fatalf("flush 1: %v", err)
	}
	if _, err := primary.Exec(ctx, `INSERT INTO notes VALUES (2, 'second')`); err != nil {
		t.Fatalf("INSERT 2: %v", err)
	}
	if _, err := primary.FlushCommittedBinlogRows("app"); err != nil {
		t.Fatalf("flush 2: %v", err)
	}
	primary.SetBinlogWriter(nil)
	_ = bw.Close()
	_ = primary.Close()

	// Replay via CLI binlog-apply -binlog-dir.
	executed, err := runBinlogApplyCommand([]string{"-binlog-dir", binlogDir}, replicaPath, false)
	if err != nil {
		t.Fatalf("runBinlogApplyCommand: %v", err)
	}
	if executed.String() == "" {
		t.Fatal("expected non-empty executed GTID set")
	}

	// Idempotent replay with -executed-gtid must succeed cleanly.
	executed2, err := runBinlogApplyCommand([]string{"-binlog-dir", binlogDir, "-executed-gtid", executed.String()}, replicaPath, false)
	if err != nil {
		t.Fatalf("idempotent runBinlogApplyCommand: %v", err)
	}
	if executed2.String() != executed.String() {
		t.Fatalf("GTID mismatch: %q vs %q", executed2.String(), executed.String())
	}

	// Verify replica rows.
	replica, err := engine.Open(replicaPath, nil)
	if err != nil {
		t.Fatalf("open replica: %v", err)
	}
	defer func() { _ = replica.Close() }()
	var count int
	if err := replica.QueryRow(ctx, `SELECT COUNT(*) FROM notes`).Scan(&count); err != nil {
		t.Fatalf("COUNT: %v", err)
	}
	if count != 2 {
		t.Fatalf("replica count = %d, want 2", count)
	}

	// Argument validation checks.
	if _, err := runBinlogApplyCommand(nil, replicaPath, false); err == nil {
		t.Error("expected usage error when neither -binlog-dir nor -segment is set")
	}
	if _, err := runBinlogApplyCommand([]string{"-binlog-dir", binlogDir}, ":memory:", true); err == nil {
		t.Error("expected error for in-memory database")
	}
}
