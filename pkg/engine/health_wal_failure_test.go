package engine

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
)

// HealthCheck reports a failed write-ahead log: every later commit fails
// until the database is reopened.
func TestHealthCheckReportsFailedWAL(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "h.cb"), DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(context.Background(), "CREATE TABLE t (id INT PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	if err := db.HealthCheck(); err != nil {
		t.Fatalf("healthy database: %v", err)
	}
	_ = db.wal.Fail(errors.New("write: no space left on device"))
	if _, err := db.Exec(context.Background(), "INSERT INTO t VALUES (1)"); err == nil {
		t.Fatal("a commit succeeded on a failed WAL")
	}
	if err := db.HealthCheck(); err == nil || !strings.Contains(err.Error(), "no space left") {
		t.Fatalf("HealthCheck after the WAL failed: %v", err)
	}
	if db.IsHealthy() {
		t.Fatal("IsHealthy after the WAL failed")
	}
}

// CheckpointWarning reports checkpoints failing since the last success and
// clears once one succeeds.
func TestCheckpointWarningTracksFailures(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "c.cb"), DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if w := db.CheckpointWarning(); w != "" {
		t.Fatalf("fresh database: %q", w)
	}
	db.noteCheckpoint(errors.New("write: file too large"))
	db.noteCheckpoint(errors.New("write: file too large"))
	if w := db.CheckpointWarning(); !strings.Contains(w, "2 checkpoint(s) failed") || !strings.Contains(w, "file too large") {
		t.Fatalf("after two failures: %q", w)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if w := db.CheckpointWarning(); w != "" {
		t.Fatalf("after a successful checkpoint: %q", w)
	}
}
