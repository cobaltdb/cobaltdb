package engine

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

// An encrypted database derives its page key from the operator's key and a
// random salt kept in the "<db>.salt" sidecar. Backups used to copy only the
// data file and WAL, so a restore — once the source and its sidecar were gone —
// failed with "message authentication failed" even with the right key.
func TestEncryptedBackupRestoresWithoutSourceSalt(t *testing.T) {
	dir := t.TempDir()
	sourcePath := filepath.Join(dir, "source.db")
	opts := DefaultOptions()
	opts.Security.EncryptionKey = []byte("0123456789abcdef0123456789abcdef")
	opts.Backup.Dir = filepath.Join(dir, "backups")
	opts.Scheduler.EnableScheduler = false

	db, err := Open(sourcePath, opts)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE items (id INT PRIMARY KEY)"); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO items VALUES (1)"); err != nil {
		t.Fatalf("insert: %v", err)
	}
	b, err := db.CreateBackup(ctx, "full")
	if err != nil {
		t.Fatalf("create backup: %v", err)
	}
	mgr := db.GetBackupManager()
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	// Lose the source database entirely, sidecar included.
	for _, suffix := range []string{"", ".wal", ".salt"} {
		if err := os.Remove(sourcePath + suffix); err != nil && !os.IsNotExist(err) {
			t.Fatalf("remove source%s: %v", suffix, err)
		}
	}

	target := filepath.Join(dir, "restored.db")
	if err := mgr.Restore(ctx, b.ID, target); err != nil {
		t.Fatalf("restore: %v", err)
	}
	restored, err := Open(target, opts)
	if err != nil {
		t.Fatalf("open restored encrypted backup with the original key: %v", err)
	}
	defer restored.Close()
	assertScalar(t, restored, "SELECT COUNT(*) FROM items", int64(1))
}
