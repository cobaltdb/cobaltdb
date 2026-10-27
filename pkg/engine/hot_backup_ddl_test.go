package engine

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

// Schema DDL during a hot backup used to persist the catalog (catalog.Save →
// FlushAll) straight into the file being copied. The backup reported success
// with a matching checksum, yet the restored copy failed to open with
// "corrupt root page". DDL is now refused for the duration of the copy.
func TestHotBackupRefusesSchemaDDLAndStaysRestorable(t *testing.T) {
	dir := t.TempDir()
	// Default cache size: a tiny pool fills up while flushing is suspended
	// and masks the torn-copy failure this test guards.
	opts := &Options{}
	opts.Backup.Dir = filepath.Join(dir, "backups")
	db, err := Open(filepath.Join(dir, "src.db"), opts)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER, pad TEXT)"); err != nil {
		t.Fatalf("create table: %v", err)
	}
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	pad := strings.Repeat("x", 200)
	const rows = 8000
	for i := 0; i < rows; i++ {
		if _, err := tx.Exec(ctx, "INSERT INTO t VALUES (?, 0, ?)", i, pad); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}

	mgr := db.GetBackupManager()
	var once sync.Once
	var ddlErr, dmlErr error
	ran := false
	mgr.OnProgress = func(p int) {
		if p < 30 {
			return
		}
		once.Do(func() {
			ran = true
			_, dmlErr = db.Exec(ctx, "UPDATE t SET v = 1")
			_, ddlErr = db.Exec(ctx, "CREATE TABLE other (a INTEGER)")
		})
	}
	b, err := db.CreateBackup(ctx, "full")
	if err != nil {
		t.Fatalf("create backup: %v", err)
	}
	if !ran {
		t.Fatal("progress hook never reached 30%; the test did not exercise a mid-copy write")
	}
	if dmlErr != nil {
		t.Errorf("DML during hot backup failed: %v", dmlErr)
	}
	if !errors.Is(ddlErr, ErrHotBackupInProgress) {
		t.Errorf("DDL during hot backup returned %v, want ErrHotBackupInProgress", ddlErr)
	}

	// After the backup, DDL works again.
	if _, err := db.Exec(ctx, "CREATE TABLE after_backup (a INTEGER)"); err != nil {
		t.Errorf("DDL after hot backup: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	restoredPath := filepath.Join(dir, "restored.db")
	if err := mgr.Restore(ctx, b.ID, restoredPath); err != nil {
		t.Fatalf("restore: %v", err)
	}
	restored, err := Open(restoredPath, durabilityTestOptions())
	if err != nil {
		t.Fatalf("open restored backup: %v", err)
	}
	defer restored.Close()
	assertScalar(t, restored, "SELECT COUNT(*) FROM t", int64(rows))
}
