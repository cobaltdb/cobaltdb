package engine

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// Schema DDL during a hot backup used to persist the catalog (catalog.Save →
// FlushAll) straight into the file being copied. The backup reported success
// with a matching checksum, yet the restored copy failed to open with
// "corrupt root page". DDL then was refused for the duration of the copy;
// it now waits for the copy to end, as MySQL's DDL waits for its backup
// lock, and runs after it.
func TestHotBackupDefersSchemaDDLAndStaysRestorable(t *testing.T) {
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
	var dmlErr error
	ddlDone := make(chan error, 1)
	var ddlEnded time.Time
	ran := false
	mgr.OnProgress = func(p int) {
		if p < 30 {
			return
		}
		once.Do(func() {
			ran = true
			_, dmlErr = db.Exec(ctx, "UPDATE t SET v = 1")
			// The DDL waits for the copy, so it runs on its own goroutine:
			// this hook runs on the backup's.
			go func() {
				_, err := db.Exec(ctx, "CREATE TABLE other (a INTEGER)")
				ddlEnded = time.Now()
				ddlDone <- err
			}()
			time.Sleep(50 * time.Millisecond)
		})
	}
	b, err := db.CreateBackup(ctx, "full")
	if err != nil {
		t.Fatalf("create backup: %v", err)
	}
	backupEnded := time.Now()
	if !ran {
		t.Fatal("progress hook never reached 30%; the test did not exercise a mid-copy write")
	}
	if dmlErr != nil {
		t.Errorf("DML during hot backup failed: %v", dmlErr)
	}
	select {
	case err := <-ddlDone:
		if err != nil {
			t.Errorf("DDL issued during the hot backup failed: %v", err)
		}
		if ddlEnded.Before(backupEnded.Add(-time.Second)) {
			t.Errorf("DDL finished %v before the backup ended", backupEnded.Sub(ddlEnded))
		}
	case <-time.After(30 * time.Second):
		t.Fatal("DDL issued during the hot backup never finished")
	}
	assertScalar(t, db, "SELECT COUNT(*) FROM other", int64(0))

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
	// The deferred DDL ran after the copy: the backup does not have it.
	if _, err := restored.Query(ctx, "SELECT COUNT(*) FROM other"); err == nil {
		t.Error("the restored backup has the table created after it")
	}
}

// DDL waits for a hot backup only so long (hotBackupDDLWait), and a canceled
// statement stops waiting.
func TestHotBackupDDLWaitEnds(t *testing.T) {
	dir := t.TempDir()
	opts := &Options{}
	opts.Backup.Dir = filepath.Join(dir, "backups")
	db, err := Open(filepath.Join(dir, "src.db"), opts)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE t (id INTEGER PRIMARY KEY, pad TEXT)"); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2000; i++ {
		if _, err := tx.Exec(ctx, "INSERT INTO t VALUES (?, ?)", i, strings.Repeat("x", 200)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	defer func(d time.Duration) { hotBackupDDLWait = d }(hotBackupDDLWait)
	hotBackupDDLWait = 100 * time.Millisecond
	mgr := db.GetBackupManager()
	var once sync.Once
	var timedOut, canceled error
	mgr.OnProgress = func(p int) {
		once.Do(func() {
			_, timedOut = db.Exec(ctx, "CREATE TABLE late (a INTEGER)")
			cctx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
			defer cancel()
			_, canceled = db.Exec(cctx, "CREATE TABLE later (a INTEGER)")
		})
	}
	if _, err := db.CreateBackup(ctx, "full"); err != nil {
		t.Fatalf("create backup: %v", err)
	}
	if !errors.Is(timedOut, ErrHotBackupInProgress) {
		t.Errorf("DDL past the wait returned %v, want ErrHotBackupInProgress", timedOut)
	}
	if !errors.Is(canceled, context.DeadlineExceeded) {
		t.Errorf("canceled DDL returned %v, want its context's error", canceled)
	}
}
