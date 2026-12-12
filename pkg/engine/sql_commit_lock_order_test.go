package engine

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestSQLCommitAndSnapshotLockOrderNoDeadlock(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(filepath.Join(dir, "lockorder.cdb"), &Options{
		CoreStorage: CoreStorage{
			CacheSize:  128,
			WALEnabled: BoolPtr(true),
		},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)"); err != nil {
		t.Fatalf("create table: %v", err)
	}

	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)

	// Goroutine 1: repeated SQL BEGIN/INSERT/COMMIT (takes replCaptureMu.RLock -> flushMu.RLock)
	go func() {
		defer wg.Done()
		for i := 1; i <= 40; i++ {
			if _, err := db.Exec(ctx, "BEGIN"); err != nil {
				t.Errorf("BEGIN %d: %v", i, err)
				return
			}
			if _, err := db.Exec(ctx, "INSERT INTO t VALUES (?, ?)", i, i*10); err != nil {
				t.Errorf("INSERT %d: %v", i, err)
				_, _ = db.Exec(ctx, "ROLLBACK")
				return
			}
			if _, err := db.Exec(ctx, "COMMIT"); err != nil {
				t.Errorf("COMMIT %d: %v", i, err)
				return
			}
		}
	}()

	// Goroutine 2: repeated exclusive replCaptureMu -> flushMu (mirrors createReplicationSnapshot)
	go func() {
		defer wg.Done()
		for i := 0; i < 40; i++ {
			db.replCaptureMu.Lock()
			db.flushMu.Lock()
			db.flushMu.Unlock()
			db.replCaptureMu.Unlock()
		}
	}()

	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("deadlock detected between SQL COMMIT and replCaptureMu/flushMu")
	}
}

func TestNoWALCheckpointCommitsRollbackJournal(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "nowal.cdb")
	db, err := Open(dbPath, &Options{
		CoreStorage: CoreStorage{
			CacheSize:  64,
			WALEnabled: BoolPtr(false),
		},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT)"); err != nil {
		t.Fatalf("create: %v", err)
	}
	for i := 1; i <= 50; i++ {
		if _, err := db.Exec(ctx, "INSERT INTO t VALUES (?, 'payload-data-for-journal')", i); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	// Rollback journal should be removed or truncated to 0 after FlushConsistentImage.
	if fi, err := os.Stat(dbPath + "-journal"); err == nil && fi.Size() > 0 {
		t.Fatalf("expected rollback journal to be empty/removed after no-WAL Checkpoint, got size %d", fi.Size())
	}
}
