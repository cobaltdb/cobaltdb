package storage_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

// syncGate holds every WAL fsync while armed, until released.
type syncGate struct {
	armed   atomic.Bool
	once    sync.Once
	entered chan struct{}
	release chan struct{}
}

type gatedWALFile struct {
	*os.File
	gate *syncGate
}

func (f *gatedWALFile) Sync() error {
	if f.gate.armed.Load() {
		f.gate.once.Do(func() { close(f.gate.entered) })
		<-f.gate.release
	}
	return f.File.Sync()
}

// A commit used to hold its commit-shard and version-shard locks while it
// waited for its WAL fsync, so a second commit to the same row queued
// behind the first commit's fsync before it could even log its own
// record. Commits now log and apply under their locks and wait for
// durability after releasing them: while the first commit's fsync is held,
// the second one applies too (both still return only after a sync).
func TestCommitDoesNotHoldLocksThroughFsync(t *testing.T) {
	gate := &syncGate{entered: make(chan struct{}), release: make(chan struct{})}
	restore := storage.SetWALOpenFileForTest(func(path string, flag int, perm os.FileMode) (storage.WALFile, error) {
		f, err := os.OpenFile(path, flag, perm) // #nosec G304 -- test temp dir
		if err != nil {
			return nil, err
		}
		return &gatedWALFile{File: f, gate: gate}, nil
	})
	defer restore()

	db, err := engine.Open(filepath.Join(t.TempDir(), "fsync_lock.db"), engine.DefaultOptions())
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	released := false
	defer func() {
		if !released {
			close(gate.release)
		}
		_ = db.Close()
	}()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
		"INSERT INTO t VALUES (1, 0)",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}

	value := func() int64 {
		t.Helper()
		rows, err := db.Query(ctx, "SELECT v FROM t WHERE id = 1")
		if err != nil {
			t.Fatalf("select: %v", err)
		}
		defer rows.Close()
		var v int64
		if !rows.Next() {
			t.Fatal("row 1 missing")
		}
		if err := rows.Scan(&v); err != nil {
			t.Fatalf("scan: %v", err)
		}
		return v
	}

	gate.armed.Store(true)
	errs := make(chan error, 2)
	update := func() {
		_, err := db.Exec(ctx, "UPDATE t SET v = v + 1 WHERE id = 1")
		errs <- err
	}
	go update()
	select {
	case <-gate.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the first commit never reached its fsync")
	}
	go update()

	deadline := time.Now().Add(5 * time.Second)
	for value() != 2 {
		if time.Now().After(deadline) {
			t.Fatalf("v = %d while the first commit's fsync is held, want 2: "+
				"the second commit waited for that fsync under the commit locks", value())
		}
		time.Sleep(5 * time.Millisecond)
	}
	select {
	case err := <-errs:
		t.Fatalf("a commit returned (%v) before its WAL record was synced", err)
	default:
	}

	gate.armed.Store(false)
	close(gate.release)
	released = true
	for i := 0; i < 2; i++ {
		if err := <-errs; err != nil {
			t.Fatalf("update: %v", err)
		}
	}
	if v := value(); v != 2 {
		t.Fatalf("v = %d after both commits, want 2", v)
	}
}

// A rollback logged a WAL record and waited for an fsync. An autocommit
// statement that finds a row locked rolls back before it waits for the
// lock, so it queued behind any commit's fsync: the flake of the test
// above (a second UPDATE of the row stayed unapplied while the first
// commit's fsync was held). A rollback logs no record for a transaction
// whose writes reach the log only with its commit, and waits for no sync.
func TestRollbackDoesNotWaitForFsync(t *testing.T) {
	gate := &syncGate{entered: make(chan struct{}), release: make(chan struct{})}
	restore := storage.SetWALOpenFileForTest(func(path string, flag int, perm os.FileMode) (storage.WALFile, error) {
		f, err := os.OpenFile(path, flag, perm) // #nosec G304 -- test temp dir
		if err != nil {
			return nil, err
		}
		return &gatedWALFile{File: f, gate: gate}, nil
	})
	defer restore()

	db, err := engine.Open(filepath.Join(t.TempDir(), "rollback_fsync.db"), engine.DefaultOptions())
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	released := false
	defer func() {
		if !released {
			close(gate.release)
		}
		_ = db.Close()
	}()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
		"INSERT INTO t VALUES (1, 0), (2, 0)",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}

	gate.armed.Store(true)
	committed := make(chan error, 1)
	go func() {
		_, err := db.Exec(ctx, "UPDATE t SET v = 1 WHERE id = 1")
		committed <- err
	}()
	select {
	case <-gate.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the commit never reached its fsync")
	}

	rolledBack := make(chan error, 1)
	go func() {
		for _, q := range []string{"BEGIN", "UPDATE t SET v = 5 WHERE id = 2", "ROLLBACK"} {
			if _, err := db.Exec(ctx, q); err != nil {
				rolledBack <- err
				return
			}
		}
		rolledBack <- nil
	}()
	select {
	case err := <-rolledBack:
		if err != nil {
			t.Fatalf("transaction: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("ROLLBACK waited for another commit's fsync")
	}

	gate.armed.Store(false)
	close(gate.release)
	released = true
	if err := <-committed; err != nil {
		t.Fatalf("update: %v", err)
	}
}

type failingSyncWALFile struct {
	*os.File
	fail *atomic.Bool
}

func (f *failingSyncWALFile) Sync() error {
	if f.fail.Load() {
		return errors.New("injected EIO")
	}
	return f.File.Sync()
}

// A commit applied before its fsync failed is reported as not durable and
// is finished (no rollback of a transaction that no longer exists, no
// "transaction already in progress" for the connection); the failed WAL
// refuses every later write until the database is reopened, and the
// reopened database recovers.
func TestCommitAfterFailedFsync(t *testing.T) {
	var fail atomic.Bool
	restore := storage.SetWALOpenFileForTest(func(path string, flag int, perm os.FileMode) (storage.WALFile, error) {
		f, err := os.OpenFile(path, flag, perm) // #nosec G304 -- test temp dir
		if err != nil {
			return nil, err
		}
		return &failingSyncWALFile{File: f, fail: &fail}, nil
	})
	defer restore()

	path := filepath.Join(t.TempDir(), "fsync_fail.db")
	db, err := engine.Open(path, engine.DefaultOptions())
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
		"INSERT INTO t VALUES (1, 0)",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}

	fail.Store(true)
	_, err = db.Exec(ctx, "UPDATE t SET v = 1 WHERE id = 1")
	if !errors.Is(err, catalog.ErrCommitNotDurable) {
		t.Fatalf("update with a failing fsync: %v, want ErrCommitNotDurable", err)
	}
	fail.Store(false)
	if _, err := db.Exec(ctx, "INSERT INTO t VALUES (2, 0)"); !errors.Is(err, storage.ErrWALFailed) {
		t.Fatalf("write after the failed fsync: %v, want ErrWALFailed", err)
	}
	if _, err := db.Exec(ctx, "BEGIN"); err != nil {
		t.Fatalf("BEGIN after the failed commit: %v", err)
	}
	_, _ = db.Exec(ctx, "ROLLBACK")
	_ = db.Close() // reports the failed WAL

	db, err = engine.Open(path, engine.DefaultOptions())
	if err != nil {
		t.Fatalf("reopen after the failed fsync: %v", err)
	}
	defer db.Close()
	rows, err := db.Query(ctx, "SELECT id, v FROM t ORDER BY id")
	if err != nil {
		t.Fatalf("select: %v", err)
	}
	defer rows.Close()
	var got []int64
	for rows.Next() {
		var id, v int64
		if err := rows.Scan(&id, &v); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got = append(got, id, v)
	}
	// The failed commit's record reached the file (only its fsync failed),
	// so it may or may not be recovered; the refused insert is not.
	if len(got) != 2 || got[0] != 1 || (got[1] != 0 && got[1] != 1) {
		t.Fatalf("rows after reopen: %v, want [1 0] or [1 1]", got)
	}
}
