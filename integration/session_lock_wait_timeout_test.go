package integration

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestSessionLockWaitTimeout pins MySQL's SET SESSION
// innodb_lock_wait_timeout: a statement waiting for another transaction's
// row lock fails with 1205 after the session's timeout; the setting was
// ignored, so every such wait lasted the server's 50 seconds.
func TestSessionLockWaitTimeout(t *testing.T) {
	db, err := engine.Open(filepath.Join(t.TempDir(), "lw.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	base := context.Background()
	mustExec(t, db, base, "CREATE TABLE lk (id INT PRIMARY KEY, v INT)")
	mustExec(t, db, base, "INSERT INTO lk VALUES (1, 10)")

	locked, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		ctx := engine.WithSession(base, engine.NewSession())
		if _, err := db.Exec(ctx, "BEGIN"); err != nil {
			t.Error(err)
			close(locked)
			return
		}
		if _, err := db.Exec(ctx, "UPDATE lk SET v = v + 1 WHERE id = 1"); err != nil {
			t.Error(err)
		}
		close(locked)
		<-release
		_, _ = db.Exec(ctx, "ROLLBACK")
	}()
	<-locked
	ctx := engine.WithSession(base, engine.NewSession())
	mustExec(t, db, ctx, "SET SESSION innodb_lock_wait_timeout = 1")
	if got := rowsToStr(t, db, ctx, "SELECT @@innodb_lock_wait_timeout"); got != "1" {
		t.Errorf("@@innodb_lock_wait_timeout = %s", got)
	}
	mustExec(t, db, ctx, "BEGIN")
	start := time.Now()
	_, err = db.Exec(ctx, "UPDATE lk SET v = v + 1 WHERE id = 1")
	elapsed := time.Since(start)
	_, _ = db.Exec(ctx, "ROLLBACK")
	close(release)
	<-done
	if !errors.Is(err, catalog.ErrLockWaitTimeout) {
		t.Fatalf("err = %v, want lock wait timeout", err)
	}
	if elapsed < 900*time.Millisecond || elapsed > 10*time.Second {
		t.Errorf("waited %v, want about 1s", elapsed)
	}
}

// TestSharedRowLocks pins MySQL's SELECT ... FOR SHARE (LOCK IN SHARE
// MODE): readers holding shared locks do not block each other, a writer
// waits for them (1205 here), FOR UPDATE NOWAIT fails on them (3572), and
// FOR SHARE NOWAIT fails on another transaction's FOR UPDATE. FOR SHARE
// took no locks at all.
func TestSharedRowLocks(t *testing.T) {
	db, err := engine.Open(filepath.Join(t.TempDir(), "sh.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	base := context.Background()
	mustExec(t, db, base, "CREATE TABLE lk (id INT PRIMARY KEY, v INT)")
	mustExec(t, db, base, "INSERT INTO lk VALUES (1, 10), (2, 20)")

	held, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		ctx := engine.WithSession(base, engine.NewSession())
		mustExec(t, db, ctx, "BEGIN")
		if got := rowsToStr(t, db, ctx, "SELECT v FROM lk WHERE id = 1 FOR SHARE"); got != "10" {
			t.Errorf("A FOR SHARE = %s", got)
		}
		if got := rowsToStr(t, db, ctx, "SELECT v FROM lk WHERE id = 2 FOR UPDATE"); got != "20" {
			t.Errorf("A FOR UPDATE = %s", got)
		}
		close(held)
		<-release
		_, _ = db.Exec(ctx, "ROLLBACK")
	}()
	<-held
	ctx := engine.WithSession(base, engine.NewSession())
	mustExec(t, db, ctx, "SET SESSION innodb_lock_wait_timeout = 1")
	mustExec(t, db, ctx, "BEGIN")
	if got := rowsToStr(t, db, ctx, "SELECT v FROM lk WHERE id = 1 LOCK IN SHARE MODE"); got != "10" {
		t.Errorf("B shared read = %s", got)
	}
	if _, err := db.Query(ctx, "SELECT v FROM lk WHERE id = 1 FOR UPDATE NOWAIT"); !errors.Is(err, catalog.ErrLockNowait) {
		t.Errorf("B FOR UPDATE NOWAIT on a shared row: err = %v", err)
	}
	if _, err := db.Query(ctx, "SELECT v FROM lk WHERE id = 2 FOR SHARE NOWAIT"); !errors.Is(err, catalog.ErrLockNowait) {
		t.Errorf("B FOR SHARE NOWAIT on an exclusive row: err = %v", err)
	}
	if _, err := db.Exec(ctx, "UPDATE lk SET v = 11 WHERE id = 1"); !errors.Is(err, catalog.ErrLockWaitTimeout) {
		t.Errorf("B UPDATE of a row A shares: err = %v, want lock wait timeout", err)
	}
	_, _ = db.Exec(ctx, "ROLLBACK")
	close(release)
	<-done
	// Once A is gone the row is free.
	mustExec(t, db, ctx, "UPDATE lk SET v = 12 WHERE id = 1")
}
