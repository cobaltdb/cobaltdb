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
