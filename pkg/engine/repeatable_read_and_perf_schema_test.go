package engine

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
)

func TestSessionRepeatableReadIsolationAndPerformanceSchemaThreads(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "rr.cdb"), EmbeddedOptions())
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	sess := NewSession()
	sess.SetProcessList(func() [][]interface{} {
		return [][]interface{}{{int64(7), "app", "127.0.0.1:50000", "main", "Query", int64(1), "executing", "SELECT 1"}}
	})
	ctx := WithSession(context.Background(), sess)

	if _, err := db.Exec(ctx, "CREATE TABLE accounts (id INTEGER PRIMARY KEY, bal INTEGER)"); err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO accounts VALUES (1, 100)"); err != nil {
		t.Fatalf("insert: %v", err)
	}

	// Verify performance_schema.threads works and exposes live connection info.
	var (
		threadID int64
		name     string
		typ      string
		procID   int64
		procUser string
	)
	if err := db.QueryRow(ctx, "SELECT THREAD_ID, NAME, TYPE, PROCESSLIST_ID, PROCESSLIST_USER FROM performance_schema.threads").Scan(&threadID, &name, &typ, &procID, &procUser); err != nil {
		t.Fatalf("performance_schema.threads query failed: %v", err)
	}
	if threadID != 7 || name != "thread/sql/one_connection" || typ != "FOREGROUND" || procID != 7 || procUser != "app" {
		t.Fatalf("unexpected performance_schema.threads row: %d %q %q %d %q", threadID, name, typ, procID, procUser)
	}

	// Enable REPEATABLE READ for the session and verify @@transaction_isolation.
	if _, err := db.Exec(ctx, "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ"); err != nil {
		t.Fatalf("SET SESSION TRANSACTION ISOLATION LEVEL: %v", err)
	}
	var iso string
	if err := db.QueryRow(ctx, "SELECT @@transaction_isolation").Scan(&iso); err != nil {
		t.Fatalf("SELECT @@transaction_isolation: %v", err)
	}
	if iso != "REPEATABLE-READ" {
		t.Fatalf("@@transaction_isolation = %q, want REPEATABLE-READ", iso)
	}

	// Start a REPEATABLE READ transaction and read bal=100.
	if _, err := db.Exec(ctx, "BEGIN"); err != nil {
		t.Fatalf("BEGIN: %v", err)
	}
	var bal1 int64
	if err := db.QueryRow(ctx, "SELECT bal FROM accounts WHERE id = 1").Scan(&bal1); err != nil {
		t.Fatalf("first read: %v", err)
	}
	if bal1 != 100 {
		t.Fatalf("first read = %d, want 100", bal1)
	}

	// Another session commits an UPDATE bal=999 concurrently.
	var wg sync.WaitGroup
	wg.Add(1)
	var updateErr error
	go func() {
		defer wg.Done()
		otherCtx := WithSession(context.Background(), NewSession())
		_, updateErr = db.Exec(otherCtx, "UPDATE accounts SET bal = 999 WHERE id = 1")
	}()
	wg.Wait()
	if updateErr != nil {
		t.Fatalf("concurrent update: %v", updateErr)
	}

	// Second read inside REPEATABLE READ transaction MUST still see snapshot value 100!
	var bal2 int64
	if err := db.QueryRow(ctx, "SELECT bal FROM accounts WHERE id = 1").Scan(&bal2); err != nil {
		t.Fatalf("second read: %v", err)
	}
	if bal2 != 100 {
		t.Fatalf("REPEATABLE READ broken: second read saw %d instead of snapshot 100", bal2)
	}

	// SET TRANSACTION (no scope) inside active txn must fail with 1568.
	if _, err := db.Exec(ctx, "SET TRANSACTION ISOLATION LEVEL READ COMMITTED"); err == nil {
		t.Fatal("expected SET TRANSACTION inside active txn to fail")
	}

	if _, err := db.Exec(ctx, "COMMIT"); err != nil {
		t.Fatalf("COMMIT: %v", err)
	}

	// After COMMIT, a new read sees the committed 999.
	var bal3 int64
	if err := db.QueryRow(ctx, "SELECT bal FROM accounts WHERE id = 1").Scan(&bal3); err != nil {
		t.Fatalf("post-commit read: %v", err)
	}
	if bal3 != 999 {
		t.Fatalf("post-commit read = %d, want 999", bal3)
	}
}
