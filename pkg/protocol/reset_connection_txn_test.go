package protocol

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// COM_RESET_CONNECTION cleared statements and session fields but left an
// open transaction in place, so the next user of a pooled connection
// inherited it and could COMMIT the previous user's writes. Reset now rolls
// the transaction back.
func TestResetConnectionRollsBackOpenTransaction(t *testing.T) {
	db, err := engine.Open(":memory:", &engine.Options{CoreStorage: engine.CoreStorage{InMemory: true}})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE t (id INT PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}

	// The connection's previous user: BEGIN and an uncommitted write, issued on
	// this goroutine exactly as the connection handler would.
	if _, err := db.Exec(ctx, "BEGIN"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO t VALUES (1)"); err != nil {
		t.Fatal(err)
	}

	c := &MySQLClient{conn: newMockConn(), server: NewMySQLServer(db, "test"), stmts: make(map[uint32]*preparedStmt)}
	if err := c.handleResetConnection(); err != nil {
		t.Fatalf("reset: %v", err)
	}

	// The next user must not be inside the old transaction.
	if _, err := db.Exec(ctx, "COMMIT"); err == nil {
		t.Fatal("COMMIT after reset succeeded: the previous user's transaction was still open")
	}
	var n int
	if err := db.QueryRow(ctx, "SELECT COUNT(*) FROM t").Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("rows after reset = %d, want 0 (uncommitted write survived)", n)
	}
}
