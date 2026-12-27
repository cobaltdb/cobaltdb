package engine

import (
	"strings"
	"testing"
)

// TestCommitAndChain: COMMIT/ROLLBACK AND CHAIN begin a new transaction
// with the ended one's access mode, RELEASE asks for the session's end,
// and AND CHAIN RELEASE is a syntax error, as in MySQL.
func TestCommitAndChain(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	sess := sessionFrom(ctx)
	execAll(t, db, ctx, "CREATE TABLE ch (id INT PRIMARY KEY)", "BEGIN", "INSERT INTO ch VALUES (1)",
		"COMMIT AND CHAIN", "INSERT INTO ch VALUES (2)", "ROLLBACK AND CHAIN", "INSERT INTO ch VALUES (3)",
		"ROLLBACK AND NO CHAIN")
	if got := queryRowsText(t, db, ctx, "SELECT id FROM ch"); got != "1" {
		t.Fatalf("rows %q, want 1", got)
	}
	execAll(t, db, ctx, "START TRANSACTION READ ONLY", "COMMIT AND CHAIN")
	if _, err := db.Exec(ctx, "INSERT INTO ch VALUES (4)"); err == nil || !strings.Contains(err.Error(), "read-only") {
		t.Fatalf("write in a chained read-only transaction: %v", err)
	}
	execAll(t, db, ctx, "ROLLBACK")
	if _, err := db.Exec(ctx, "COMMIT AND CHAIN RELEASE"); err == nil {
		t.Fatal("AND CHAIN RELEASE was accepted")
	}
	if sess.TakeRelease() {
		t.Fatal("release requested by a refused statement")
	}
	execAll(t, db, ctx, "COMMIT WORK AND NO CHAIN NO RELEASE", "ROLLBACK RELEASE")
	if !sess.TakeRelease() || sess.TakeRelease() {
		t.Fatal("ROLLBACK RELEASE did not ask once for the session's end")
	}
}
