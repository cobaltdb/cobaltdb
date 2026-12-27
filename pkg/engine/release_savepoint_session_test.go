package engine

import "testing"

// TestReleaseSavepointWithoutTransaction pins MySQL's 1305 for RELEASE
// SAVEPOINT in a session with no transaction.
func TestReleaseSavepointWithoutTransaction(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "SAVEPOINT x")
	if _, err := db.Exec(ctx, "RELEASE SAVEPOINT x"); err == nil || err.Error() != "savepoint 'x' does not exist" {
		t.Errorf("got %v", err)
	}
}
