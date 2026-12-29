package engine

import (
	"context"
	"testing"
)

// TestSessionStatusCountsOwnStatements: SHOW SESSION STATUS reports the
// session's own Questions and Com_* counts (SHOW STATUS counting itself),
// while SHOW GLOBAL STATUS reports the server's.
func TestSessionStatusCountsOwnStatements(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	other := WithSession(context.Background(), NewSession())
	execAll(t, db, other, "CREATE TABLE st (id INT PRIMARY KEY)")
	for i := 0; i < 3; i++ {
		queryRowsText(t, db, other, "SELECT * FROM st")
	}
	ctx := WithSession(context.Background(), NewSession())
	queryRowsText(t, db, ctx, "SELECT 1")
	queryRowsText(t, db, ctx, "SHOW COLUMNS FROM st")
	got := queryRowsText(t, db, ctx, "SHOW SESSION STATUS WHERE Variable_name IN ('Com_select', 'Com_show_fields', 'Com_show_status', 'Questions')")
	if want := "Com_select,1 Com_show_fields,1 Com_show_status,1 Questions,3"; got != want {
		t.Errorf("session status %q, want %q", got, want)
	}
	got = queryRowsText(t, db, ctx, "SHOW GLOBAL STATUS WHERE Variable_name = 'Com_select'")
	if want := "Com_select,4"; got != want {
		t.Errorf("global status %q, want %q", got, want)
	}
}
