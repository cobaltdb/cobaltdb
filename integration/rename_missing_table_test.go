package integration

import (
	"strings"
	"testing"
)

// RENAME TABLE a TO b, nope TO c fails naming the missing table, as
// MySQL's 1146 does ('nope'); the error named the first table. The
// statement is undone as a whole.
func TestRenameTableNamesMissingTable(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE ra (id INT)")
	_, err := db.Exec(ctx, "RENAME TABLE ra TO rb, nope TO r4")
	if err == nil || !strings.Contains(err.Error(), "'nope'") || strings.Contains(err.Error(), "'ra'") {
		t.Fatalf("error = %v, want one naming 'nope'", err)
	}
	if got := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM ra"); got != "0" {
		t.Errorf("ra after the failed rename: %q", got)
	}
	_, err = db.Exec(ctx, "RENAME TABLE ra TO rb, rb TO rc, rb TO rd")
	if err == nil || !strings.Contains(err.Error(), "'rb'") {
		t.Errorf("error = %v, want one naming 'rb'", err)
	}
}
