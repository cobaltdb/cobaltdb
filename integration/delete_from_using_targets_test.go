package integration

import (
	"strings"
	"testing"
)

// TestDeleteFromTargetsUsing pins MySQL's second multi-table DELETE
// form, `DELETE FROM a[.*], b[.*] USING <tables> [WHERE ...]`, which
// deletes from the listed tables like `DELETE a, b FROM <tables>`. The
// parser refused a target list after DELETE FROM.
func TestDeleteFromTargetsUsing(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	for _, s := range []string{
		"CREATE TABLE d1 (a INT PRIMARY KEY)",
		"CREATE TABLE d2 (a INT PRIMARY KEY)",
		"INSERT INTO d1 VALUES (1), (2), (3)",
		"INSERT INTO d2 VALUES (2), (3), (4)",
		"DELETE FROM d1, x USING d1, d2 x WHERE d1.a = x.a AND x.a < 3",
	} {
		mustExec(t, db, ctx, s)
	}
	if got := rowsToStr(t, db, ctx, "SELECT a FROM d1 ORDER BY a"); got != "1;3" {
		t.Fatalf("d1 = %s, want 1;3", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT a FROM d2 ORDER BY a"); got != "3;4" {
		t.Fatalf("d2 = %s, want 3;4", got)
	}
	mustExec(t, db, ctx, "DELETE FROM d1.* USING d1 JOIN d2 ON d1.a = d2.a")
	if got := rowsToStr(t, db, ctx, "SELECT a FROM d1"); got != "1" {
		t.Fatalf("d1 = %s, want 1", got)
	}
	if _, err := db.Exec(ctx, "DELETE FROM d1, d9 USING d1, d2 WHERE d1.a = d2.a"); err == nil || !strings.Contains(err.Error(), "Unknown table 'd9' in MULTI DELETE") {
		t.Fatalf("unknown target: err = %v", err)
	}
	mustExec(t, db, ctx, "DELETE FROM d2 USING d2, d1 WHERE d2.a = d1.a + 2")
	if got := rowsToStr(t, db, ctx, "SELECT a FROM d2"); got != "4" {
		t.Fatalf("d2 = %s, want 4", got)
	}
}
