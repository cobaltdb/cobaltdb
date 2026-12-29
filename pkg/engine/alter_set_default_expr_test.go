package engine

import (
	"strings"
	"testing"
)

// TestAlterSetDefaultExpression pins ALTER COLUMN SET DEFAULT (expr) as
// an expression default, as MySQL stores it; a parenthesized plain
// literal stays a literal there.
func TestAlterSetDefaultExpression(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE sd1 (a DATE, d INT, f INT)",
		"ALTER TABLE sd1 ALTER a SET DEFAULT (CURRENT_DATE), ALTER d SET DEFAULT (7), ALTER f SET DEFAULT (-2)")
	got := queryRowsText(t, db, ctx, "SHOW CREATE TABLE sd1")
	for _, want := range []string{"`a` date DEFAULT (curdate())", "`d` int DEFAULT '7'", "`f` int DEFAULT (-(2))"} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in %s", want, got)
		}
	}
}
