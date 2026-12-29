package engine

import (
	"strings"
	"testing"
)

// TestShowWarningsCountsNoWarnings: a statement reading the conditions
// keeps them but counts none of its own in OK/EOF packets (MySQL prints
// "1 row in set", not "1 row in set, 1 warning", for SHOW WARNINGS).
func TestShowWarningsCountsNoWarnings(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	sess := sessionFrom(ctx)
	queryRowsText(t, db, ctx, "SELECT 1/0")
	if n := sess.WarningCount(); n != 1 {
		t.Fatalf("after SELECT 1/0: %d", n)
	}
	for _, q := range []string{"SHOW WARNINGS", "SHOW COUNT(*) WARNINGS"} {
		queryRowsText(t, db, ctx, q)
		if n := sess.WarningCount(); n != 0 {
			t.Errorf("after %s: %d", q, n)
		}
	}
	if got := queryRowsText(t, db, ctx, "SHOW WARNINGS"); !strings.HasPrefix(got, "Warning,") {
		t.Errorf("conditions kept: %s", got)
	}
}
