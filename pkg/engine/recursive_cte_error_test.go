package engine

import (
	"strings"
	"testing"
)

// TestRecursiveCTEErrorUnwrapped pins a recursive member's error reaching
// the client as MySQL words it, without the engine's CTE prefixes.
func TestRecursiveCTEErrorUnwrapped(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	rows, err := db.Query(ctx, "WITH RECURSIVE f(n, fact) AS (SELECT 1, 1 UNION ALL SELECT n + 1, fact * (n + 1) FROM f WHERE n < 25) SELECT MAX(fact) FROM f")
	if err == nil {
		rows.Close()
		t.Fatal("no error")
	}
	if !strings.HasPrefix(err.Error(), "BIGINT value is out of range in ") {
		t.Errorf("error %q", err)
	}
}
