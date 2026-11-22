package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestRecreatedTableRowEstimate pins that a table created again under a
// dropped table's name does not inherit its dead tuple count:
// information_schema.TABLES.TABLE_ROWS (and SHOW INDEX's Cardinality) are
// rows less dead tuples, and came out short (0 for 3 rows).
func TestRecreatedTableRowEstimate(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE t (id INT PRIMARY KEY, v INT)")
	mustExec(t, db, ctx, "INSERT INTO t VALUES (1, 1), (2, 2), (3, 3), (4, 4)")
	mustExec(t, db, ctx, "DELETE FROM t")
	mustExec(t, db, ctx, "DROP TABLE t")
	mustExec(t, db, ctx, "CREATE TABLE t (id INT PRIMARY KEY, v INT)")
	mustExec(t, db, ctx, "INSERT INTO t VALUES (1, 1), (2, 2), (3, 3)")
	if got := rowsToStr(t, db, ctx, "SELECT TABLE_ROWS FROM information_schema.TABLES WHERE TABLE_NAME = 't'"); got != "3" {
		t.Errorf("TABLE_ROWS = %q, want 3", got)
	}
}
