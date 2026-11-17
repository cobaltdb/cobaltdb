package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestAlterRenameAppliesLast pins MySQL 8.4's ALTER TABLE t RENAME TO t2
// with other actions: they apply to the table and the rename last. The
// actions ran in order, so one after the rename named the old table and
// the whole ALTER failed ("Table 'm' doesn't exist").
func TestAlterRenameAppliesLast(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE m (id INT PRIMARY KEY, a INT)")
	mustExec(t, db, ctx, "ALTER TABLE m RENAME TO m2, ALGORITHM=DEFAULT")
	mustExec(t, db, ctx, "ALTER TABLE m2 RENAME TO m3, ADD COLUMN c INT, ADD INDEX ia (a)")
	if got := rowsToStr(t, db, ctx, "SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_NAME = 'm3' ORDER BY ORDINAL_POSITION"); got != "id;a;c" {
		t.Errorf("m3 columns = %s", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_NAME IN ('m', 'm2')"); got != "0" {
		t.Errorf("old names left: %s", got)
	}
}
