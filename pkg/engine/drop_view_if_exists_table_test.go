package engine

import (
	"strings"
	"testing"
)

// TestDropViewIfExistsOfTable pins MySQL 8.4's DROP VIEW IF EXISTS naming
// a base table: note 1347 instead of the error, and the views named are
// still dropped.
func TestDropViewIfExistsOfTable(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE tt9 (a INT)",
		"CREATE VIEW vv2 AS SELECT 1 a",
		"DROP VIEW IF EXISTS tt9, vv2")
	if got := queryRowsText(t, db, ctx, "SHOW WARNINGS"); !strings.Contains(got, "is not VIEW") {
		t.Errorf("warnings: %q", got)
	}
	if got := queryRowsText(t, db, ctx, "SELECT COUNT(*) FROM information_schema.VIEWS WHERE TABLE_NAME = 'vv2'"); got != "0" {
		t.Errorf("vv2 kept: %q", got)
	}
	if _, err := db.Exec(ctx, "DROP VIEW tt9"); err == nil {
		t.Error("DROP VIEW of a table without IF EXISTS succeeded")
	}
}
