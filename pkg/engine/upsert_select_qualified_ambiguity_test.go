package engine

import "testing"

// TestUpsertSelectQualifiedTargetAmbiguous pins MySQL's 1052 for an ON
// DUPLICATE KEY UPDATE value naming target.col when the SELECT reads the
// target under its own name too; under an alias the name is the target.
func TestUpsertSelectQualifiedTargetAmbiguous(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE o2 (id INT PRIMARY KEY, n INT)", "INSERT INTO o2 VALUES (1, 1)",
		"INSERT INTO o2 SELECT id, n FROM o2 x ON DUPLICATE KEY UPDATE n = o2.n + 1",
		"INSERT INTO o2 SELECT id, n FROM o2 ON DUPLICATE KEY UPDATE o2.n = 2")
	if _, err := db.Exec(ctx, "INSERT INTO o2 SELECT id, n FROM o2 ON DUPLICATE KEY UPDATE n = o2.n"); err == nil || err.Error() != "Column 'o2.n' in field list is ambiguous" {
		t.Errorf("got %v", err)
	}
	if got := queryRowsText(t, db, ctx, "SELECT n FROM o2"); got != "2" {
		t.Errorf("n = %s", got)
	}
}
