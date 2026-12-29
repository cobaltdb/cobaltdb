package engine

import (
	"strings"
	"testing"
)

// TestDropIndexPrimary pins DROP INDEX `PRIMARY` ON t dropping the
// primary key, a copy of the table (its rows reported as records), as
// MySQL does.
func TestDropIndexPrimary(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE dp (id INT PRIMARY KEY, b INT)", "INSERT INTO dp VALUES (1, 1), (2, 2)")
	res, err := db.Exec(ctx, "DROP INDEX `PRIMARY` ON dp")
	if err != nil {
		t.Fatal(err)
	}
	if records, _, ok := res.RecordsInfo(); !ok || records != 2 {
		t.Errorf("records %d %v, want 2", records, ok)
	}
	if got := queryRowsText(t, db, ctx, "SHOW CREATE TABLE dp"); strings.Contains(got, "PRIMARY KEY") {
		t.Errorf("primary key kept: %s", got)
	}
	if _, err := db.Exec(ctx, "DROP INDEX `PRIMARY` ON dp"); err == nil || err.Error() != "Can't DROP 'PRIMARY'; check that column/key exists" {
		t.Errorf("second drop: %v", err)
	}
}
