package engine

import "testing"

// Renames in one ALTER TABLE take the names other renames free, as MySQL
// builds the new column list at once: CHANGE d a with CHANGE a x, swaps.
func TestAlterRenamesTakeFreedNames(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE rs (id INT PRIMARY KEY, a INT, b INT, c VARCHAR(10), d INT, KEY kd (d))",
		"INSERT INTO rs VALUES (1, 10, 20, 'v', 40)",
		"ALTER TABLE rs CHANGE d a INT, ADD COLUMN e INT, CHANGE a x INT",
		"ALTER TABLE rs RENAME COLUMN b TO c, RENAME COLUMN c TO b")
	if got, want := queryRowsText(t, db, ctx, "SELECT id, x, c, b, a, e FROM rs"), "1,10,20,v,40,<nil>"; got != want {
		t.Fatalf("rows: got %s, want %s", got, want)
	}
	if got, want := queryRowsText(t, db, ctx, "SELECT COLUMN_NAME FROM information_schema.STATISTICS WHERE TABLE_NAME = 'rs' AND INDEX_NAME = 'kd'"), "a"; got != want {
		t.Fatalf("kd: got %s, want %s", got, want)
	}
	if got, want := queryRowsText(t, db, ctx, "SELECT GROUP_CONCAT(COLUMN_NAME ORDER BY ORDINAL_POSITION) FROM information_schema.COLUMNS WHERE TABLE_NAME = 'rs'"), "id,x,c,b,a,e"; got != want {
		t.Fatalf("columns: got %s, want %s", got, want)
	}
}
