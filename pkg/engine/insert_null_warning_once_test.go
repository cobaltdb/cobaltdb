package engine

import (
	"strings"
	"testing"
)

// TestInsertNullWarnsOncePerColumn pins MySQL's non-strict 1048 warnings:
// an INSERT warns once per column for NULLs written to NOT NULL columns,
// an UPDATE once per row.
func TestInsertNullWarnsOncePerColumn(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "SET sql_mode = ''", "CREATE TABLE nn (id INT, v VARCHAR(3) NOT NULL, w INT NOT NULL)",
		"INSERT INTO nn VALUES (1, NULL, 1), (2, NULL, 1), (3, NULL, NULL)")
	got := queryRowsText(t, db, ctx, "SHOW WARNINGS")
	if strings.Count(got, "Column 'v' cannot be null") != 1 || strings.Count(got, "Column 'w' cannot be null") != 1 {
		t.Errorf("INSERT warnings %q", got)
	}
	execAll(t, db, ctx, "UPDATE nn SET v = NULL WHERE id < 3")
	if got := queryRowsText(t, db, ctx, "SHOW WARNINGS"); strings.Count(got, "Column 'v' cannot be null") != 2 {
		t.Errorf("UPDATE warnings %q", got)
	}
}
