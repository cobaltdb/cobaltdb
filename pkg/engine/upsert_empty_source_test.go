package engine

import (
	"strings"
	"testing"
)

func TestUpsertEmptySourceValidation(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE src(a INT PRIMARY KEY,b INT)", "CREATE TABLE dst(id INT PRIMARY KEY,v INT)", "BEGIN", "INSERT INTO dst VALUES (1,10)")
	defer db.AbortConnTransaction()
	for _, tc := range []struct{ target, cols, want string }{
		{"dst(id,missing)", "a,b", "Unknown column 'missing'"},
		{"dst(id,ID)", "a,b", "specified twice"},
		{"dst", "a", "column count mismatch"},
		{"dst(id)", "*", "column count mismatch"},
	} {
		for _, source := range []string{"SELECT " + tc.cols + " FROM src", "WITH q AS (SELECT * FROM src) SELECT " + tc.cols + " FROM q"} {
			sql := "INSERT INTO " + tc.target + " " + source + " ON DUPLICATE KEY UPDATE v=1"
			if _, err := db.Exec(ctx, sql); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("%s: got %v, want %s", sql, err, tc.want)
			}
		}
	}
	if _, err := db.Exec(ctx, "INSERT INTO dst SELECT * FROM src ON DUPLICATE KEY UPDATE missing=1"); err == nil || !strings.Contains(err.Error(), "Unknown column 'missing'") {
		t.Errorf("assignment column: %v", err)
	}
	execAll(t, db, ctx, "COMMIT")
	if got := queryRowsText(t, db, ctx, "SELECT * FROM dst"); got != "1,10" {
		t.Fatal(got)
	}
}

func TestUpsertEmptySourceHiddenColumns(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE src(a INT PRIMARY KEY,b INT)", "CREATE TABLE dst(id INT PRIMARY KEY,v INT)", "INSERT INTO dst VALUES (1,10)")
	// Only a is inserted. The planner also reads b for the update.
	const sql = "INSERT INTO dst(id) SELECT a FROM src ON DUPLICATE KEY UPDATE v=src.b"
	for _, q := range []string{sql, "INSERT INTO dst SELECT * FROM src ON DUPLICATE KEY UPDATE v=src.b"} {
		res, err := db.Exec(ctx, q)
		if err != nil || res.RowsAffected != 0 {
			t.Fatalf("%s: affected %d, err %v", q, res.RowsAffected, err)
		}
	}
	if _, err := db.Exec(ctx, "INSERT INTO dst SELECT a FROM src ON DUPLICATE KEY UPDATE v=src.b"); err == nil || !strings.Contains(err.Error(), "column count mismatch") {
		t.Fatalf("hidden column counted as input: %v", err)
	}
	if got := queryRowsText(t, db, ctx, "SELECT * FROM dst"); got != "1,10" {
		t.Fatal(got)
	}
	execAll(t, db, ctx, "INSERT INTO src VALUES (1,20)", sql)
	if got := queryRowsText(t, db, ctx, "SELECT * FROM dst"); got != "1,20" {
		t.Fatal(got)
	}
}
