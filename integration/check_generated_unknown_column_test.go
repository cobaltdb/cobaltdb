package integration

import (
	"strings"
	"testing"
)

// CHECK and generated column expressions naming a column the table lacks
// are refused as in MySQL 8.4 (they were accepted and failed every later
// write), and SET/DROP DEFAULT of a column a generated column reads is
// allowed (it was 3108).
func TestCheckAndGeneratedUnknownColumns(t *testing.T) {
	db, ctx := p2db(t)
	mustExec(t, db, ctx, "CREATE TABLE x1 (id INT PRIMARY KEY, c1 DATE, g VARCHAR(20) AS (CONCAT(c1, 'x')))")
	mustExec(t, db, ctx, "ALTER TABLE x1 ALTER COLUMN c1 SET DEFAULT '2024-01-01'")
	mustExec(t, db, ctx, "INSERT INTO x1 (id) VALUES (1)")
	if got := rowsToStr(t, db, ctx, "SELECT g FROM x1"); got != "2024-01-01x" {
		t.Fatalf("g = %q", got)
	}
	mustExec(t, db, ctx, "ALTER TABLE x1 ALTER COLUMN c1 DROP DEFAULT")
	for _, c := range []struct{ sql, want string }{
		{"CREATE TABLE x4 (a INT, CHECK (b > 0))", "Check constraint 'x4_chk_1' refers to non-existing column 'b'."},
		{"CREATE TABLE x5 (a INT CHECK (b > 0))", "Column check constraint 'x5_chk_1' references other column."},
		{"ALTER TABLE x1 ADD CONSTRAINT ck2 CHECK (zz > 1)", "Unknown column 'zz' in 'check constraint ck2 expression'"},
		{"CREATE TABLE g9 (a INT, b INT AS (zz + 1))", "Unknown column 'zz' in 'generated column function'"},
		{"ALTER TABLE x1 ADD COLUMN g2 INT AS (yy + 1)", "Unknown column 'yy' in 'generated column function'"},
		{"ALTER TABLE x1 MODIFY g VARCHAR(20) AS (CONCAT(qq, 'x'))", "Unknown column 'qq' in 'generated column function'"},
	} {
		if _, err := db.Exec(ctx, c.sql); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: err = %v, want %q", c.sql, err, c.want)
		}
	}
	// Columns defined later, qualified names and IS UNKNOWN still resolve.
	mustExec(t, db, ctx, "CREATE TABLE x7 (a INT, b INT AS (a + c), c INT, CONSTRAINT ck CHECK (x7.a > 0 OR a IS UNKNOWN))")
	mustExec(t, db, ctx, "INSERT INTO x7 (a, c) VALUES (1, 2)")
	if got := rowsToStr(t, db, ctx, "SELECT b FROM x7"); got != "3" {
		t.Fatalf("b = %q", got)
	}
}
